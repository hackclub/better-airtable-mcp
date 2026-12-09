import { useCallback, useEffect, useRef, useState } from "react";
import { OperationSection, ResultPanel, SchemaResultPanel } from "../components/OperationPanels";
import { SchemaOperationList } from "../components/SchemaPreview";
import {
  BaseLink,
  EXECUTING_POLL_MS,
  ExternalLinkIcon,
  absoluteTime,
  countdownLabel,
  relativeTime,
  statusLabel,
  statusTone,
} from "../formatters";
import type { OperationView } from "../types";
import {
  applyHostContext,
  type CallToolResult,
  type HostContext,
  type McpAppBridge,
} from "./bridge";

export const APP_INFO = { name: "better-airtable-approval", version: "0.1.0" };

// App-only MCP tools (visibility ["app"]) the card calls through the host.
export const APP_TOOLS = {
  get: "get_operation",
  approve: "approve_operation",
  reject: "reject_operation",
} as const;

type Phase = "connecting" | "waiting" | "loading" | "ready" | "sync" | "error";
type Action = "approve" | "reject";

interface Notice {
  tone: "success" | "danger" | "neutral";
  text: string;
}

function resultText(result: CallToolResult | undefined): string {
  return (result?.content ?? [])
    .filter((block) => block.type === "text" && block.text)
    .map((block) => block.text)
    .join("\n")
    .trim();
}

function asRecord(value: unknown): Record<string, unknown> | null {
  return value && typeof value === "object" && !Array.isArray(value)
    ? (value as Record<string, unknown>)
    : null;
}

function operationFrom(result: CallToolResult | undefined): OperationView | null {
  const operation = asRecord(asRecord(result?.structuredContent)?.operation);
  return operation && typeof operation.operation_id === "string"
    ? (operation as unknown as OperationView)
    : null;
}

const OPERATION_KIND_LABELS: Record<string, string> = {
  create_records: "Create records",
  update_records: "Update records",
  delete_records: "Delete records",
};

export function operationKindLabel(operation: OperationView): string {
  if (operation.operation_type === "schema_mutation") {
    return "Schema change";
  }
  const kinds = Array.from(new Set(operation.operations.map((item) => item.type)));
  if (kinds.length === 0) return "Record change";
  return kinds.map((kind) => OPERATION_KIND_LABELS[kind] ?? kind).join(", ");
}

function useNow(intervalMs = 1000): Date {
  const [now, setNow] = useState(() => new Date());
  useEffect(() => {
    const timer = window.setInterval(() => setNow(new Date()), intervalMs);
    return () => window.clearInterval(timer);
  }, [intervalMs]);
  return now;
}

// modelContextSummary is the sentence the host may show the model after the
// user acts in the card, so the conversation knows the outcome without the
// model having to poll check_operation.
export function modelContextSummary(action: Action, operation: OperationView): string {
  const verb = action === "approve" ? "approved" : "rejected";
  const parts = [
    `The user ${verb} Airtable operation ${operation.operation_id} (${operation.summary}) in the inline approval card.`,
    `Current status: ${operation.status}.`,
  ];
  if (operation.result) {
    const r = operation.result;
    parts.push(
      `Created ${r.created_record_ids?.length ?? 0}, updated ${r.updated_record_ids?.length ?? 0}, deleted ${r.deleted_record_ids?.length ?? 0} records.`,
    );
  }
  if (operation.error) {
    parts.push(`Error: ${operation.error}`);
  }
  if (action === "reject") {
    parts.push("Nothing was changed in Airtable.");
  }
  return parts.join(" ");
}

function StatusBanner({ operation, now }: { operation: OperationView; now: Date }) {
  const isPending = operation.status === "pending_approval";
  const remaining = isPending ? countdownLabel(operation.expires_at, now) : "";
  return (
    <div className={`status-banner is-${statusTone(operation.status)}`} role="status">
      <span className="status-dot" />
      <span>
        {statusLabel(operation.status)}
        {isPending && remaining !== "expired" ? ` · ${remaining} left` : ""}
      </span>
      {operation.status === "executing" ? <span className="status-hint">Keeps going if you leave</span> : null}
    </div>
  );
}

function OperationCard({
  operation,
  busy,
  notice,
  onAction,
  onOpen,
}: {
  operation: OperationView;
  busy: Action | null;
  notice: Notice | null;
  onAction: (action: Action) => void;
  onOpen: () => void;
}) {
  const now = useNow();
  const isSchema = operation.operation_type === "schema_mutation";
  const schemaOperations = operation.schema_operations ?? [];
  const hasOperations = isSchema ? schemaOperations.length > 0 : operation.operations.length > 0;
  const canAct = operation.can_approve || operation.can_reject;
  const resolvedAt = operation.resolved_at;

  return (
    <main className="app-shell">
      <section className="hero-card app-card">
        <div className="app-header-row">
          <StatusBanner operation={operation} now={now} />
          <button type="button" className="app-open-link" onClick={onOpen}>
            Open in browser
            <ExternalLinkIcon />
          </button>
        </div>

        <h1>{operation.summary}</h1>

        <div className="meta-row">
          <span className="meta-item">
            <span className="meta-key">Base</span>
            <span className="meta-val">
              <BaseLink baseId={operation.base_id} name={operation.base_name} />
            </span>
          </span>
          <span className="meta-item">
            <span className="meta-key">Change</span>
            <span className="meta-val">{operationKindLabel(operation)}</span>
          </span>
          {resolvedAt ? (
            <span className="meta-item">
              <span className="meta-key">Resolved</span>
              <span className="meta-val">
                <time dateTime={resolvedAt} title={absoluteTime(resolvedAt)}>
                  {relativeTime(resolvedAt, now)}
                </time>
              </span>
            </span>
          ) : (
            <span className="meta-item">
              <span className="meta-key">Expires</span>
              <span className="meta-val">
                <time dateTime={operation.expires_at} title={absoluteTime(operation.expires_at)}>
                  {absoluteTime(operation.expires_at)}
                </time>
              </span>
            </span>
          )}
        </div>

        {operation.error ? (
          <div className="status-banner is-danger app-banner">
            <span className="status-dot" />
            <span>{operation.error}</span>
          </div>
        ) : null}

        {notice ? (
          <div className={`status-banner is-${notice.tone} app-banner`} role="alert">
            <span className="status-dot" />
            <span>{notice.text}</span>
          </div>
        ) : null}

        {canAct ? (
          <div className="action-row app-action-row">
            <button
              type="button"
              className="action-button reject"
              disabled={!operation.can_reject || busy !== null}
              onClick={() => onAction("reject")}
            >
              {busy === "reject" ? "Rejecting…" : "Reject"}
            </button>
            <button
              type="button"
              className="action-button approve"
              disabled={!operation.can_approve || busy !== null}
              onClick={() => onAction("approve")}
            >
              {busy === "approve" ? "Approving…" : "Approve"}
            </button>
          </div>
        ) : null}
      </section>

      {operation.result ? <ResultPanel result={operation.result} /> : null}
      {operation.schema_result ? <SchemaResultPanel result={operation.schema_result} /> : null}

      {hasOperations ? (
        <section className="preview-stack">
          {isSchema ? (
            <SchemaOperationList operations={schemaOperations} baseId={operation.base_id} />
          ) : (
            operation.operations.map((item, index) => (
              <OperationSection
                key={`${item.type}-${item.table}-${index}`}
                operation={item}
                baseId={operation.base_id}
                linked={operation.linked_records}
              />
            ))
          )}
        </section>
      ) : null}
    </main>
  );
}

function MessageCard({ tone, children }: { tone?: "danger" | "neutral"; children: React.ReactNode }) {
  return (
    <main className="app-shell">
      <section className="hero-card app-card">
        {tone ? (
          <div className={`status-banner is-${tone}`} role="alert">
            <span className="status-dot" />
            <span>{children}</span>
          </div>
        ) : (
          <p className="meta-text">{children}</p>
        )}
      </section>
    </main>
  );
}

export function McpApp({ bridge }: { bridge: McpAppBridge }) {
  const [phase, setPhase] = useState<Phase>("connecting");
  const [operation, setOperation] = useState<OperationView | null>(null);
  const [errorText, setErrorText] = useState("");
  const [syncStatus, setSyncStatus] = useState<Record<string, unknown> | null>(null);
  const [busy, setBusy] = useState<Action | null>(null);
  const [notice, setNotice] = useState<Notice | null>(null);
  const operationIDRef = useRef<string>("");
  // The action to report to the model once a background execution settles.
  const settlingActionRef = useRef<Action | null>(null);
  const rootRef = useRef<HTMLDivElement>(null);

  const fail = useCallback((text: string) => {
    setErrorText(text);
    setPhase("error");
  }, []);

  const load = useCallback(
    async (operationID: string, quiet = false) => {
      if (!quiet) setPhase("loading");
      try {
        const result = await bridge.callTool(APP_TOOLS.get, { operation_id: operationID });
        const loaded = operationFrom(result);
        if (result.isError || !loaded) {
          if (!quiet) fail(resultText(result) || "We couldn't load this approval request.");
          return;
        }
        setOperation(loaded);
        setPhase("ready");
      } catch (cause) {
        if (!quiet) {
          fail(`We couldn't load this approval request here (${String((cause as Error)?.message ?? cause)}).`);
        }
      }
    },
    [bridge, fail],
  );

  const handleToolResult = useCallback(
    (params: unknown) => {
      const result = (params ?? {}) as CallToolResult;
      const structured = asRecord(result.structuredContent);
      const operationID = typeof structured?.operation_id === "string" ? structured.operation_id : "";
      if (result.isError) {
        fail(resultText(result) || "The request could not be staged.");
        return;
      }
      if (operationID.startsWith("op_")) {
        operationIDRef.current = operationID;
        void load(operationID);
        return;
      }
      if (operationID.startsWith("sync_") && structured) {
        setSyncStatus(structured);
        setPhase("sync");
        return;
      }
      fail("This result has no approval request to show.");
    },
    [fail, load],
  );

  // Connect to the host once.
  useEffect(() => {
    const offs = [
      bridge.on("ui/notifications/tool-input", () => {
        setPhase((current) => (current === "connecting" ? "waiting" : current));
      }),
      bridge.on("ui/notifications/tool-result", handleToolResult),
      bridge.on("ui/notifications/tool-cancelled", () => {
        fail("The request was cancelled before it was staged.");
      }),
      bridge.on("ui/notifications/host-context-changed", (params) => {
        applyHostContext(params as HostContext);
      }),
    ];
    let cancelled = false;
    bridge
      .initialize(APP_INFO)
      .then((result) => {
        if (cancelled) return;
        applyHostContext(result.hostContext);
        setPhase((current) => (current === "connecting" ? "waiting" : current));
      })
      .catch(() => {
        if (!cancelled) fail("This approval card needs an MCP Apps host to run.");
      });
    return () => {
      cancelled = true;
      offs.forEach((off) => off());
    };
  }, [bridge, fail, handleToolResult]);

  // Report the content height so the host sizes the inline frame to fit.
  useEffect(() => {
    const element = rootRef.current;
    if (!element) return;
    let last = -1;
    const report = () => {
      const height = Math.ceil(element.getBoundingClientRect().height);
      if (height === last) return;
      last = height;
      bridge.sizeChanged(Math.ceil(document.documentElement.scrollWidth), height);
    };
    report();
    if (typeof ResizeObserver === "undefined") return;
    const observer = new ResizeObserver(report);
    observer.observe(element);
    return () => observer.disconnect();
  }, [bridge]);

  // Links cannot navigate out of the sandbox; ask the host to open them.
  useEffect(() => {
    const onClick = (event: MouseEvent) => {
      const anchor = (event.target as Element | null)?.closest?.("a[href]") as HTMLAnchorElement | null;
      if (!anchor) return;
      const href = anchor.href;
      if (!/^https?:\/\//i.test(href)) return;
      event.preventDefault();
      void bridge.openLink(href).catch(() => undefined);
    };
    document.addEventListener("click", onClick);
    return () => document.removeEventListener("click", onClick);
  }, [bridge]);

  // While waiting for approval, pick up decisions made elsewhere (the
  // browser page) when the user comes back, and flip to expired on time.
  const pendingExpiresAt = operation?.status === "pending_approval" ? operation.expires_at : "";
  useEffect(() => {
    if (!pendingExpiresAt) return;
    const refresh = () => {
      if (document.visibilityState === "visible" && operationIDRef.current) {
        void load(operationIDRef.current, true);
      }
    };
    document.addEventListener("visibilitychange", refresh);
    window.addEventListener("focus", refresh);
    const untilExpiry = new Date(pendingExpiresAt).getTime() - Date.now() + 1000;
    const timer =
      untilExpiry > 0 && untilExpiry < 2 ** 31 - 1 ? window.setTimeout(refresh, untilExpiry) : undefined;
    return () => {
      document.removeEventListener("visibilitychange", refresh);
      window.removeEventListener("focus", refresh);
      if (timer !== undefined) window.clearTimeout(timer);
    };
  }, [pendingExpiresAt, load]);

  // Approve answers as soon as the approval is recorded; the Airtable writes
  // finish in the background. Re-read until the operation settles.
  const executingID = operation?.status === "executing" ? operation.operation_id : "";
  useEffect(() => {
    if (!executingID) return;
    const timer = window.setInterval(() => void load(executingID, true), EXECUTING_POLL_MS);
    return () => window.clearInterval(timer);
  }, [executingID, load]);

  // Tell the model the outcome once it is final, not while still executing.
  useEffect(() => {
    const action = settlingActionRef.current;
    if (!action || !operation || operation.status === "executing") return;
    settlingActionRef.current = null;
    if (operation.status === "completed") {
      setNotice({ tone: "success", text: "You approved this request." });
    }
    reportToModel(action, operation);
  }, [operation]);

  function reportToModel(action: Action, current: OperationView) {
    void bridge
      .updateModelContext(modelContextSummary(action, current), {
        operation_id: current.operation_id,
        status: current.status,
        action,
      })
      .catch(() => undefined);
  }

  async function act(action: Action) {
    if (!operation) return;
    setBusy(action);
    setNotice(null);
    try {
      const result = await bridge.callTool(APP_TOOLS[action], {
        operation_id: operation.operation_id,
      });
      const updated = operationFrom(result);
      if (updated) setOperation(updated);
      if (result.isError) {
        setNotice({ tone: "danger", text: resultText(result) || `We couldn't ${action} this request.` });
        return;
      }
      const current = updated ?? operation;
      setNotice(
        action === "approve"
          ? { tone: current.status === "completed" ? "success" : "neutral", text: "You approved this request." }
          : { tone: "neutral", text: "You rejected this request. Nothing was changed." },
      );
      if (current.status === "executing") {
        settlingActionRef.current = action;
      } else {
        reportToModel(action, current);
      }
    } catch (cause) {
      setNotice({
        tone: "danger",
        text: `We couldn't ${action} this request here (${String((cause as Error)?.message ?? cause)}). Open it in your browser instead.`,
      });
    } finally {
      setBusy(null);
    }
  }

  function openInBrowser() {
    if (!operation?.approval_url) return;
    void bridge.openLink(operation.approval_url).catch(() => undefined);
  }

  let body: React.ReactNode;
  if (phase === "ready" && operation) {
    body = (
      <OperationCard
        operation={operation}
        busy={busy}
        notice={notice}
        onAction={(action) => void act(action)}
        onOpen={openInBrowser}
      />
    );
  } else if (phase === "error") {
    body = <MessageCard tone="danger">{errorText}</MessageCard>;
  } else if (phase === "sync" && syncStatus) {
    body = (
      <MessageCard>
        Sync {String(syncStatus.operation_id)} is {String(syncStatus.status ?? "unknown")}.
      </MessageCard>
    );
  } else if (phase === "loading") {
    body = <MessageCard>Loading the approval request…</MessageCard>;
  } else {
    body = <MessageCard>Preparing the approval request…</MessageCard>;
  }

  return (
    <div ref={rootRef} className="app-root">
      {body}
    </div>
  );
}
