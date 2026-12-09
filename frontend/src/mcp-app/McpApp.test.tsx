import { fireEvent, render, screen, waitFor } from "@testing-library/react";
import { afterEach, describe, expect, it } from "vitest";
import type { OperationView } from "../types";
import { McpAppBridge, type CallToolResult } from "./bridge";
import { McpApp, modelContextSummary, operationKindLabel } from "./McpApp";

interface SentMessage {
  jsonrpc: "2.0";
  id?: number;
  method?: string;
  params?: any;
}

type ToolHandler = (args: Record<string, unknown>) => CallToolResult | Promise<CallToolResult>;

// A fake MCP Apps host: a real iframe window (so MessageEvent.source checks
// work) whose postMessage records what the view sends and answers requests.
function createHost() {
  const iframe = document.createElement("iframe");
  document.body.appendChild(iframe);
  const hostWindow = iframe.contentWindow!;
  const sent: SentMessage[] = [];
  const tools: Record<string, ToolHandler> = {};
  const failingMethods = new Set<string>();

  const deliver = (data: unknown, source: Window | null = hostWindow) => {
    window.dispatchEvent(new MessageEvent("message", { data, source }));
  };

  const respond = async (message: SentMessage) => {
    if (message.id === undefined || !message.method) return;
    if (failingMethods.has(message.method)) {
      deliver({ jsonrpc: "2.0", id: message.id, error: { code: -32000, message: "denied by host" } });
      return;
    }
    if (message.method === "ui/initialize") {
      deliver({
        jsonrpc: "2.0",
        id: message.id,
        result: {
          protocolVersion: "2026-01-26",
          hostInfo: { name: "test-host", version: "1" },
          hostCapabilities: { openLinks: {}, serverTools: {} },
          hostContext: {
            theme: "dark",
            styles: { variables: { "--color-background-primary": "#101010" } },
          },
        },
      });
      return;
    }
    if (message.method === "tools/call") {
      const handler = tools[message.params.name];
      if (!handler) {
        deliver({ jsonrpc: "2.0", id: message.id, error: { code: -32601, message: "unknown tool" } });
        return;
      }
      const result = await handler(message.params.arguments);
      deliver({ jsonrpc: "2.0", id: message.id, result });
      return;
    }
    deliver({ jsonrpc: "2.0", id: message.id, result: {} });
  };

  (hostWindow as unknown as { postMessage: (message: SentMessage) => void }).postMessage = (message) => {
    sent.push(message);
    queueMicrotask(() => void respond(message));
  };

  return {
    iframe,
    hostWindow,
    sent,
    tools,
    failingMethods,
    deliver,
    notify(method: string, params: unknown) {
      deliver({ jsonrpc: "2.0", method, params });
    },
    calls(method: string) {
      return sent.filter((message) => message.method === method);
    },
    toolCalls(name: string) {
      return sent.filter((message) => message.method === "tools/call" && message.params?.name === name);
    },
  };
}

function makeOperation(overrides: Partial<OperationView> = {}): OperationView {
  return {
    operation_id: "op_123",
    status: "pending_approval",
    approval_url: "https://example.test/approve/op_123",
    base_id: "app123",
    base_name: "Project Tracker",
    summary: "Update 1 record in projects",
    created_at: "2026-04-01T12:00:00Z",
    expires_at: "2099-04-01T12:10:00Z",
    last_synced_at: "2026-04-01T11:59:00Z",
    operation_type: "record_mutation",
    operations: [
      {
        type: "update_records",
        table: "projects",
        original_table_name: "Projects",
        records: [
          {
            id: "rec1",
            current_fields: { name: "Website Redesign", status: "Planning" },
            fields: { name: "Website Redesign", status: "Done" },
          },
        ],
      },
    ],
    approval_url_is_credential: true,
    preview_is_snapshot: true,
    can_approve: true,
    can_reject: true,
    ...overrides,
  };
}

function operationResult(operation: OperationView, isError = false, text = "ok"): CallToolResult {
  return {
    content: [{ type: "text", text }],
    structuredContent: { operation },
    isError,
  };
}

const mutateResult: CallToolResult = {
  content: [{ type: "text", text: "operation_id,status\nop_123,pending_approval\n" }],
  structuredContent: {
    operation_id: "op_123",
    status: "pending_approval",
    approval_url: "https://example.test/approve/op_123",
  },
};

let cleanupHost: (() => void) | null = null;

afterEach(() => {
  cleanupHost?.();
  cleanupHost = null;
  document.documentElement.removeAttribute("data-theme");
  document.documentElement.removeAttribute("style");
});

async function renderConnected(setup?: (host: ReturnType<typeof createHost>) => void) {
  const host = createHost();
  host.tools.get_operation = () => operationResult(makeOperation());
  setup?.(host);
  const bridge = new McpAppBridge({ host: host.hostWindow, requestTimeoutMs: 2000 });
  cleanupHost = () => {
    bridge.close();
    host.iframe.remove();
  };
  render(<McpApp bridge={bridge} />);
  await waitFor(() => expect(host.calls("ui/notifications/initialized")).toHaveLength(1));
  return host;
}

async function renderWithOperation(setup?: (host: ReturnType<typeof createHost>) => void) {
  const host = await renderConnected(setup);
  host.notify("ui/notifications/tool-input", { arguments: { base: "Project Tracker" } });
  host.notify("ui/notifications/tool-result", mutateResult);
  expect(await screen.findByText("Update 1 record in projects")).toBeInTheDocument();
  return host;
}

describe("McpApp", () => {
  it("initializes with the host and applies its theme", async () => {
    const host = await renderConnected();
    const init = host.calls("ui/initialize")[0];
    expect(init.params.protocolVersion).toBe("2026-01-26");
    expect(init.params.appCapabilities).toBeDefined();
    await waitFor(() => expect(document.documentElement.dataset.theme).toBe("dark"));
    expect(document.documentElement.style.getPropertyValue("--color-background-primary")).toBe("#101010");
    expect(screen.getByText("Preparing the approval request…")).toBeInTheDocument();
  });

  it("reports its size to the host", async () => {
    const host = await renderConnected();
    expect(host.calls("ui/notifications/size-changed").length).toBeGreaterThan(0);
    const params = host.calls("ui/notifications/size-changed")[0].params;
    expect(typeof params.height).toBe("number");
    expect(typeof params.width).toBe("number");
  });

  it("loads the staged operation through the app-only get_operation tool", async () => {
    const host = await renderWithOperation();
    expect(host.toolCalls("get_operation")[0].params.arguments).toEqual({ operation_id: "op_123" });
    expect(screen.getByText(/Waiting for your approval/)).toBeInTheDocument();
    expect(screen.getByText("Project Tracker")).toBeInTheDocument();
    expect(screen.getByText("Update records")).toBeInTheDocument();
    expect(screen.getByText("Planning")).toBeInTheDocument();
    expect(screen.getByText("Done")).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Approve" })).toBeEnabled();
    expect(screen.getByRole("button", { name: "Reject" })).toBeEnabled();
  });

  it("approves inline, shows the result, and tells the model", async () => {
    const host = await renderWithOperation((h) => {
      h.tools.approve_operation = () =>
        operationResult(
          makeOperation({
            status: "completed",
            can_approve: false,
            can_reject: false,
            resolved_at: "2026-04-01T12:05:00Z",
            result: { updated_record_ids: ["rec1"], completed_batches: 1 },
          }),
        );
    });

    fireEvent.click(screen.getByRole("button", { name: "Approve" }));

    expect(await screen.findByText("Changes applied")).toBeInTheDocument();
    expect(screen.getByText("You approved this request.")).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Approve" })).not.toBeInTheDocument();
    expect(screen.getByText("Result")).toBeInTheDocument();
    expect(host.toolCalls("approve_operation")).toHaveLength(1);
    expect(host.toolCalls("reject_operation")).toHaveLength(0);
    await waitFor(() => expect(host.calls("ui/update-model-context")).toHaveLength(1));
    const context = host.calls("ui/update-model-context")[0].params;
    expect(context.content[0].text).toContain("approved Airtable operation op_123");
    expect(context.structuredContent).toEqual({ operation_id: "op_123", status: "completed", action: "approve" });
  });

  it("shows applying changes after approval and tells the model only once settled", async () => {
    const executing = makeOperation({ status: "executing", can_approve: false, can_reject: false });
    const completed = makeOperation({
      status: "completed",
      can_approve: false,
      can_reject: false,
      resolved_at: "2026-04-01T12:05:00Z",
      result: { updated_record_ids: ["rec1"], completed_batches: 1 },
    });
    let reads = 0;
    const host = await renderWithOperation((h) => {
      h.tools.approve_operation = () => operationResult(executing);
    });
    host.tools.get_operation = () => operationResult(++reads < 2 ? executing : completed);

    fireEvent.click(screen.getByRole("button", { name: "Approve" }));

    expect(await screen.findByText("Applying changes")).toBeInTheDocument();
    expect(screen.getByText("Keeps going if you leave")).toBeInTheDocument();
    expect(host.calls("ui/update-model-context")).toHaveLength(0);

    await waitFor(() => expect(screen.getByText("Changes applied")).toBeInTheDocument(), { timeout: 3000 });
    await waitFor(() => expect(host.calls("ui/update-model-context")).toHaveLength(1));
    expect(host.calls("ui/update-model-context")[0].params.structuredContent).toEqual({
      operation_id: "op_123",
      status: "completed",
      action: "approve",
    });
  });

  it("rejects inline", async () => {
    const host = await renderWithOperation((h) => {
      h.tools.reject_operation = () =>
        operationResult(makeOperation({ status: "rejected", can_approve: false, can_reject: false }));
    });

    fireEvent.click(screen.getByRole("button", { name: "Reject" }));

    expect(await screen.findByText("Rejected")).toBeInTheDocument();
    expect(screen.getByText("You rejected this request. Nothing was changed.")).toBeInTheDocument();
    expect(host.toolCalls("reject_operation")).toHaveLength(1);
    expect(host.toolCalls("approve_operation")).toHaveLength(0);
    await waitFor(() => expect(host.calls("ui/update-model-context")).toHaveLength(1));
    expect(host.calls("ui/update-model-context")[0].params.content[0].text).toContain("Nothing was changed");
  });

  it("shows the settled state when the request was already resolved", async () => {
    const host = await renderWithOperation((h) => {
      h.tools.approve_operation = () =>
        operationResult(
          makeOperation({ status: "expired", can_approve: false, can_reject: false }),
          true,
          "This request can no longer be approved: it is expired.",
        );
    });

    fireEvent.click(screen.getByRole("button", { name: "Approve" }));

    expect(await screen.findByText("This request can no longer be approved: it is expired.")).toBeInTheDocument();
    expect(screen.getByText("Request expired")).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Approve" })).not.toBeInTheDocument();
    expect(host.calls("ui/update-model-context")).toHaveLength(0);
  });

  it("explains when the host refuses to load the operation", async () => {
    const host = await renderConnected((h) => {
      h.failingMethods.add("tools/call");
    });
    host.notify("ui/notifications/tool-result", mutateResult);
    expect(await screen.findByText(/couldn't load this approval request here/)).toBeInTheDocument();
  });

  it("explains a failed approve and keeps the buttons", async () => {
    const host = await renderWithOperation();
    host.failingMethods.add("tools/call");

    fireEvent.click(screen.getByRole("button", { name: "Approve" }));

    expect(await screen.findByText(/Open it in your browser instead/)).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Approve" })).toBeEnabled();
  });

  it("opens the approval page in the browser through the host", async () => {
    const host = await renderWithOperation();
    fireEvent.click(screen.getByRole("button", { name: /Open in browser/ }));
    await waitFor(() => expect(host.calls("ui/open-link")).toHaveLength(1));
    expect(host.calls("ui/open-link")[0].params).toEqual({ url: "https://example.test/approve/op_123" });
  });

  it("routes Airtable links through ui/open-link", async () => {
    const host = await renderWithOperation();
    fireEvent.click(screen.getByText("Project Tracker"));
    await waitFor(() => expect(host.calls("ui/open-link")).toHaveLength(1));
    expect(host.calls("ui/open-link")[0].params.url).toBe("https://airtable.com/app123");
  });

  it("shows a staging error from the tool result", async () => {
    const host = await renderConnected();
    host.notify("ui/notifications/tool-result", {
      content: [{ type: "text", text: "records are not synced yet" }],
      structuredContent: { reason: "records_not_synced_yet" },
      isError: true,
    });
    expect(await screen.findByText("records are not synced yet")).toBeInTheDocument();
    expect(host.toolCalls("get_operation")).toHaveLength(0);
  });

  it("shows a one-line status for sync operations", async () => {
    const host = await renderConnected();
    host.notify("ui/notifications/tool-result", {
      content: [{ type: "text", text: "..." }],
      structuredContent: { operation_id: "sync_app123", status: "completed" },
    });
    expect(await screen.findByText("Sync sync_app123 is completed.")).toBeInTheDocument();
    expect(host.toolCalls("get_operation")).toHaveLength(0);
  });

  it("shows when the host cancels the tool call", async () => {
    const host = await renderConnected();
    host.notify("ui/notifications/tool-cancelled", { reason: "user" });
    expect(await screen.findByText("The request was cancelled before it was staged.")).toBeInTheDocument();
  });

  it("shows a load error when get_operation refuses", async () => {
    const host = await renderConnected((h) => {
      h.tools.get_operation = () => ({
        content: [{ type: "text", text: "operation was not found" }],
        structuredContent: { operation_id: "op_123" },
        isError: true,
      });
    });
    host.notify("ui/notifications/tool-result", mutateResult);
    expect(await screen.findByText("operation was not found")).toBeInTheDocument();
  });

  it("follows host theme changes", async () => {
    const host = await renderConnected();
    host.notify("ui/notifications/host-context-changed", { theme: "light" });
    await waitFor(() => expect(document.documentElement.dataset.theme).toBe("light"));
  });

  it("answers resource teardown", async () => {
    const host = await renderConnected();
    host.deliver({ jsonrpc: "2.0", id: 99, method: "ui/resource-teardown", params: { reason: "closed" } });
    await waitFor(() => expect(host.sent.some((m) => m.id === 99 && "result" in m)).toBe(true));
  });

  it("ignores messages that do not come from the host", async () => {
    const host = await renderConnected();
    host.deliver({ jsonrpc: "2.0", method: "ui/notifications/tool-result", params: mutateResult }, window);
    await new Promise((resolve) => setTimeout(resolve, 20));
    expect(host.toolCalls("get_operation")).toHaveLength(0);
    expect(screen.getByText("Preparing the approval request…")).toBeInTheDocument();
  });
});

describe("operationKindLabel", () => {
  it("names record and schema changes", () => {
    expect(operationKindLabel(makeOperation())).toBe("Update records");
    expect(
      operationKindLabel(
        makeOperation({
          operations: [
            { type: "create_records", table: "a", records: [] },
            { type: "delete_records", table: "b", records: [] },
          ],
        }),
      ),
    ).toBe("Create records, Delete records");
    expect(operationKindLabel(makeOperation({ operation_type: "schema_mutation", operations: [] }))).toBe(
      "Schema change",
    );
  });
});

describe("modelContextSummary", () => {
  it("summarizes the outcome for the model", () => {
    const text = modelContextSummary(
      "approve",
      makeOperation({ status: "completed", result: { created_record_ids: ["a", "b"], completed_batches: 1 } }),
    );
    expect(text).toContain("approved Airtable operation op_123");
    expect(text).toContain("Current status: completed.");
    expect(text).toContain("Created 2, updated 0, deleted 0 records.");
  });
});
