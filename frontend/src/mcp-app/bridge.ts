// Minimal MCP Apps (io.modelcontextprotocol/ui, protocol 2026-01-26) view-side
// bridge: JSON-RPC 2.0 over postMessage with the host window.

export const MCP_APPS_PROTOCOL_VERSION = "2026-01-26";

export interface ToolContentBlock {
  type: string;
  text?: string;
}

export interface CallToolResult {
  content?: ToolContentBlock[];
  structuredContent?: unknown;
  isError?: boolean;
  _meta?: Record<string, unknown>;
}

export interface HostStyles {
  variables?: Record<string, string | undefined>;
  css?: { fonts?: string };
}

export interface HostContext {
  theme?: "light" | "dark";
  styles?: HostStyles;
  displayMode?: string;
  locale?: string;
  [key: string]: unknown;
}

export interface InitializeResult {
  protocolVersion?: string;
  hostInfo?: { name?: string; version?: string };
  hostCapabilities?: Record<string, unknown>;
  hostContext?: HostContext;
}

interface JSONRPCMessage {
  jsonrpc: "2.0";
  id?: number | string;
  method?: string;
  params?: unknown;
  result?: unknown;
  error?: { code: number; message: string };
}

type NotificationHandler = (params: unknown) => void;

export class BridgeError extends Error {
  code: number;
  constructor(code: number, message: string) {
    super(message);
    this.code = code;
  }
}

export interface BridgeOptions {
  // The host window. Defaults to window.parent.
  host?: Window;
  // The view's own window, whose "message" events are read. Defaults to window.
  self?: Window;
  requestTimeoutMs?: number;
}

export class McpAppBridge {
  private host: Window;
  private self: Window;
  private nextID = 1;
  private pending = new Map<
    number | string,
    { resolve: (value: unknown) => void; reject: (reason: unknown) => void; timer: number }
  >();
  private handlers = new Map<string, Set<NotificationHandler>>();
  private timeoutMs: number;
  private listener = (event: MessageEvent) => this.receive(event);

  constructor(options: BridgeOptions = {}) {
    this.self = options.self ?? window;
    this.host = options.host ?? this.self.parent;
    this.timeoutMs = options.requestTimeoutMs ?? 120_000;
    this.self.addEventListener("message", this.listener);
  }

  close() {
    this.self.removeEventListener("message", this.listener);
    for (const entry of this.pending.values()) {
      window.clearTimeout(entry.timer);
      entry.reject(new BridgeError(-32000, "bridge closed"));
    }
    this.pending.clear();
  }

  on(method: string, handler: NotificationHandler): () => void {
    let set = this.handlers.get(method);
    if (!set) {
      set = new Set();
      this.handlers.set(method, set);
    }
    set.add(handler);
    return () => set?.delete(handler);
  }

  request<T = unknown>(method: string, params?: unknown): Promise<T> {
    const id = this.nextID++;
    return new Promise<T>((resolve, reject) => {
      const timer = window.setTimeout(() => {
        this.pending.delete(id);
        reject(new BridgeError(-32001, `${method} timed out`));
      }, this.timeoutMs);
      this.pending.set(id, { resolve: resolve as (value: unknown) => void, reject, timer });
      this.post({ jsonrpc: "2.0", id, method, params });
    });
  }

  notify(method: string, params?: unknown) {
    this.post({ jsonrpc: "2.0", method, params });
  }

  async initialize(appInfo: { name: string; version: string }): Promise<InitializeResult> {
    const result = await this.request<InitializeResult>("ui/initialize", {
      protocolVersion: MCP_APPS_PROTOCOL_VERSION,
      appInfo,
      clientInfo: appInfo,
      appCapabilities: { availableDisplayModes: ["inline"] },
      capabilities: {},
    });
    this.notify("ui/notifications/initialized", {});
    return result ?? {};
  }

  callTool(name: string, args: Record<string, unknown>): Promise<CallToolResult> {
    return this.request<CallToolResult>("tools/call", { name, arguments: args });
  }

  openLink(url: string): Promise<unknown> {
    return this.request("ui/open-link", { url });
  }

  updateModelContext(text: string, structuredContent?: Record<string, unknown>): Promise<unknown> {
    return this.request("ui/update-model-context", {
      content: [{ type: "text", text }],
      ...(structuredContent ? { structuredContent } : {}),
    });
  }

  sizeChanged(width: number, height: number) {
    this.notify("ui/notifications/size-changed", { width, height });
  }

  private post(message: JSONRPCMessage) {
    // The view runs in a sandboxed, opaque-origin iframe, so the host's
    // origin cannot be named; the host validates the message source.
    this.host.postMessage(message, "*");
  }

  private receive(event: MessageEvent) {
    // Only the host window may drive the view.
    if (event.source !== this.host) {
      return;
    }
    const message = event.data as JSONRPCMessage | null;
    if (!message || typeof message !== "object" || message.jsonrpc !== "2.0") {
      return;
    }

    if (message.method === undefined && message.id !== undefined) {
      const entry = this.pending.get(message.id);
      if (!entry) return;
      this.pending.delete(message.id);
      window.clearTimeout(entry.timer);
      if (message.error) {
        entry.reject(new BridgeError(message.error.code, message.error.message));
      } else {
        entry.resolve(message.result);
      }
      return;
    }

    if (!message.method) {
      return;
    }

    if (message.id !== undefined) {
      // Host -> view requests. Teardown and ping need only an empty result.
      if (message.method === "ui/resource-teardown" || message.method === "ping") {
        this.dispatch(message.method, message.params);
        this.post({ jsonrpc: "2.0", id: message.id, result: {} });
      } else {
        this.post({
          jsonrpc: "2.0",
          id: message.id,
          error: { code: -32601, message: "method not found" },
        });
      }
      return;
    }

    this.dispatch(message.method, message.params);
  }

  private dispatch(method: string, params: unknown) {
    const set = this.handlers.get(method);
    if (!set) return;
    for (const handler of set) {
      handler(params);
    }
  }
}

// applyHostContext applies the host theme, CSS variables, and font CSS to the
// document. Views must not rely on any variable being present, so the
// stylesheet carries fallbacks for every one.
export function applyHostContext(context: HostContext | undefined, doc: Document = document) {
  if (!context) return;
  const root = doc.documentElement;
  if (context.theme === "light" || context.theme === "dark") {
    root.dataset.theme = context.theme;
    root.style.colorScheme = context.theme;
  }
  const variables = context.styles?.variables;
  if (variables) {
    for (const [name, value] of Object.entries(variables)) {
      if (!name.startsWith("--")) continue;
      if (value === undefined || value === null || value === "") {
        root.style.removeProperty(name);
      } else {
        root.style.setProperty(name, String(value));
      }
    }
  }
  const fonts = context.styles?.css?.fonts;
  if (typeof fonts === "string" && fonts.trim() !== "") {
    let style = doc.getElementById("host-fonts") as HTMLStyleElement | null;
    if (!style) {
      style = doc.createElement("style");
      style.id = "host-fonts";
      doc.head.appendChild(style);
    }
    style.textContent = fonts;
  }
}
