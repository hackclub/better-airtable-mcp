// Package mcp implements the MCP JSON-RPC endpoint: session lifecycle,
// protocol negotiation, and dispatch to the registered tools.
package mcp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/hackclub/better-airtable-mcp/internal/httpx"
	"github.com/hackclub/better-airtable-mcp/internal/logx"
	"github.com/hackclub/better-airtable-mcp/internal/oauth"
)

type Handler struct {
	serverName    string
	serverVersion string
	tools         []Tool
	toolIndex     map[string]Tool
	resources     []Resource
	resourceIndex map[string]Resource
	sessions      *SessionManager
	heartbeat     time.Duration
	toolTimeout   time.Duration

	// streamsClosed is closed on shutdown so open SSE streams end instead of
	// holding the server's graceful shutdown until its timeout.
	streamsClosed    chan struct{}
	closeStreamsOnce sync.Once
}

// DefaultToolCallTimeout bounds one tools/call. The ingress in front of the
// server drops a POST after about 50 seconds and the client then sees a bare
// 502 with no explanation (seen in production on 2026-10-13, when tool calls
// queued behind busy syncs for 40-115 seconds). Finishing first lets the
// server return a readable, retryable error instead.
const DefaultToolCallTimeout = 40 * time.Second

type rpcRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

type rpcResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Result  any             `json:"result,omitempty"`
	Error   *rpcError       `json:"error,omitempty"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type toolCallParams struct {
	Name      string          `json:"name"`
	Arguments json.RawMessage `json:"arguments,omitempty"`
}

// Option configures a Handler.
type Option func(*Handler)

// WithResources registers static resources served by resources/list and
// resources/read. Registering any resource advertises the resources
// capability. A resource over AppsMaxResourceBytes panics at startup.
func WithResources(resources ...Resource) Option {
	return func(h *Handler) {
		for _, resource := range resources {
			if len(resource.Text) > AppsMaxResourceBytes {
				panic(fmt.Sprintf("mcp resource %s is %d bytes, over the %d byte limit", resource.URI, len(resource.Text), AppsMaxResourceBytes))
			}
			if _, exists := h.resourceIndex[resource.URI]; exists {
				panic("mcp resource registered twice: " + resource.URI)
			}
			h.resources = append(h.resources, resource)
			h.resourceIndex[resource.URI] = resource
		}
	}
}

func NewHandler(serverName, serverVersion string, tools []Tool, options ...Option) *Handler {
	index := make(map[string]Tool, len(tools))
	for _, tool := range tools {
		definition := tool.Definition()
		index[definition.Name] = tool
	}

	h := &Handler{
		serverName:    serverName,
		serverVersion: serverVersion,
		tools:         tools,
		toolIndex:     index,
		resourceIndex: make(map[string]Resource),
		sessions:      NewSessionManager(),
		heartbeat:     25 * time.Second,
		toolTimeout:   DefaultToolCallTimeout,
		streamsClosed: make(chan struct{}),
	}
	for _, option := range options {
		option(h)
	}
	return h
}

// CloseStreams ends every open SSE stream (clients reconnect to the next
// server). Register it with http.Server.RegisterOnShutdown.
func (h *Handler) CloseStreams() {
	h.closeStreamsOnce.Do(func() { close(h.streamsClosed) })
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		h.handleGet(w, r)
	case http.MethodPost:
		h.handlePost(w, r)
	case http.MethodDelete:
		h.handleDelete(w, r)
	default:
		httpx.MethodNotAllowed(w, http.MethodGet, http.MethodPost, http.MethodDelete)
	}
}

func (h *Handler) handleGet(w http.ResponseWriter, r *http.Request) {
	sessionID, ok := h.touchSession(w, r)
	if !ok {
		return
	}
	ownerID := currentSessionOwnerID(r.Context())
	flusher, ok := w.(http.Flusher)
	if !ok {
		httpx.WriteError(w, http.StatusInternalServerError, "response writer does not support streaming")
		return
	}
	w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")
	w.Header().Set(SessionHeader, sessionID)
	w.WriteHeader(http.StatusOK)

	logx.Event(r.Context(), "mcp", "mcp.stream.opened",
		"mcp_session_id", sessionID,
	)
	defer logx.Event(r.Context(), "mcp", "mcp.stream.closed",
		"mcp_session_id", sessionID,
		"reason", contextErrReason(r.Context().Err()),
	)

	h.writeSSEEvent(w, "ready", "{}")
	flusher.Flush()

	ticker := time.NewTicker(h.heartbeat)
	defer ticker.Stop()

	for {
		select {
		case <-r.Context().Done():
			return
		case <-h.streamsClosed:
			return
		case <-ticker.C:
			_, _ = h.sessions.Touch(sessionID, ownerID)
			h.writeSSEEvent(w, "ping", "{}")
			flusher.Flush()
		}
	}
}

func (h *Handler) handlePost(w http.ResponseWriter, r *http.Request) {
	defer r.Body.Close()

	var raw json.RawMessage
	if err := json.NewDecoder(r.Body).Decode(&raw); err != nil {
		logx.Event(r.Context(), "mcp", "mcp.rpc.invalid",
			"reason", "invalid_json_payload",
			"payload_bytes", 0,
			"error_kind", "validation",
			"error_message", "invalid JSON payload",
		)
		h.writeRPCError(w, nil, -32700, "invalid JSON payload")
		return
	}

	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] == '[' {
		logx.Event(r.Context(), "mcp", "mcp.rpc.invalid",
			"reason", "batch_requests_not_supported",
			"payload_bytes", len(trimmed),
			"error_kind", "validation",
			"error_message", "batch requests are not supported",
		)
		h.writeRPCError(w, nil, -32600, "batch requests are not supported")
		return
	}

	var request rpcRequest
	if err := json.Unmarshal(trimmed, &request); err != nil {
		logx.Event(r.Context(), "mcp", "mcp.rpc.invalid",
			"reason", "invalid_jsonrpc_request",
			"payload_bytes", len(trimmed),
			"error_kind", "validation",
			"error_message", logx.ErrorPreview(err),
		)
		h.writeRPCError(w, nil, -32600, "invalid JSON-RPC request")
		return
	}

	if request.JSONRPC != "2.0" {
		logx.Event(r.Context(), "mcp", "mcp.rpc.invalid",
			"reason", "invalid_jsonrpc_version",
			"payload_bytes", len(trimmed),
			"rpc_method", request.Method,
			"error_kind", "validation",
			"error_message", `jsonrpc must be "2.0"`,
		)
		h.writeRPCError(w, request.ID, -32600, "jsonrpc must be \"2.0\"")
		return
	}

	ctx := r.Context()
	startedAt := time.Now()
	if request.Method == "initialize" {
		appsUI := clientSupportsApps(request.Params)
		session, err := h.sessions.Create(currentSessionOwnerID(ctx), appsUI)
		if err != nil {
			logx.Event(ctx, "mcp", "mcp.session.create_failed",
				"rpc_method", request.Method,
				"error_kind", logx.ErrorKind(err),
				"error_message", logx.ErrorPreview(err),
			)
			h.writeRPCError(w, request.ID, -32603, "failed to create session")
			return
		}
		w.Header().Set(SessionHeader, session.ID)
		ctx = WithSessionID(ctx, session.ID)
		logx.Event(ctx, "mcp", "mcp.session.created",
			"mcp_session_id", session.ID,
			"apps_ui", appsUI,
		)
	} else {
		sessionID, ok := h.touchSession(w, r)
		if !ok {
			return
		}
		w.Header().Set(SessionHeader, sessionID)
		ctx = WithSessionID(ctx, sessionID)
	}

	result, rpcErr := h.dispatch(ctx, request)
	resultIsError := false
	if toolResult, ok := result.(ToolCallResult); ok {
		resultIsError = toolResult.IsError
	}
	attrs := []any{
		"rpc_method", request.Method,
		"duration_ms", time.Since(startedAt).Milliseconds(),
		"payload_bytes", len(trimmed),
		"result_is_error", resultIsError,
		"slow", time.Since(startedAt) >= logx.HTTPSlowRequestThreshold,
	}
	if sessionID, ok := SessionIDFromContext(ctx); ok {
		attrs = append(attrs, "mcp_session_id", sessionID)
	}
	if request.Method == "tools/call" {
		var params toolCallParams
		if err := decodeParams(request.Params, &params); err == nil {
			attrs = append(attrs,
				"tool_name", params.Name,
				"tool_args", logx.SummarizeToolArguments(params.Name, params.Arguments),
			)
		}
	}
	if rpcErr != nil {
		attrs = append(attrs,
			"error_kind", "validation",
			"error_message", logx.RedactString(rpcErr.Message),
		)
	}
	logx.Event(ctx, "mcp", "mcp.rpc.completed", attrs...)
	if len(request.ID) == 0 {
		w.WriteHeader(http.StatusAccepted)
		return
	}

	response := rpcResponse{
		JSONRPC: "2.0",
		ID:      request.ID,
		Result:  result,
		Error:   rpcErr,
	}
	httpx.WriteJSON(w, http.StatusOK, response)
}

func (h *Handler) handleDelete(w http.ResponseWriter, r *http.Request) {
	sessionID := r.Header.Get(SessionHeader)
	if sessionID == "" {
		logx.Event(r.Context(), "mcp", "mcp.session.touch_failed",
			"reason", "missing_mcp_session_id",
			"error_kind", "validation",
			"error_message", "missing mcp session id",
		)
		httpx.WriteError(w, http.StatusBadRequest, "missing mcp session id")
		return
	}
	if !h.sessions.Delete(sessionID, currentSessionOwnerID(r.Context())) {
		logx.Event(r.Context(), "mcp", "mcp.session.delete_failed",
			"mcp_session_id", sessionID,
			"reason", "session_not_found",
			"error_kind", "not_found",
			"error_message", "session was not found",
		)
		httpx.WriteError(w, http.StatusNotFound, "session was not found")
		return
	}
	logx.Event(r.Context(), "mcp", "mcp.session.deleted",
		"mcp_session_id", sessionID,
	)
	w.WriteHeader(http.StatusNoContent)
}

func (h *Handler) dispatch(ctx context.Context, request rpcRequest) (any, *rpcError) {
	switch request.Method {
	case "initialize":
		capabilities := map[string]any{
			"tools": map[string]any{
				"listChanged": false,
			},
		}
		if len(h.resources) > 0 {
			capabilities["resources"] = map[string]any{
				"listChanged": false,
				"subscribe":   false,
			}
			capabilities["extensions"] = map[string]any{
				AppsExtensionID: map[string]any{
					"mimeTypes": []string{AppsMIMEType},
				},
			}
		}
		return map[string]any{
			"protocolVersion": "2025-11-25",
			"capabilities":    capabilities,
			"serverInfo": map[string]string{
				"name":    h.serverName,
				"version": h.serverVersion,
			},
		}, nil
	case "notifications/initialized":
		return nil, nil
	case "tools/list":
		appsUI := h.sessionSupportsApps(ctx)
		definitions := make([]ToolDefinition, 0, len(h.tools))
		for _, tool := range h.tools {
			definition := tool.Definition()
			if definition.AppOnly() && !appsUI {
				continue
			}
			definitions = append(definitions, definition)
		}

		return map[string]any{"tools": definitions}, nil
	case "resources/list":
		entries := make([]resourceListEntry, 0, len(h.resources))
		for _, resource := range h.resources {
			entries = append(entries, resource.listEntry())
		}
		return map[string]any{"resources": entries}, nil
	case "resources/templates/list":
		return map[string]any{"resourceTemplates": []any{}}, nil
	case "resources/read":
		var params resourceReadParams
		if err := decodeParams(request.Params, &params); err != nil {
			return nil, &rpcError{Code: -32602, Message: err.Error()}
		}
		if params.URI == "" {
			return nil, &rpcError{Code: -32602, Message: "resources/read requires a uri"}
		}
		resource, ok := h.resourceIndex[params.URI]
		if !ok {
			return nil, &rpcError{Code: resourceNotFoundCode, Message: "resource not found"}
		}
		return map[string]any{"contents": []resourceContents{{
			URI:      resource.URI,
			MIMEType: resource.MIMEType,
			Text:     resource.Text,
			Meta:     resource.Meta,
		}}}, nil
	case "tools/call":
		var params toolCallParams
		if err := decodeParams(request.Params, &params); err != nil {
			return nil, &rpcError{Code: -32602, Message: err.Error()}
		}
		if params.Name == "" {
			return nil, &rpcError{Code: -32602, Message: "tools/call requires a tool name"}
		}

		tool, ok := h.toolIndex[params.Name]
		// App-only tools do not exist for clients that never declared MCP
		// Apps support: such a client would show them to the model.
		if !ok || (tool.Definition().AppOnly() && !h.sessionSupportsApps(ctx)) {
			return ErrorResult(fmt.Sprintf("unknown tool %q", params.Name), nil), nil
		}

		callCtx := ctx
		if h.toolTimeout > 0 {
			var cancel context.CancelFunc
			callCtx, cancel = context.WithTimeout(ctx, h.toolTimeout)
			defer cancel()
		}
		result, err := tool.Call(callCtx, params.Arguments)
		if err != nil {
			if ctx.Err() == nil && errors.Is(callCtx.Err(), context.DeadlineExceeded) {
				return ErrorResult(toolTimeoutMessage(params.Name, h.toolTimeout), nil), nil
			}
			return ErrorResult(err.Error(), nil), nil
		}
		return result, nil
	default:
		return nil, &rpcError{Code: -32601, Message: "method not found"}
	}
}

// sessionSupportsApps reports whether the request's session declared MCP
// Apps support at initialize.
func (h *Handler) sessionSupportsApps(ctx context.Context) bool {
	sessionID, ok := SessionIDFromContext(ctx)
	if !ok {
		return false
	}
	session, ok := h.sessions.Get(sessionID)
	return ok && session.AppsUI
}

func toolTimeoutMessage(toolName string, timeout time.Duration) string {
	return fmt.Sprintf("%s did not finish within %s because the server is busy, usually because a sync is still writing this base's cache. "+
		"Retry in a minute. To watch the sync, call check_operation with operation_id \"sync_<base id>\".", toolName, timeout)
}

func (h *Handler) writeRPCError(w http.ResponseWriter, id json.RawMessage, code int, message string) {
	httpx.WriteJSON(w, http.StatusOK, rpcResponse{
		JSONRPC: "2.0",
		ID:      id,
		Error: &rpcError{
			Code:    code,
			Message: message,
		},
	})
}

func decodeParams(raw json.RawMessage, dst any) error {
	if len(bytes.TrimSpace(raw)) == 0 {
		raw = []byte("{}")
	}

	if err := json.Unmarshal(raw, dst); err != nil {
		return fmt.Errorf("invalid params: %w", err)
	}

	return nil
}

func (h *Handler) touchSession(w http.ResponseWriter, r *http.Request) (string, bool) {
	sessionID := r.Header.Get(SessionHeader)
	if sessionID == "" {
		logx.Event(r.Context(), "mcp", "mcp.session.touch_failed",
			"reason", "missing_mcp_session_id",
			"error_kind", "validation",
			"error_message", "missing mcp session id",
		)
		httpx.WriteError(w, http.StatusBadRequest, "missing mcp session id")
		return "", false
	}
	if _, ok := h.sessions.Touch(sessionID, currentSessionOwnerID(r.Context())); !ok {
		logx.Event(r.Context(), "mcp", "mcp.session.touch_failed",
			"mcp_session_id", sessionID,
			"reason", "session_not_found",
			"error_kind", "not_found",
			"error_message", "session was not found",
		)
		httpx.WriteError(w, http.StatusNotFound, "session was not found")
		return "", false
	}
	return sessionID, true
}

func currentSessionOwnerID(ctx context.Context) string {
	if userID, ok := oauth.UserIDFromContext(ctx); ok {
		return userID
	}
	return ""
}

func (h *Handler) writeSSEEvent(w http.ResponseWriter, eventName, data string) {
	_, _ = fmt.Fprintf(w, "event: %s\ndata: %s\n\n", eventName, data)
}

func (h *Handler) RunSessionExpiryLoop(ctx context.Context, interval time.Duration) {
	h.sessions.RunExpiryLoop(ctx, interval)
}

func contextErrReason(err error) string {
	switch err {
	case context.Canceled:
		return "canceled"
	case context.DeadlineExceeded:
		return "deadline_exceeded"
	default:
		return ""
	}
}
