package tools

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/hackclub/better-airtable-mcp/internal/approval"
	"github.com/hackclub/better-airtable-mcp/internal/config"
	"github.com/hackclub/better-airtable-mcp/internal/mcp"
	"github.com/hackclub/better-airtable-mcp/internal/oauth"
	"github.com/jackc/pgx/v5"
)

// fakeApproval is an in-memory ApprovalService holding one operation.
type fakeApproval struct {
	ownerID   string
	view      approval.OperationView
	ownerErr  error
	approves  int
	rejects   int
	approveTo string
}

func (f *fakeApproval) PrepareMutation(context.Context, string, approval.MutationRequest) (approval.PreparedMutation, error) {
	return approval.PreparedMutation{}, errors.New("not used")
}

func (f *fakeApproval) PrepareSchemaMutation(context.Context, string, approval.SchemaMutationRequest) (approval.PreparedMutation, error) {
	return approval.PreparedMutation{}, errors.New("not used")
}

func (f *fakeApproval) OperationOwner(_ context.Context, operationID string) (string, error) {
	if f.ownerErr != nil {
		return "", f.ownerErr
	}
	if operationID != f.view.OperationID {
		return "", pgx.ErrNoRows
	}
	return f.ownerID, nil
}

func (f *fakeApproval) GetOperation(_ context.Context, operationID string) (approval.OperationView, error) {
	if operationID != f.view.OperationID {
		return approval.OperationView{}, pgx.ErrNoRows
	}
	return f.view, nil
}

func (f *fakeApproval) resolve(status string) {
	f.view.Status = status
	f.view.CanApprove = false
	f.view.CanReject = false
	now := time.Date(2026, 4, 1, 12, 5, 0, 0, time.UTC)
	f.view.ResolvedAt = &now
}

func (f *fakeApproval) Approve(context.Context, string) (approval.OperationView, error) {
	f.approves++
	status := f.approveTo
	if status == "" {
		status = "completed"
	}
	f.resolve(status)
	f.view.Result = &approval.ExecutionResult{UpdatedRecordIDs: []string{"rec1"}, CompletedBatches: 1}
	return f.view, nil
}

func (f *fakeApproval) Reject(context.Context, string) (approval.OperationView, error) {
	f.rejects++
	f.resolve("rejected")
	return f.view, nil
}

func pendingFakeApproval() *fakeApproval {
	return &fakeApproval{
		ownerID: "user_1",
		view: approval.OperationView{
			OperationID: "op_abc",
			Status:      "pending_approval",
			ApprovalURL: "https://example.test/approve/op_abc",
			BaseID:      "appProjects",
			BaseName:    "Project Tracker",
			Summary:     "Update 1 record in projects",
			CanApprove:  true,
			CanReject:   true,
		},
	}
}

func appToolRuntime(fake *fakeApproval) *Runtime {
	return &Runtime{Approval: fake}
}

func callAppTool(t *testing.T, tool mcp.Tool, ctx context.Context, operationID string) (mcp.ToolCallResult, error) {
	t.Helper()
	raw, err := json.Marshal(map[string]any{"operation_id": operationID})
	if err != nil {
		t.Fatal(err)
	}
	return tool.Call(ctx, raw)
}

func resultOperation(t *testing.T, result mcp.ToolCallResult) approval.OperationView {
	t.Helper()
	payload, ok := result.StructuredContent.(map[string]any)
	if !ok {
		t.Fatalf("expected structured payload, got %#v", result.StructuredContent)
	}
	view, ok := payload["operation"].(approval.OperationView)
	if !ok {
		t.Fatalf("expected an operation view, got %#v", payload)
	}
	return view
}

func TestGetOperationToolReturnsFullView(t *testing.T) {
	fake := pendingFakeApproval()
	result, err := callAppTool(t, NewGetOperationTool(appToolRuntime(fake)), authedContext(), "op_abc")
	if err != nil || result.IsError {
		t.Fatalf("unexpected failure err=%v result=%#v", err, result)
	}
	view := resultOperation(t, result)
	if view.OperationID != "op_abc" || view.Status != "pending_approval" || view.ApprovalURL == "" {
		t.Fatalf("unexpected view %#v", view)
	}
	if fake.approves != 0 || fake.rejects != 0 {
		t.Fatal("get_operation must not resolve the operation")
	}
}

func TestApproveOperationToolApprovesOnce(t *testing.T) {
	fake := pendingFakeApproval()
	tool := NewApproveOperationTool(appToolRuntime(fake))

	result, err := callAppTool(t, tool, authedContext(), "op_abc")
	if err != nil || result.IsError {
		t.Fatalf("unexpected failure err=%v result=%#v", err, result)
	}
	if view := resultOperation(t, result); view.Status != "completed" || view.Result == nil {
		t.Fatalf("expected the executed view, got %#v", view)
	}
	if fake.approves != 1 {
		t.Fatalf("expected one approval, got %d", fake.approves)
	}

	// Pressing Approve again reports the settled state instead of re-running.
	again, err := callAppTool(t, tool, authedContext(), "op_abc")
	if err != nil {
		t.Fatalf("unexpected error %v", err)
	}
	if !again.IsError || !strings.Contains(again.Content[0].Text, "can no longer be approved") {
		t.Fatalf("expected a double-approve error, got %#v", again)
	}
	if view := resultOperation(t, again); view.Status != "completed" {
		t.Fatalf("expected the current view with the error, got %#v", view)
	}
	if fake.approves != 1 {
		t.Fatalf("double approve must not execute again, got %d approvals", fake.approves)
	}
}

func TestRejectOperationToolRejects(t *testing.T) {
	fake := pendingFakeApproval()
	result, err := callAppTool(t, NewRejectOperationTool(appToolRuntime(fake)), authedContext(), "op_abc")
	if err != nil || result.IsError {
		t.Fatalf("unexpected failure err=%v result=%#v", err, result)
	}
	if view := resultOperation(t, result); view.Status != "rejected" {
		t.Fatalf("expected rejected, got %#v", view)
	}
	if fake.rejects != 1 || fake.approves != 0 {
		t.Fatalf("expected exactly one reject, got approves=%d rejects=%d", fake.approves, fake.rejects)
	}

	// Approving after a rejection is refused.
	approveResult, err := callAppTool(t, NewApproveOperationTool(appToolRuntime(fake)), authedContext(), "op_abc")
	if err != nil {
		t.Fatal(err)
	}
	if !approveResult.IsError || fake.approves != 0 {
		t.Fatalf("expected approve after reject to be refused, got %#v", approveResult)
	}
}

func TestAppToolsRefuseExpiredOperation(t *testing.T) {
	fake := pendingFakeApproval()
	fake.resolve("expired")
	for _, tool := range []mcp.Tool{NewApproveOperationTool(appToolRuntime(fake)), NewRejectOperationTool(appToolRuntime(fake))} {
		result, err := callAppTool(t, tool, authedContext(), "op_abc")
		if err != nil {
			t.Fatal(err)
		}
		if !result.IsError || !strings.Contains(result.Content[0].Text, "expired") {
			t.Fatalf("%s: expected an expired error, got %#v", tool.Definition().Name, result)
		}
	}
	if fake.approves != 0 || fake.rejects != 0 {
		t.Fatal("an expired operation must not be resolved")
	}
}

func TestAppToolsHideOtherUsersOperations(t *testing.T) {
	fake := pendingFakeApproval()
	ctx := oauth.ContextWithUserID(context.Background(), "user_2")
	for _, tool := range []mcp.Tool{
		NewGetOperationTool(appToolRuntime(fake)),
		NewApproveOperationTool(appToolRuntime(fake)),
		NewRejectOperationTool(appToolRuntime(fake)),
	} {
		result, err := callAppTool(t, tool, ctx, "op_abc")
		if err != nil {
			t.Fatal(err)
		}
		if !result.IsError || result.Content[0].Text != "operation was not found" {
			t.Fatalf("%s: expected not found for another user, got %#v", tool.Definition().Name, result)
		}
		if payload := result.StructuredContent.(map[string]any); payload["operation"] != nil {
			t.Fatalf("%s: leaked the operation to another user: %#v", tool.Definition().Name, payload)
		}
	}
	if fake.approves != 0 || fake.rejects != 0 {
		t.Fatal("another user's call must not resolve the operation")
	}
}

func TestAppToolsReportUnknownOperation(t *testing.T) {
	fake := pendingFakeApproval()
	result, err := callAppTool(t, NewApproveOperationTool(appToolRuntime(fake)), authedContext(), "op_missing")
	if err != nil {
		t.Fatal(err)
	}
	if !result.IsError || result.Content[0].Text != "operation was not found" {
		t.Fatalf("expected not found, got %#v", result)
	}
}

func TestAppToolsPropagateStoreErrors(t *testing.T) {
	fake := pendingFakeApproval()
	fake.ownerErr = errors.New("database is down")
	if _, err := callAppTool(t, NewGetOperationTool(appToolRuntime(fake)), authedContext(), "op_abc"); err == nil {
		t.Fatal("expected the store error to propagate")
	}
}

func TestAppToolsValidateInput(t *testing.T) {
	fake := pendingFakeApproval()
	tool := NewApproveOperationTool(appToolRuntime(fake))
	if _, err := callAppTool(t, tool, authedContext(), "sync_appProjects"); err == nil {
		t.Fatal("expected a sync id to be refused")
	}
	if _, err := callAppTool(t, tool, authedContext(), ""); err == nil {
		t.Fatal("expected an empty id to be refused")
	}
	if _, err := callAppTool(t, tool, context.Background(), "op_abc"); err == nil {
		t.Fatal("expected an unauthenticated call to be refused")
	}
	if fake.approves != 0 {
		t.Fatal("invalid calls must not approve")
	}
}

func TestApprovalToolDefinitionsCarryUIMeta(t *testing.T) {
	catalog := NewCatalog(config.Config{QueryDefaultLimit: 100, QueryMaxLimit: 1000}, &Runtime{})
	byName := make(map[string]mcp.ToolDefinition, len(catalog))
	for _, tool := range catalog {
		definition := tool.Definition()
		byName[definition.Name] = definition
	}

	for _, name := range []string{"mutate", "manage_schema", "check_operation"} {
		definition, ok := byName[name]
		if !ok {
			t.Fatalf("expected %s in the catalog", name)
		}
		if definition.Meta == nil || definition.Meta.UI == nil || definition.Meta.UI.ResourceURI != ApprovalAppURI {
			t.Fatalf("%s: expected _meta.ui.resourceUri %q, got %#v", name, ApprovalAppURI, definition.Meta)
		}
		if definition.AppOnly() {
			t.Fatalf("%s must stay visible to the model", name)
		}
	}

	for _, name := range []string{"get_operation", "approve_operation", "reject_operation"} {
		definition, ok := byName[name]
		if !ok {
			t.Fatalf("expected %s in the catalog", name)
		}
		if !definition.AppOnly() {
			t.Fatalf("%s must be app-only, got %#v", name, definition.Meta)
		}
	}

	// No model-visible tool may resolve an operation: approving stays a
	// human action in the card or on the approval page.
	for name, definition := range byName {
		if definition.AppOnly() {
			continue
		}
		if strings.Contains(name, "approve") || strings.Contains(name, "reject") {
			t.Fatalf("model-visible tool %s looks like it can resolve operations", name)
		}
	}
}

func TestNewResourcesServesApprovalCard(t *testing.T) {
	resources := NewResources()
	if len(resources) != 1 {
		t.Fatalf("expected one resource, got %d", len(resources))
	}
	resource := resources[0]
	if resource.URI != ApprovalAppURI || resource.MIMEType != "text/html;profile=mcp-app" {
		t.Fatalf("unexpected resource %#v", resource.URI)
	}
	if len(resource.Text) == 0 || len(resource.Text) > mcp.AppsMaxResourceBytes {
		t.Fatalf("unexpected card size %d", len(resource.Text))
	}
	if resource.Meta == nil || resource.Meta.UI == nil || resource.Meta.UI.PrefersBorder == nil || !*resource.Meta.UI.PrefersBorder {
		t.Fatalf("expected prefersBorder, got %#v", resource.Meta)
	}
	if resource.Meta.UI.CSP != nil {
		t.Fatalf("the card talks to the server only through host-proxied tools, so it should declare no CSP domains: %#v", resource.Meta.UI.CSP)
	}
}

// End to end through the MCP handler: a client that never declared MCP
// Apps cannot see or call approve_operation, so a model on such a client
// has no tool that bypasses human approval.
func TestCatalogApproveOperationHiddenFromNonAppsClients(t *testing.T) {
	fake := pendingFakeApproval()
	runtime := &Runtime{Approval: fake}
	handler := mcp.NewHandler("better-airtable-mcp", "0.1.0", NewCatalog(config.Config{QueryDefaultLimit: 100, QueryMaxLimit: 1000}, runtime), mcp.WithResources(NewResources()...))

	sessionID := rpcInitialize(t, handler, nil)
	names := rpcToolNames(t, handler, sessionID)
	for _, name := range []string{"get_operation", "approve_operation", "reject_operation"} {
		if names[name] {
			t.Fatalf("%s must not be listed for a client without MCP Apps", name)
		}
	}
	response := rpcCall(t, handler, sessionID, "tools/call", map[string]any{
		"name": "approve_operation", "arguments": map[string]any{"operation_id": "op_abc"},
	})
	if result := response["result"].(map[string]any); result["isError"] != true {
		t.Fatalf("expected approve_operation to be refused, got %#v", result)
	}
	if fake.approves != 0 {
		t.Fatal("approve_operation ran for a client without MCP Apps")
	}

	appsSession := rpcInitialize(t, handler, map[string]any{"capabilities": map[string]any{
		"extensions": map[string]any{mcp.AppsExtensionID: map[string]any{"mimeTypes": []string{mcp.AppsMIMEType}}},
	}})
	if names := rpcToolNames(t, handler, appsSession); !names["approve_operation"] {
		t.Fatal("expected approve_operation for an MCP Apps client")
	}
	response = rpcCall(t, handler, appsSession, "tools/call", map[string]any{
		"name": "approve_operation", "arguments": map[string]any{"operation_id": "op_abc"},
	})
	if result := response["result"].(map[string]any); result["isError"] == true || fake.approves != 1 {
		t.Fatalf("expected approve_operation to run once for an MCP Apps client, got %#v", result)
	}
}

func rpcPost(t *testing.T, handler http.Handler, sessionID string, body map[string]any) (*httptest.ResponseRecorder, map[string]any) {
	t.Helper()
	payload, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest(http.MethodPost, "/mcp", bytes.NewReader(payload)).WithContext(authedContext())
	if sessionID != "" {
		request.Header.Set(mcp.SessionHeader, sessionID)
	}
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)
	var response map[string]any
	if err := json.Unmarshal(recorder.Body.Bytes(), &response); err != nil {
		t.Fatalf("decode response %q: %v", recorder.Body.String(), err)
	}
	return recorder, response
}

func rpcInitialize(t *testing.T, handler http.Handler, params map[string]any) string {
	t.Helper()
	body := map[string]any{"jsonrpc": "2.0", "id": 1, "method": "initialize"}
	if params != nil {
		body["params"] = params
	}
	recorder, _ := rpcPost(t, handler, "", body)
	sessionID := recorder.Header().Get(mcp.SessionHeader)
	if sessionID == "" {
		t.Fatal("expected a session id")
	}
	return sessionID
}

func rpcCall(t *testing.T, handler http.Handler, sessionID, method string, params map[string]any) map[string]any {
	t.Helper()
	_, response := rpcPost(t, handler, sessionID, map[string]any{"jsonrpc": "2.0", "id": 2, "method": method, "params": params})
	return response
}

func rpcToolNames(t *testing.T, handler http.Handler, sessionID string) map[string]bool {
	t.Helper()
	response := rpcCall(t, handler, sessionID, "tools/list", map[string]any{})
	names := make(map[string]bool)
	for _, raw := range response["result"].(map[string]any)["tools"].([]any) {
		names[raw.(map[string]any)["name"].(string)] = true
	}
	return names
}
