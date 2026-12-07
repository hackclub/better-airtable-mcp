package mcp

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
)

const testAppURI = "ui://better-airtable/approval"

// stagedTool stands in for mutate: model-visible, linked to the card.
type stagedTool struct{}

func (stagedTool) Definition() ToolDefinition {
	return ToolDefinition{
		Name:        "staged_tool",
		Description: "Model-visible tool rendered by the approval card.",
		InputSchema: map[string]any{"type": "object"},
		Meta:        &ToolMeta{UI: &ToolUIMeta{ResourceURI: testAppURI}},
	}
}

func (stagedTool) Call(context.Context, json.RawMessage) (ToolCallResult, error) {
	return TextResult("staged", nil), nil
}

// appOnlyTool stands in for approve_operation.
type appOnlyTool struct{ calls *int }

func (appOnlyTool) Definition() ToolDefinition {
	return ToolDefinition{
		Name:        "app_only_tool",
		Description: "App-only tool.",
		InputSchema: map[string]any{"type": "object"},
		Meta:        &ToolMeta{UI: &ToolUIMeta{ResourceURI: testAppURI, Visibility: []string{ToolVisibilityApp}}},
	}
}

func (t appOnlyTool) Call(context.Context, json.RawMessage) (ToolCallResult, error) {
	if t.calls != nil {
		*t.calls++
	}
	return TextResult("approved", nil), nil
}

func testAppResource() Resource {
	border := true
	return Resource{
		URI:      testAppURI,
		Name:     "approval",
		MIMEType: AppsMIMEType,
		Meta:     &ResourceMeta{UI: &ResourceUIMeta{PrefersBorder: &border}},
		Text:     "<!doctype html><html><body><div id=\"root\"></div></body></html>",
	}
}

func appsCapabilities() map[string]any {
	return map[string]any{
		"capabilities": map[string]any{
			"extensions": map[string]any{
				AppsExtensionID: map[string]any{"mimeTypes": []string{AppsMIMEType}},
			},
		},
	}
}

func initializeWith(t *testing.T, handler *Handler, params map[string]any) (string, map[string]any) {
	t.Helper()
	body := map[string]any{"jsonrpc": "2.0", "id": 1, "method": "initialize"}
	if params != nil {
		body["params"] = params
	}
	recorder, response := performRPCRequest(t, handler, "", body)
	sessionID := recorder.Header().Get(SessionHeader)
	if sessionID == "" {
		t.Fatal("expected initialize to issue a session id")
	}
	return sessionID, response
}

func listToolNames(t *testing.T, handler *Handler, sessionID string) map[string]map[string]any {
	t.Helper()
	_, response := performRPCRequest(t, handler, sessionID, map[string]any{"jsonrpc": "2.0", "id": 2, "method": "tools/list"})
	tools := response["result"].(map[string]any)["tools"].([]any)
	byName := make(map[string]map[string]any, len(tools))
	for _, raw := range tools {
		tool := raw.(map[string]any)
		byName[tool["name"].(string)] = tool
	}
	return byName
}

func newAppsHandler(calls *int) *Handler {
	return NewHandler("better-airtable-mcp", "0.1.0", []Tool{stagedTool{}, appOnlyTool{calls: calls}}, WithResources(testAppResource()))
}

func TestInitializeAdvertisesResourcesAndAppsExtension(t *testing.T) {
	handler := newAppsHandler(nil)
	_, response := initializeWith(t, handler, appsCapabilities())

	capabilities := response["result"].(map[string]any)["capabilities"].(map[string]any)
	if _, ok := capabilities["tools"]; !ok {
		t.Fatalf("expected tools capability, got %#v", capabilities)
	}
	if _, ok := capabilities["resources"].(map[string]any); !ok {
		t.Fatalf("expected resources capability, got %#v", capabilities)
	}
	extensions, ok := capabilities["extensions"].(map[string]any)
	if !ok {
		t.Fatalf("expected extensions capability, got %#v", capabilities)
	}
	ui, ok := extensions[AppsExtensionID].(map[string]any)
	if !ok {
		t.Fatalf("expected %s extension, got %#v", AppsExtensionID, extensions)
	}
	mimeTypes := ui["mimeTypes"].([]any)
	if len(mimeTypes) != 1 || mimeTypes[0] != AppsMIMEType {
		t.Fatalf("unexpected extension mime types %#v", mimeTypes)
	}
}

func TestInitializeWithoutResourcesOmitsResourcesCapability(t *testing.T) {
	handler := NewHandler("better-airtable-mcp", "0.1.0", []Tool{testTool{}})
	_, response := initializeWith(t, handler, nil)
	capabilities := response["result"].(map[string]any)["capabilities"].(map[string]any)
	if _, ok := capabilities["resources"]; ok {
		t.Fatalf("expected no resources capability without resources, got %#v", capabilities)
	}
}

func TestToolsListCarriesUIResourceURI(t *testing.T) {
	handler := newAppsHandler(nil)
	sessionID, _ := initializeWith(t, handler, appsCapabilities())

	tools := listToolNames(t, handler, sessionID)
	staged, ok := tools["staged_tool"]
	if !ok {
		t.Fatalf("expected staged_tool in %#v", tools)
	}
	ui := staged["_meta"].(map[string]any)["ui"].(map[string]any)
	if ui["resourceUri"] != testAppURI {
		t.Fatalf("expected resourceUri %q, got %#v", testAppURI, ui)
	}
	if _, ok := ui["visibility"]; ok {
		t.Fatalf("model-visible tool should leave visibility at the default, got %#v", ui)
	}

	appOnly, ok := tools["app_only_tool"]
	if !ok {
		t.Fatalf("expected app_only_tool for an MCP Apps client, got %#v", tools)
	}
	visibility := appOnly["_meta"].(map[string]any)["ui"].(map[string]any)["visibility"].([]any)
	if len(visibility) != 1 || visibility[0] != ToolVisibilityApp {
		t.Fatalf("expected app-only visibility, got %#v", visibility)
	}
}

func TestToolsListOmitsTestToolMetaWhenUnset(t *testing.T) {
	handler := NewHandler("better-airtable-mcp", "0.1.0", []Tool{testTool{}})
	sessionID := initializeSession(t, handler)
	tools := listToolNames(t, handler, sessionID)
	if _, ok := tools["test_tool"]["_meta"]; ok {
		t.Fatalf("expected no _meta on a tool without UI metadata, got %#v", tools["test_tool"])
	}
}

func TestAppOnlyToolsHiddenFromClientsWithoutApps(t *testing.T) {
	calls := 0
	handler := newAppsHandler(&calls)

	for name, params := range map[string]map[string]any{
		"no params":           nil,
		"other extension":     {"capabilities": map[string]any{"extensions": map[string]any{"example.com/other": map[string]any{}}}},
		"wrong mime type":     {"capabilities": map[string]any{"extensions": map[string]any{AppsExtensionID: map[string]any{"mimeTypes": []string{"text/plain"}}}}},
		"plain tools support": {"capabilities": map[string]any{"tools": map[string]any{}}},
	} {
		t.Run(name, func(t *testing.T) {
			sessionID, _ := initializeWith(t, handler, params)
			tools := listToolNames(t, handler, sessionID)
			if _, ok := tools["app_only_tool"]; ok {
				t.Fatalf("app-only tool must not be listed for a client without MCP Apps: %#v", tools)
			}
			if _, ok := tools["staged_tool"]; !ok {
				t.Fatalf("model-visible tool should still be listed: %#v", tools)
			}

			_, response := performRPCRequest(t, handler, sessionID, map[string]any{
				"jsonrpc": "2.0", "id": 3, "method": "tools/call",
				"params": map[string]any{"name": "app_only_tool", "arguments": map[string]any{}},
			})
			result := response["result"].(map[string]any)
			if result["isError"] != true || !strings.Contains(firstText(result), "unknown tool") {
				t.Fatalf("expected app-only tool call to be refused, got %#v", result)
			}
		})
	}
	if calls != 0 {
		t.Fatalf("app-only tool ran %d time(s) for clients without MCP Apps", calls)
	}
}

func TestAppOnlyToolCallableForAppsClient(t *testing.T) {
	calls := 0
	handler := newAppsHandler(&calls)
	sessionID, _ := initializeWith(t, handler, appsCapabilities())

	_, response := performRPCRequest(t, handler, sessionID, map[string]any{
		"jsonrpc": "2.0", "id": 3, "method": "tools/call",
		"params": map[string]any{"name": "app_only_tool", "arguments": map[string]any{}},
	})
	result := response["result"].(map[string]any)
	if result["isError"] == true || calls != 1 {
		t.Fatalf("expected the app-only tool to run once, got calls=%d result=%#v", calls, result)
	}
}

func TestResourcesList(t *testing.T) {
	handler := newAppsHandler(nil)
	sessionID, _ := initializeWith(t, handler, appsCapabilities())

	_, response := performRPCRequest(t, handler, sessionID, map[string]any{"jsonrpc": "2.0", "id": 4, "method": "resources/list"})
	resources := response["result"].(map[string]any)["resources"].([]any)
	if len(resources) != 1 {
		t.Fatalf("expected one resource, got %#v", resources)
	}
	resource := resources[0].(map[string]any)
	if resource["uri"] != testAppURI || resource["mimeType"] != AppsMIMEType || resource["name"] != "approval" {
		t.Fatalf("unexpected resource entry %#v", resource)
	}
	if _, ok := resource["text"]; ok {
		t.Fatal("resources/list must not inline resource contents")
	}
}

func TestResourcesTemplatesListIsEmpty(t *testing.T) {
	handler := newAppsHandler(nil)
	sessionID, _ := initializeWith(t, handler, nil)
	_, response := performRPCRequest(t, handler, sessionID, map[string]any{"jsonrpc": "2.0", "id": 4, "method": "resources/templates/list"})
	templates := response["result"].(map[string]any)["resourceTemplates"].([]any)
	if len(templates) != 0 {
		t.Fatalf("expected no resource templates, got %#v", templates)
	}
}

func TestResourcesReadReturnsAppHTML(t *testing.T) {
	handler := newAppsHandler(nil)
	sessionID, _ := initializeWith(t, handler, appsCapabilities())

	_, response := performRPCRequest(t, handler, sessionID, map[string]any{
		"jsonrpc": "2.0", "id": 5, "method": "resources/read",
		"params": map[string]any{"uri": testAppURI},
	})
	contents := response["result"].(map[string]any)["contents"].([]any)
	if len(contents) != 1 {
		t.Fatalf("expected one content item, got %#v", contents)
	}
	item := contents[0].(map[string]any)
	if item["uri"] != testAppURI {
		t.Fatalf("unexpected uri %#v", item["uri"])
	}
	if item["mimeType"] != "text/html;profile=mcp-app" {
		t.Fatalf("unexpected mime type %#v", item["mimeType"])
	}
	if !strings.Contains(item["text"].(string), `<div id="root">`) {
		t.Fatalf("expected the HTML document, got %#v", item["text"])
	}
	ui := item["_meta"].(map[string]any)["ui"].(map[string]any)
	if ui["prefersBorder"] != true {
		t.Fatalf("expected prefersBorder, got %#v", ui)
	}
	if _, ok := ui["csp"]; ok {
		t.Fatalf("the card needs no network access, so no csp should be declared: %#v", ui)
	}
}

func TestResourcesReadWorksWithoutAppsCapability(t *testing.T) {
	// Reading the resource is harmless; only app-only tools are gated.
	handler := newAppsHandler(nil)
	sessionID, _ := initializeWith(t, handler, nil)
	_, response := performRPCRequest(t, handler, sessionID, map[string]any{
		"jsonrpc": "2.0", "id": 5, "method": "resources/read",
		"params": map[string]any{"uri": testAppURI},
	})
	if _, ok := response["result"].(map[string]any); !ok {
		t.Fatalf("expected a read result, got %#v", response)
	}
}

func TestResourcesReadUnknownURI(t *testing.T) {
	handler := newAppsHandler(nil)
	sessionID, _ := initializeWith(t, handler, appsCapabilities())

	_, response := performRPCRequest(t, handler, sessionID, map[string]any{
		"jsonrpc": "2.0", "id": 6, "method": "resources/read",
		"params": map[string]any{"uri": "ui://better-airtable/nope"},
	})
	rpcErr, ok := response["error"].(map[string]any)
	if !ok {
		t.Fatalf("expected an error for an unknown resource, got %#v", response)
	}
	if rpcErr["code"].(float64) != resourceNotFoundCode {
		t.Fatalf("expected code %d, got %#v", resourceNotFoundCode, rpcErr)
	}
}

func TestResourcesReadRequiresURI(t *testing.T) {
	handler := newAppsHandler(nil)
	sessionID, _ := initializeWith(t, handler, nil)
	_, response := performRPCRequest(t, handler, sessionID, map[string]any{
		"jsonrpc": "2.0", "id": 7, "method": "resources/read",
		"params": map[string]any{},
	})
	rpcErr, ok := response["error"].(map[string]any)
	if !ok || rpcErr["code"].(float64) != -32602 {
		t.Fatalf("expected invalid params error, got %#v", response)
	}
}

func TestWithResourcesRejectsOversizedResource(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("expected a panic for a resource over the size limit")
		}
	}()
	resource := testAppResource()
	resource.Text = strings.Repeat("x", AppsMaxResourceBytes+1)
	NewHandler("better-airtable-mcp", "0.1.0", nil, WithResources(resource))
}

func TestClientSupportsApps(t *testing.T) {
	cases := map[string]struct {
		params string
		want   bool
	}{
		"empty":               {``, false},
		"no capabilities":     {`{}`, false},
		"extensions":          {`{"capabilities":{"extensions":{"io.modelcontextprotocol/ui":{"mimeTypes":["text/html;profile=mcp-app"]}}}}`, true},
		"spaced mime type":    {`{"capabilities":{"extensions":{"io.modelcontextprotocol/ui":{"mimeTypes":["text/html; profile=mcp-app"]}}}}`, true},
		"experimental":        {`{"capabilities":{"experimental":{"io.modelcontextprotocol/ui":{"mimeTypes":["text/html;profile=mcp-app"]}}}}`, true},
		"no mime types":       {`{"capabilities":{"extensions":{"io.modelcontextprotocol/ui":{}}}}`, true},
		"other mime type":     {`{"capabilities":{"extensions":{"io.modelcontextprotocol/ui":{"mimeTypes":["text/plain"]}}}}`, false},
		"malformed extension": {`{"capabilities":{"extensions":{"io.modelcontextprotocol/ui":"yes"}}}`, false},
		"malformed params":    {`[1,2]`, false},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			if got := clientSupportsApps(json.RawMessage(tc.params)); got != tc.want {
				t.Fatalf("clientSupportsApps(%s) = %v, want %v", tc.params, got, tc.want)
			}
		})
	}
}

func TestToolDefinitionAppOnly(t *testing.T) {
	cases := map[string]struct {
		meta *ToolMeta
		want bool
	}{
		"no meta":          {nil, false},
		"no ui":            {&ToolMeta{}, false},
		"default":          {&ToolMeta{UI: &ToolUIMeta{ResourceURI: testAppURI}}, false},
		"model and app":    {&ToolMeta{UI: &ToolUIMeta{Visibility: []string{ToolVisibilityModel, ToolVisibilityApp}}}, false},
		"app only":         {&ToolMeta{UI: &ToolUIMeta{Visibility: []string{ToolVisibilityApp}}}, true},
		"unknown audience": {&ToolMeta{UI: &ToolUIMeta{Visibility: []string{"other"}}}, true},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			if got := (ToolDefinition{Meta: tc.meta}).AppOnly(); got != tc.want {
				t.Fatalf("AppOnly() = %v, want %v", got, tc.want)
			}
		})
	}
}

func firstText(result map[string]any) string {
	content, _ := result["content"].([]any)
	if len(content) == 0 {
		return ""
	}
	text, _ := content[0].(map[string]any)["text"].(string)
	return text
}
