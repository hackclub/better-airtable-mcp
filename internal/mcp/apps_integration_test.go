//go:build integration

package mcp_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	embeddedpostgres "github.com/fergusstrange/embedded-postgres"

	"github.com/hackclub/better-airtable-mcp/internal/approval"
	"github.com/hackclub/better-airtable-mcp/internal/config"
	"github.com/hackclub/better-airtable-mcp/internal/cryptoutil"
	"github.com/hackclub/better-airtable-mcp/internal/db"
	"github.com/hackclub/better-airtable-mcp/internal/mcp"
	"github.com/hackclub/better-airtable-mcp/internal/oauth"
	syncer "github.com/hackclub/better-airtable-mcp/internal/sync"
	"github.com/hackclub/better-airtable-mcp/internal/tools"
)

// TestInlineApprovalFlowOverMCPApps drives the MCP Apps approval card's
// server path end to end: an MCP Apps client stages a mutation with the
// model-visible mutate tool, then the card loads, approves, and rejects
// operations through the app-only tools, against real Postgres and a fake
// Airtable.
func TestInlineApprovalFlowOverMCPApps(t *testing.T) {
	port := mutateFreePort(t)
	postgres := embeddedpostgres.NewDatabase(
		embeddedpostgres.DefaultConfig().
			Port(uint32(port)).
			Database("better_airtable_apps_test").
			Username("postgres").
			Password("postgres").
			BinariesPath(filepath.Join(t.TempDir(), "postgres-binaries")).
			DataPath(filepath.Join(t.TempDir(), "postgres-data")).
			RuntimePath(filepath.Join(t.TempDir(), "postgres-runtime")),
	)
	if err := postgres.Start(); err != nil {
		t.Fatalf("embedded postgres start failed: %v", err)
	}
	defer postgres.Stop()

	store, err := db.Open(context.Background(), fmt.Sprintf("postgres://postgres:postgres@127.0.0.1:%d/better_airtable_apps_test?sslmode=disable", port))
	if err != nil {
		t.Fatalf("db.Open() returned error: %v", err)
	}
	defer store.Close()
	if err := store.Migrate(context.Background()); err != nil {
		t.Fatalf("store.Migrate() returned error: %v", err)
	}

	var patchCalls atomic.Int32
	var recordsMu sync.Mutex
	records := map[string]map[string]any{
		"recProject1": {"Name": "Website Redesign", "Status": "Planning"},
	}
	fakeAirtable := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/v0/meta/bases":
			writeMCPJSON(t, w, map[string]any{
				"bases": []map[string]any{{"id": "appProjects", "name": "Project Tracker", "permissionLevel": "create"}},
			})
		case r.URL.Path == "/v0/meta/bases/appProjects/tables":
			writeMCPJSON(t, w, map[string]any{
				"tables": []map[string]any{{
					"id":   "tblProjects",
					"name": "Projects",
					"fields": []map[string]any{
						{"id": "fldName", "name": "Name", "type": "singleLineText"},
						{"id": "fldStatus", "name": "Status", "type": "singleSelect"},
					},
				}},
			})
		case isAirtableRecordList(r, "/v0/appProjects/tblProjects"):
			recordsMu.Lock()
			defer recordsMu.Unlock()
			payload := make([]map[string]any, 0, len(records))
			for id, fields := range records {
				payload = append(payload, map[string]any{"id": id, "createdTime": "2026-04-01T12:00:00Z", "fields": fields})
			}
			writeMCPJSON(t, w, map[string]any{"records": payload})
		case r.URL.Path == "/v0/appProjects/tblProjects" && r.Method == http.MethodPatch:
			patchCalls.Add(1)
			var request struct {
				Records []struct {
					ID     string         `json:"id"`
					Fields map[string]any `json:"fields"`
				} `json:"records"`
			}
			if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
				t.Errorf("decode patch payload: %v", err)
				return
			}
			recordsMu.Lock()
			defer recordsMu.Unlock()
			out := make([]map[string]any, 0, len(request.Records))
			for _, record := range request.Records {
				current := records[record.ID]
				for key, value := range record.Fields {
					current[key] = value
				}
				out = append(out, map[string]any{"id": record.ID, "createdTime": "2026-04-01T12:00:00Z", "fields": current})
			}
			writeMCPJSON(t, w, map[string]any{"records": out})
		default:
			t.Errorf("unexpected Airtable %s %s", r.Method, r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	defer fakeAirtable.Close()

	secret, err := cryptoutil.New([]byte(strings.Repeat("k", 32)))
	if err != nil {
		t.Fatalf("cryptoutil.New() returned error: %v", err)
	}
	encryptedToken, err := secret.Encrypt([]byte("airtable-access-token"))
	if err != nil {
		t.Fatalf("secret.Encrypt() returned error: %v", err)
	}
	tokens := map[string]string{"apps-token-user-1": "user_1", "apps-token-user-2": "user_2"}
	for bearer, userID := range tokens {
		if err := store.UpsertUser(context.Background(), db.User{ID: userID}); err != nil {
			t.Fatalf("store.UpsertUser() returned error: %v", err)
		}
		if err := store.PutAirtableToken(context.Background(), db.AirtableTokenRecord{
			UserID:                 userID,
			AccessTokenCiphertext:  encryptedToken,
			RefreshTokenCiphertext: encryptedToken,
			ExpiresAt:              time.Now().Add(time.Hour),
			Scopes:                 "data.records:read data.records:write schema.bases:read",
		}); err != nil {
			t.Fatalf("store.PutAirtableToken() returned error: %v", err)
		}
		if err := store.PutMCPToken(context.Background(), db.MCPTokenRecord{
			TokenHash:  oauth.HashToken(bearer),
			UserID:     userID,
			ClientID:   ptr("client_t3"),
			ClientName: ptr("T3 Code"),
			CreatedAt:  time.Now().UTC(),
			ExpiresAt:  time.Now().Add(time.Hour).UTC(),
		}); err != nil {
			t.Fatalf("store.PutMCPToken() returned error: %v", err)
		}
	}

	cfg := config.Config{
		BaseURL:           mustParseTestURL(t, "http://example.test"),
		SyncInterval:      time.Minute,
		SyncTTL:           10 * time.Minute,
		ApprovalTTL:       60 * time.Minute,
		QueryDefaultLimit: 100,
		QueryMaxLimit:     1000,
	}
	syncService := syncer.NewService(syncer.NewHTTPClient(fakeAirtable.URL, fakeAirtable.Client()), t.TempDir())
	runtime := &tools.Runtime{Store: store, Cipher: secret, Syncer: syncService, Config: cfg}
	syncManager := syncer.NewManager(syncService, store, runtime, cfg.SyncInterval, cfg.SyncTTL)
	runtime.SyncManager = syncManager
	approvalService := approval.NewService(store, secret, syncService, syncManager, runtime, syncer.NewHTTPClient(fakeAirtable.URL, fakeAirtable.Client()), cfg.BaseURLString(), cfg.ApprovalTTL)
	runtime.Approval = approvalService

	mux := http.NewServeMux()
	mux.Handle("/mcp", oauth.NewMiddleware(store, "").RequireBearer(
		mcp.NewHandler("better-airtable-mcp", "0.1.0", tools.NewCatalog(cfg, runtime), mcp.WithResources(tools.NewResources()...)),
	))
	approvalHandler := approval.NewHandler(approvalService)
	mux.HandleFunc("/api/operations/", approvalHandler.ServeOperationAPI)

	ensureBaseSyncedForMutationTest(t, runtime, "user_1", "Project Tracker")

	appsSession := newAppsClient(t, mux, "apps-token-user-1", true)
	plainSession := newAppsClient(t, mux, "apps-token-user-1", false)
	otherUserSession := newAppsClient(t, mux, "apps-token-user-2", true)

	// The card's resource is served with the MCP Apps profile.
	read := appsSession.rpc("resources/read", map[string]any{"uri": tools.ApprovalAppURI})
	content := read["result"].(map[string]any)["contents"].([]any)[0].(map[string]any)
	if content["mimeType"] != mcp.AppsMIMEType || !strings.Contains(content["text"].(string), "<div id=\"root\">") {
		t.Fatalf("unexpected approval card resource %#v", content["mimeType"])
	}

	stage := func(status string) string {
		t.Helper()
		response := appsSession.callTool("mutate", map[string]any{
			"base": "Project Tracker",
			"operations": []map[string]any{{
				"type":    "update_records",
				"table":   "projects",
				"records": []map[string]any{{"id": "recProject1", "fields": map[string]any{"status": status}}},
			}},
		})
		result := response["result"].(map[string]any)
		structured := result["structuredContent"].(map[string]any)
		if result["isError"] == true || structured["status"] != "pending_approval" {
			t.Fatalf("expected mutate to stage a pending operation, got %#v", result)
		}
		return structured["operation_id"].(string)
	}

	// Staging never executes: mutate returns pending and Airtable is untouched.
	approveID := stage("Done")
	if patchCalls.Load() != 0 {
		t.Fatalf("mutate wrote to Airtable before approval (%d PATCH calls)", patchCalls.Load())
	}

	// A client without MCP Apps cannot reach the approve path at all.
	plainResult := plainSession.callTool("approve_operation", map[string]any{"operation_id": approveID})["result"].(map[string]any)
	if plainResult["isError"] != true || !strings.Contains(firstToolText(t, map[string]any{"result": plainResult}), "unknown tool") {
		t.Fatalf("expected approve_operation to be unknown for a non-Apps client, got %#v", plainResult)
	}

	// Another user's card cannot see or resolve the operation.
	for _, name := range []string{"get_operation", "approve_operation", "reject_operation"} {
		result := otherUserSession.callTool(name, map[string]any{"operation_id": approveID})["result"].(map[string]any)
		if result["isError"] != true || !strings.Contains(firstToolText(t, map[string]any{"result": result}), "operation was not found") {
			t.Fatalf("%s: expected not found for another user, got %#v", name, result)
		}
	}
	if patchCalls.Load() != 0 {
		t.Fatal("a refused call wrote to Airtable")
	}

	// The card loads the full preview.
	loaded := operationFromResult(t, appsSession.callTool("get_operation", map[string]any{"operation_id": approveID}))
	if loaded.Status != "pending_approval" || !loaded.CanApprove || loaded.ApprovalURL != "http://example.test/approve/"+approveID {
		t.Fatalf("unexpected loaded operation %#v", loaded)
	}
	if got := loaded.Operations[0].Records[0].CurrentFields["Status"]; got != "Planning" {
		t.Fatalf("expected current Status Planning in the preview, got %#v", got)
	}

	// Approve inline: executes once against Airtable.
	// Approve answers once the approval is claimed; the card re-reads the
	// operation through get_operation until the background write settles.
	approved := operationFromResult(t, appsSession.callTool("approve_operation", map[string]any{"operation_id": approveID}))
	for deadline := time.Now().Add(10 * time.Second); approved.Status == "executing" && time.Now().Before(deadline); {
		time.Sleep(20 * time.Millisecond)
		approved = operationFromResult(t, appsSession.callTool("get_operation", map[string]any{"operation_id": approveID}))
	}
	if approved.Status != "completed" || approved.Result == nil || len(approved.Result.UpdatedRecordIDs) != 1 {
		t.Fatalf("expected the approved operation to complete, got %#v", approved)
	}
	if patchCalls.Load() != 1 {
		t.Fatalf("expected exactly one Airtable PATCH, got %d", patchCalls.Load())
	}

	// Double approve and a late reject are refused without re-executing.
	for _, name := range []string{"approve_operation", "reject_operation"} {
		response := appsSession.callTool(name, map[string]any{"operation_id": approveID})
		result := response["result"].(map[string]any)
		if result["isError"] != true || !strings.Contains(firstToolText(t, response), "can no longer be") {
			t.Fatalf("%s after completion: expected a refusal, got %#v", name, result)
		}
		if view := operationFromResult(t, response); view.Status != "completed" {
			t.Fatalf("%s after completion: expected the completed view, got %#v", name, view)
		}
	}
	if patchCalls.Load() != 1 {
		t.Fatalf("double approve executed again: %d PATCH calls", patchCalls.Load())
	}

	// The model-visible check_operation observes the inline decision.
	check := appsSession.callTool("check_operation", map[string]any{"operation_id": approveID})
	if status := check["result"].(map[string]any)["structuredContent"].(map[string]any)["status"]; status != "completed" {
		t.Fatalf("expected check_operation to report completed, got %#v", status)
	}

	// Reject inline: nothing is written.
	rejectID := stage("Blocked")
	rejected := operationFromResult(t, appsSession.callTool("reject_operation", map[string]any{"operation_id": rejectID}))
	if rejected.Status != "rejected" || rejected.CanApprove {
		t.Fatalf("expected a rejected operation, got %#v", rejected)
	}
	response := appsSession.callTool("approve_operation", map[string]any{"operation_id": rejectID})
	if response["result"].(map[string]any)["isError"] != true {
		t.Fatalf("expected approve after reject to be refused, got %#v", response)
	}
	if patchCalls.Load() != 1 {
		t.Fatalf("a rejected operation wrote to Airtable: %d PATCH calls", patchCalls.Load())
	}

	// The standalone approval API still serves the same operation.
	recorder := httptest.NewRecorder()
	mux.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/api/operations/"+rejectID, nil))
	if recorder.Code != http.StatusOK || !strings.Contains(recorder.Body.String(), `"status":"rejected"`) {
		t.Fatalf("expected the browser API to show the rejection, got %d %s", recorder.Code, recorder.Body.String())
	}
}

type appsClient struct {
	t         *testing.T
	handler   http.Handler
	bearer    string
	sessionID string
}

func newAppsClient(t *testing.T, handler http.Handler, bearer string, appsUI bool) *appsClient {
	t.Helper()
	params := map[string]any{"protocolVersion": "2025-11-25", "capabilities": map[string]any{}}
	if appsUI {
		params["capabilities"] = map[string]any{
			"extensions": map[string]any{
				mcp.AppsExtensionID: map[string]any{"mimeTypes": []string{mcp.AppsMIMEType}},
			},
		}
	}
	client := &appsClient{t: t, handler: handler, bearer: bearer}
	recorder, _ := client.post(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": params})
	client.sessionID = recorder.Header().Get(mcp.SessionHeader)
	if client.sessionID == "" {
		t.Fatal("expected initialize to return an MCP session id")
	}
	return client
}

func (c *appsClient) post(body map[string]any) (*httptest.ResponseRecorder, map[string]any) {
	c.t.Helper()
	payload, err := json.Marshal(body)
	if err != nil {
		c.t.Fatalf("json.Marshal() returned error: %v", err)
	}
	request := httptest.NewRequest(http.MethodPost, "/mcp", bytes.NewReader(payload))
	request.Header.Set("Authorization", "Bearer "+c.bearer)
	if c.sessionID != "" {
		request.Header.Set(mcp.SessionHeader, c.sessionID)
	}
	recorder := httptest.NewRecorder()
	c.handler.ServeHTTP(recorder, request)
	if recorder.Code != http.StatusOK {
		c.t.Fatalf("expected HTTP 200, got %d: %s", recorder.Code, recorder.Body.String())
	}
	var response map[string]any
	if err := json.Unmarshal(recorder.Body.Bytes(), &response); err != nil {
		c.t.Fatalf("json.Unmarshal() returned error: %v", err)
	}
	return recorder, response
}

func (c *appsClient) rpc(method string, params map[string]any) map[string]any {
	c.t.Helper()
	_, response := c.post(map[string]any{"jsonrpc": "2.0", "id": 2, "method": method, "params": params})
	return response
}

func (c *appsClient) callTool(name string, arguments map[string]any) map[string]any {
	c.t.Helper()
	return c.rpc("tools/call", map[string]any{"name": name, "arguments": arguments})
}

func operationFromResult(t *testing.T, response map[string]any) approval.OperationView {
	t.Helper()
	result, ok := response["result"].(map[string]any)
	if !ok {
		t.Fatalf("expected a tool result, got %#v", response)
	}
	structured, ok := result["structuredContent"].(map[string]any)
	if !ok || structured["operation"] == nil {
		t.Fatalf("expected an operation in the tool result, got %#v", result)
	}
	encoded, err := json.Marshal(structured["operation"])
	if err != nil {
		t.Fatal(err)
	}
	var view approval.OperationView
	if err := json.Unmarshal(encoded, &view); err != nil {
		t.Fatal(err)
	}
	return view
}
