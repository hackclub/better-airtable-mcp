package tools

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/hackclub/better-airtable-mcp/internal/approval"
	"github.com/hackclub/better-airtable-mcp/internal/logx"
	"github.com/hackclub/better-airtable-mcp/internal/mcp"
	"github.com/jackc/pgx/v5"
)

// ApprovalAppURI is the MCP Apps view that renders a staged operation as an
// inline approval card.
const ApprovalAppURI = "ui://better-airtable/approval"

// approvalAppToolMeta links a model-visible tool to the approval card.
func approvalAppToolMeta() *mcp.ToolMeta {
	return &mcp.ToolMeta{UI: &mcp.ToolUIMeta{ResourceURI: ApprovalAppURI}}
}

// appOnlyToolMeta marks a tool as callable only by the approval card. Hosts
// keep such tools out of the model's tool list, and the MCP handler hides
// them entirely from clients that did not declare MCP Apps support.
func appOnlyToolMeta() *mcp.ToolMeta {
	return &mcp.ToolMeta{UI: &mcp.ToolUIMeta{
		ResourceURI: ApprovalAppURI,
		Visibility:  []string{mcp.ToolVisibilityApp},
	}}
}

// NewResources returns the MCP resources the server exposes: the inline
// approval card.
func NewResources() []mcp.Resource {
	prefersBorder := true
	return []mcp.Resource{{
		URI:         ApprovalAppURI,
		Name:        "approval",
		Title:       "Airtable approval card",
		Description: "Inline card to review, approve, or reject a staged Airtable record or schema change.",
		MIMEType:    mcp.AppsMIMEType,
		// The card reaches the server only through app-only MCP tools that
		// the host proxies, so it needs no network access: the CSP stays at
		// the host's no-network default.
		Meta: &mcp.ResourceMeta{UI: &mcp.ResourceUIMeta{PrefersBorder: &prefersBorder}},
		Text: approval.MCPAppHTML(),
	}}
}

type approvalAppAction string

const (
	approvalAppGet     approvalAppAction = "get"
	approvalAppApprove approvalAppAction = "approve"
	approvalAppReject  approvalAppAction = "reject"
)

// ApprovalAppTool is one of the app-only tools the approval card calls:
// get_operation, approve_operation, or reject_operation.
type ApprovalAppTool struct {
	runtime *Runtime
	action  approvalAppAction
}

func NewGetOperationTool(runtime *Runtime) mcp.Tool {
	return ApprovalAppTool{runtime: runtime, action: approvalAppGet}
}

func NewApproveOperationTool(runtime *Runtime) mcp.Tool {
	return ApprovalAppTool{runtime: runtime, action: approvalAppApprove}
}

func NewRejectOperationTool(runtime *Runtime) mcp.Tool {
	return ApprovalAppTool{runtime: runtime, action: approvalAppReject}
}

func (t ApprovalAppTool) name() string {
	return string(t.action) + "_operation"
}

func (t ApprovalAppTool) Definition() mcp.ToolDefinition {
	var description string
	switch t.action {
	case approvalAppApprove:
		description = "Approve a staged operation after the user pressed Approve in the inline approval card. App-only: never offered to the model."
	case approvalAppReject:
		description = "Reject a staged operation after the user pressed Reject in the inline approval card. App-only: never offered to the model."
	default:
		description = "Load a staged operation's full preview for the inline approval card. App-only: never offered to the model."
	}
	return mcp.ToolDefinition{
		Name:        t.name(),
		Description: description,
		InputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"operation_id": map[string]any{
					"type":        "string",
					"description": "Operation identifier (op_...) returned by mutate or manage_schema.",
				},
			},
			"required":             []string{"operation_id"},
			"additionalProperties": false,
		},
		Meta: appOnlyToolMeta(),
	}
}

func (t ApprovalAppTool) Call(ctx context.Context, raw json.RawMessage) (mcp.ToolCallResult, error) {
	name := t.name()
	var input CheckOperationInput
	if err := decodeArgs(raw, &input); err != nil {
		return mcp.ToolCallResult{}, err
	}
	operationID := strings.TrimSpace(input.OperationID)
	if !strings.HasPrefix(operationID, "op_") {
		return mcp.ToolCallResult{}, fmt.Errorf("operation_id must start with op_")
	}

	userID, ok := authenticatedUserID(ctx)
	if !ok {
		err := fmt.Errorf("missing authenticated user")
		logToolFailed(ctx, name, err)
		return mcp.ToolCallResult{}, err
	}
	if t.runtime == nil || t.runtime.Approval == nil {
		return mcp.ToolCallResult{}, fmt.Errorf("approval service is not configured")
	}
	idHash := logx.ApprovalOperationIDHash(operationID)

	// Same ownership rule as check_operation: another user's operation
	// reads as not found, so IDs cannot be probed across accounts.
	ownerID, err := t.runtime.Approval.OperationOwner(ctx, operationID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return operationNotFound(operationID), nil
		}
		logToolFailed(ctx, name, err, "user_id", userID, "approval_operation_id_hash", idHash)
		return mcp.ToolCallResult{}, err
	}
	if ownerID != userID {
		return operationNotFound(operationID), nil
	}

	view, err := t.runtime.Approval.GetOperation(ctx, operationID)
	if err != nil {
		logToolFailed(ctx, name, err, "user_id", userID, "approval_operation_id_hash", idHash)
		return mcp.ToolCallResult{}, err
	}

	if t.action != approvalAppGet {
		allowed := view.CanApprove
		if t.action == approvalAppReject {
			allowed = view.CanReject
		}
		if !allowed {
			logToolCompleted(ctx, name,
				"user_id", userID,
				"approval_operation_id_hash", idHash,
				"outcome", "not_pending",
				"status", view.Status,
			)
			verb := "approved"
			if t.action == approvalAppReject {
				verb = "rejected"
			}
			return mcp.ErrorResult(
				fmt.Sprintf("This request can no longer be %s: it is %s.", verb, approvalStatusPhrase(view.Status)),
				approvalAppPayload(view),
			), nil
		}
		if t.action == approvalAppApprove {
			view, err = t.runtime.Approval.Approve(ctx, operationID)
		} else {
			view, err = t.runtime.Approval.Reject(ctx, operationID)
		}
		if err != nil {
			logToolFailed(ctx, name, err, "user_id", userID, "approval_operation_id_hash", idHash)
			return mcp.ToolCallResult{}, err
		}
	}

	logToolCompleted(ctx, name,
		"user_id", userID,
		"approval_operation_id_hash", idHash,
		"status", view.Status,
	)
	return mcp.TextResult(
		fmt.Sprintf("Operation %s is %s: %s", view.OperationID, approvalStatusPhrase(view.Status), view.Summary),
		approvalAppPayload(view),
	), nil
}

func approvalAppPayload(view approval.OperationView) map[string]any {
	return map[string]any{"operation": view}
}

func operationNotFound(operationID string) mcp.ToolCallResult {
	return mcp.ErrorResult("operation was not found", map[string]any{
		"operation_id": operationID,
	})
}

func approvalStatusPhrase(status string) string {
	switch status {
	case "pending_approval":
		return "waiting for approval"
	case "executing":
		return "being applied"
	case "partially_completed":
		return "partially completed"
	case "":
		return "in an unknown state"
	default:
		return status
	}
}
