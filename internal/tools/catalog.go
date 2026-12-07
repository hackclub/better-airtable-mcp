// Package tools implements the MCP tool surface: list_bases, list_schema,
// query, sync, mutate, manage_schema, and check_operation, plus the app-only
// get_operation, approve_operation, and reject_operation tools that the
// inline MCP Apps approval card calls.
package tools

import (
	"github.com/hackclub/better-airtable-mcp/internal/config"
	"github.com/hackclub/better-airtable-mcp/internal/mcp"
)

func NewCatalog(cfg config.Config, runtime *Runtime) []mcp.Tool {
	return []mcp.Tool{
		NewListBasesTool(runtime),
		NewListSchemaTool(runtime),
		NewQueryTool(cfg.QueryDefaultLimit, cfg.QueryMaxLimit, runtime),
		NewMutateTool(runtime),
		NewSchemaMutateTool(runtime),
		NewSyncTool(runtime),
		NewCheckOperationTool(runtime),
		NewGetOperationTool(runtime),
		NewApproveOperationTool(runtime),
		NewRejectOperationTool(runtime),
	}
}
