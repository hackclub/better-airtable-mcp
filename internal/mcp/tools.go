package mcp

import (
	"context"
	"encoding/json"
	"slices"
)

type Tool interface {
	Definition() ToolDefinition
	Call(context.Context, json.RawMessage) (ToolCallResult, error)
}

type ToolDefinition struct {
	Name        string         `json:"name"`
	Description string         `json:"description"`
	InputSchema map[string]any `json:"inputSchema"`
	Meta        *ToolMeta      `json:"_meta,omitempty"`
}

// ToolMeta is the tool-level `_meta` object. Only the MCP Apps `ui` key is
// used today.
type ToolMeta struct {
	UI *ToolUIMeta `json:"ui,omitempty"`
}

// ToolUIMeta links a tool to an MCP Apps view (`_meta.ui`).
type ToolUIMeta struct {
	// ResourceURI is the ui:// resource the host renders for this tool's calls.
	ResourceURI string `json:"resourceUri,omitempty"`
	// Visibility says who may call the tool: "model", "app", or both. Empty
	// means both, as the MCP Apps spec defines.
	Visibility []string `json:"visibility,omitempty"`
}

const (
	ToolVisibilityModel = "model"
	ToolVisibilityApp   = "app"
)

// AppOnly reports whether the tool is reserved for MCP Apps views: its
// visibility is set and does not include the model. Such tools are listed
// and callable only on sessions whose client declared MCP Apps support.
func (d ToolDefinition) AppOnly() bool {
	if d.Meta == nil || d.Meta.UI == nil || len(d.Meta.UI.Visibility) == 0 {
		return false
	}
	return !slices.Contains(d.Meta.UI.Visibility, ToolVisibilityModel)
}

type ToolCallResult struct {
	Content           []ToolContent `json:"content,omitempty"`
	StructuredContent any           `json:"structuredContent,omitempty"`
	IsError           bool          `json:"isError,omitempty"`
}

type ToolContent struct {
	Type string `json:"type"`
	Text string `json:"text,omitempty"`
}

func TextResult(text string, structured any) ToolCallResult {
	return ToolCallResult{
		Content:           []ToolContent{{Type: "text", Text: text}},
		StructuredContent: structured,
	}
}

func ErrorResult(text string, structured any) ToolCallResult {
	result := TextResult(text, structured)
	result.IsError = true
	return result
}
