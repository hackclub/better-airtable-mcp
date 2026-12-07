package mcp

import (
	"encoding/json"
	"strings"
)

// MCP Apps (io.modelcontextprotocol/ui) identifiers, protocol 2026-01-26.
const (
	AppsExtensionID     = "io.modelcontextprotocol/ui"
	AppsProtocolVersion = "2026-01-26"
	AppsMIMEType        = "text/html;profile=mcp-app"
	// AppsMaxResourceBytes is the largest UI resource this server will serve.
	AppsMaxResourceBytes = 5 << 20
)

// Resource is a static, read-only MCP resource.
type Resource struct {
	URI         string
	Name        string
	Title       string
	Description string
	MIMEType    string
	Meta        *ResourceMeta
	Text        string
}

// ResourceMeta is the resource-level `_meta` object.
type ResourceMeta struct {
	UI *ResourceUIMeta `json:"ui,omitempty"`
}

// ResourceUIMeta is the MCP Apps `_meta.ui` object for a UI resource.
type ResourceUIMeta struct {
	CSP           *ResourceCSP `json:"csp,omitempty"`
	Domain        string       `json:"domain,omitempty"`
	PrefersBorder *bool        `json:"prefersBorder,omitempty"`
}

// ResourceCSP lists the origins a UI resource may reach. Empty lists mean
// the host's restrictive default (no network access).
type ResourceCSP struct {
	ConnectDomains  []string `json:"connectDomains,omitempty"`
	ResourceDomains []string `json:"resourceDomains,omitempty"`
}

type resourceListEntry struct {
	URI         string        `json:"uri"`
	Name        string        `json:"name"`
	Title       string        `json:"title,omitempty"`
	Description string        `json:"description,omitempty"`
	MIMEType    string        `json:"mimeType,omitempty"`
	Meta        *ResourceMeta `json:"_meta,omitempty"`
}

type resourceContents struct {
	URI      string        `json:"uri"`
	MIMEType string        `json:"mimeType,omitempty"`
	Text     string        `json:"text"`
	Meta     *ResourceMeta `json:"_meta,omitempty"`
}

type resourceReadParams struct {
	URI string `json:"uri"`
}

// resourceNotFoundCode is the JSON-RPC error code the MCP spec assigns to
// an unknown resource URI.
const resourceNotFoundCode = -32002

func (r Resource) listEntry() resourceListEntry {
	return resourceListEntry{
		URI:         r.URI,
		Name:        r.Name,
		Title:       r.Title,
		Description: r.Description,
		MIMEType:    r.MIMEType,
		Meta:        r.Meta,
	}
}

// clientSupportsApps reports whether initialize params declare the MCP Apps
// extension with the HTML profile. Both the 2026 `extensions` capability
// and the older `experimental` placement are accepted.
func clientSupportsApps(raw json.RawMessage) bool {
	var params struct {
		Capabilities struct {
			Extensions   map[string]json.RawMessage `json:"extensions"`
			Experimental map[string]json.RawMessage `json:"experimental"`
		} `json:"capabilities"`
	}
	if err := decodeParams(raw, &params); err != nil {
		return false
	}
	for _, group := range []map[string]json.RawMessage{params.Capabilities.Extensions, params.Capabilities.Experimental} {
		value, ok := group[AppsExtensionID]
		if !ok {
			continue
		}
		var settings struct {
			MIMETypes []string `json:"mimeTypes"`
		}
		if err := json.Unmarshal(value, &settings); err != nil {
			continue
		}
		// A client that names no MIME types is taken to support the only
		// profile the spec defines.
		if len(settings.MIMETypes) == 0 {
			return true
		}
		for _, mimeType := range settings.MIMETypes {
			if strings.EqualFold(strings.ReplaceAll(mimeType, " ", ""), AppsMIMEType) {
				return true
			}
		}
	}
	return false
}
