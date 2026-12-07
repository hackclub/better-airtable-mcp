package approval

import (
	"regexp"
	"strings"
	"testing"
)

// The MCP Apps card runs in a sandboxed iframe whose default CSP allows no
// network access, so the committed bundle must inline every script and
// stylesheet and stay under the 5 MiB resource limit.
func TestMCPAppHTMLIsSelfContained(t *testing.T) {
	html := MCPAppHTML()
	if len(html) == 0 {
		t.Fatal("MCP App HTML is empty; run npm --prefix frontend run build")
	}
	if len(html) > 5<<20 {
		t.Fatalf("MCP App HTML is %d bytes, over the 5 MiB limit", len(html))
	}
	if !strings.Contains(html, `<div id="root"></div>`) {
		t.Fatal("MCP App HTML is missing the React root")
	}
	if !strings.Contains(html, "<script type=\"module\">") {
		t.Fatal("expected an inline module script")
	}
	if regexp.MustCompile(`<script[^>]+src=`).MatchString(html) {
		t.Fatal("MCP App HTML must not load external scripts")
	}
	if regexp.MustCompile(`<link[^>]+rel="stylesheet"`).MatchString(html) {
		t.Fatal("MCP App HTML must not load external stylesheets")
	}
	for _, method := range []string{"ui/initialize", "ui/notifications/size-changed", "ui/open-link", "approve_operation", "reject_operation", "get_operation"} {
		if !strings.Contains(html, method) {
			t.Fatalf("MCP App bundle does not reference %q; is it stale?", method)
		}
	}
}
