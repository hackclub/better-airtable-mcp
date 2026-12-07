import { defineConfig, type Plugin } from "vite";
import react from "@vitejs/plugin-react";

// Builds the MCP Apps approval card (ui://better-airtable/approval) as one
// self-contained HTML file: hosts render it in a sandboxed iframe with no
// network access, so every script and stylesheet is inlined.

function escapeRegExp(value: string): string {
  return value.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
}

function inlineBundle(): Plugin {
  return {
    name: "inline-bundle",
    enforce: "post",
    generateBundle(_options, bundle) {
      const htmlFile = Object.values(bundle).find(
        (file) => file.type === "asset" && file.fileName.endsWith(".html"),
      );
      if (!htmlFile || htmlFile.type !== "asset") {
        this.error("mcp-app build produced no HTML file");
        return;
      }
      let html = String(htmlFile.source);
      for (const [key, file] of Object.entries(bundle)) {
        if (file === htmlFile) continue;
        const name = escapeRegExp(file.fileName);
        if (file.type === "chunk") {
          const pattern = new RegExp(`<script[^>]*src="[^"]*${name}"[^>]*></script>`);
          if (!pattern.test(html)) this.error(`could not inline ${file.fileName}`);
          const code = file.code.replace(/<\/script/gi, "<\\/script");
          html = html.replace(pattern, () => `<script type="module">${code}</script>`);
        } else if (file.fileName.endsWith(".css")) {
          const pattern = new RegExp(`<link[^>]*href="[^"]*${name}"[^>]*>`);
          if (!pattern.test(html)) this.error(`could not inline ${file.fileName}`);
          const css = String(file.source).replace(/<\/style/gi, "<\\/style");
          html = html.replace(pattern, () => `<style>${css}</style>`);
        } else {
          this.error(`unexpected non-inlined asset ${file.fileName}`);
        }
        delete bundle[key];
      }
      htmlFile.source = html;
    },
  };
}

export default defineConfig({
  plugins: [react(), inlineBundle()],
  base: "./",
  build: {
    emptyOutDir: true,
    outDir: "../internal/approval/mcpapp",
    assetsInlineLimit: Number.MAX_SAFE_INTEGER,
    cssCodeSplit: false,
    modulePreload: false,
    rollupOptions: {
      input: "mcp-app.html",
      output: { inlineDynamicImports: true },
    },
  },
});
