import React from "react";
import ReactDOM from "react-dom/client";
import "../styles.css";
import "./mcp-app.css";
import { McpAppBridge } from "./bridge";
import { McpApp } from "./McpApp";

const bridge = new McpAppBridge();

ReactDOM.createRoot(document.getElementById("root")!).render(
  <React.StrictMode>
    <McpApp bridge={bridge} />
  </React.StrictMode>,
);
