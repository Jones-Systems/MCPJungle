import React from "react";
import ReactDOM from "react-dom/client";
import App from "./App";
import { relayOAuthReturn } from "./lib/oauth-return";
import "./styles.css";

const root = ReactDOM.createRoot(document.getElementById("root")!);
if (location.pathname === "/dashboard/oauth/return") {
  const search = location.search;
  history.replaceState(null, "", location.pathname);
  const sent = relayOAuthReturn(search);
  root.render(
    <main className="auth-screen">
      <section className="panel auth-panel">
        <h1>MCPJungle authorization</h1>
        <p className="oauth-message">
          {sent
            ? "Return to the original dashboard tab to check the result. You can close this tab."
            : "The authorization response is incomplete. Start over in the dashboard."}
        </p>
      </section>
    </main>,
  );
} else {
  root.render(
    <React.StrictMode>
      <App />
    </React.StrictMode>,
  );
}
