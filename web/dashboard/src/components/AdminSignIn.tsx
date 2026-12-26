import { useState, type FormEvent } from "react";
import logoUrl from "@repo-assets/logo.png";
import { DashboardAPIError } from "@/lib/api";

export function AdminSignIn({ onSignIn }: { onSignIn: (token: string) => Promise<void> }) {
  const [error, setError] = useState("");
  const [pending, setPending] = useState(false);

  async function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (pending) return;
    const input = event.currentTarget.querySelector("input")!;
    const token = input.value.trim();
    input.value = "";
    if (!token) {
      setError("Enter your admin access token.");
      input.focus();
      return;
    }

    setError("");
    setPending(true);
    try {
      await onSignIn(token);
    } catch (err) {
      if (err instanceof DashboardAPIError && err.status === 401) {
        setError("The token was not accepted. Check it and try again.");
      } else if (err instanceof DashboardAPIError && err.status === 403) {
        setError("Access denied. Use an admin token on the server’s trusted dashboard address.");
      } else {
        setError("Could not reach the dashboard. Check your connection and try again.");
      }
      input.focus();
    } finally {
      setPending(false);
    }
  }

  return (
    <main className="auth-screen">
      <section className="panel auth-panel">
        <div className="brand-lockup">
          <img alt="" className="brand-logo" src={logoUrl} />
          <p className="brand-title">MCPJungle</p>
        </div>
        <h1>Admin sign-in</h1>
        <form className="modal-form" method="post" onSubmit={submit}>
          <label className="form-field">
            <span>Admin access token</span>
            <input
              aria-describedby={error ? "token-help token-error" : "token-help"}
              aria-invalid={Boolean(error)}
              autoComplete="off"
              autoFocus
              className="table-filter form-input"
              onChange={() => setError("")}
              readOnly={pending}
              required
              type="password"
            />
          </label>
          <p className="eyeline" id="token-help">
            Use the token saved by <code>mcpjungle init-server</code>. It stays in this tab until you sign out or reload.
          </p>
          {error ? <p className="form-error" id="token-error" role="alert">{error}</p> : null}
          <button className="primary-action" type="submit" aria-disabled={pending}>
            {pending ? "Signing in…" : "Sign in"}
          </button>
        </form>
      </section>
    </main>
  );
}
