import { useState, type FormEvent } from "react";
import { Navigate, useNavigate } from "react-router-dom";
import { ChartNoAxesCombined, LockKeyhole } from "lucide-react";
import { useAuth } from "../lib/auth";

export function LoginPage() {
  const { session, loading, login, error: sessionError, refresh } = useAuth();
  const navigate = useNavigate();
  const [username, setUsername] = useState("");
  const [password, setPassword] = useState("");
  const [error, setError] = useState<string | null>(null);
  const [submitting, setSubmitting] = useState(false);

  if (session) {
    return <Navigate to="/" replace />;
  }

  async function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    setError(null);
    setSubmitting(true);
    try {
      await login(username.trim(), password);
      setPassword("");
      navigate("/", { replace: true });
    } catch (reason) {
      setPassword("");
      setError(reason instanceof Error ? reason.message : "Sign-in failed.");
    } finally {
      setSubmitting(false);
    }
  }

  return (
    <main className="login-page">
      <section className="login-card">
        <div className="login-brand">
          <div className="brand-symbol"><ChartNoAxesCombined size={22} aria-hidden="true" /></div>
          <div><strong>Asset governance</strong><span>OPERATIONS CONSOLE</span></div>
        </div>
        <p className="eyebrow">Secure access</p>
        <h1>Sign in to operations</h1>
        <p className="muted">Use your existing Airflow account. Access is verified by the registry API.</p>
        {sessionError ? (
          <div className="notice notice-danger" role="alert">
            <span>{sessionError}</span>
            <button className="table-link" onClick={() => void refresh()}>Retry</button>
          </div>
        ) : null}
        {error ? <div className="notice notice-danger" role="alert">{error}</div> : null}
        <form className="login-form" onSubmit={(event) => void submit(event)}>
          <label htmlFor="username">Username</label>
          <input
            id="username"
            autoComplete="username"
            value={username}
            onChange={(event) => setUsername(event.target.value)}
            required
            maxLength={255}
            autoCapitalize="none"
            spellCheck={false}
          />
          <label htmlFor="password">Password</label>
          <input
            id="password"
            type="password"
            autoComplete="current-password"
            value={password}
            onChange={(event) => setPassword(event.target.value)}
            required
            maxLength={4096}
          />
          <button className="button button-primary login-submit" disabled={submitting || loading}>
            <LockKeyhole size={16} aria-hidden="true" />
            {submitting ? "Verifying…" : "Sign in"}
          </button>
        </form>
        <p className="login-security">Credentials are sent to the same-origin session service and are not persisted in browser storage.</p>
      </section>
    </main>
  );
}
