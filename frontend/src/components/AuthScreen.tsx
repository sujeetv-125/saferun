import type { FormEvent } from "react";

interface AuthScreenProps {
  username: string;
  password: string;
  authBusy: boolean;
  authError: string | null;
  demoDisabledMessage: string | null;
  onUsernameChange: (value: string) => void;
  onPasswordChange: (value: string) => void;
  onTryDemo: () => void;
  onLogin: (event: FormEvent<HTMLFormElement>) => void;
}

export function AuthScreen({
  username,
  password,
  authBusy,
  authError,
  demoDisabledMessage,
  onUsernameChange,
  onPasswordChange,
  onTryDemo,
  onLogin,
}: AuthScreenProps) {
  return (
    <main className="mx-auto flex min-h-screen max-w-md flex-col justify-center px-5 py-12">
      <div className="border border-border bg-surface p-6 rounded">
        <h1 className="text-xl font-semibold tracking-tight text-ink">SafeRun</h1>
        <p className="mt-2 text-sm text-ink-muted">
          SafeRun is a support console where an AI agent handles refund, replacement, and email
          requests with a separate mock payment service. Every action is saved first, large refunds
          pause for human approval, and duplicate charges are prevented even if a worker crashes.
        </p>

        <div className="mt-5">
          {demoDisabledMessage ? (
            <div
              role="status"
              className="rounded border border-warn-border bg-warn-soft px-3 py-2.5 text-sm text-warn"
            >
              {demoDisabledMessage}
            </div>
          ) : (
            <button
              type="button"
              onClick={onTryDemo}
              disabled={authBusy}
              className="w-full rounded bg-accent px-4 py-2.5 text-sm font-medium text-white hover:bg-accent-hover disabled:cursor-not-allowed disabled:opacity-60"
            >
              {authBusy ? "Starting demo…" : "Try the demo"}
            </button>
          )}
        </div>

        <hr className="my-6 border-border" />

        <section aria-labelledby="operator-login-heading">
          <h2 id="operator-login-heading" className="text-sm font-semibold text-ink">
            Operator login
          </h2>
          <form className="mt-3 space-y-3" onSubmit={onLogin}>
            <div>
              <label htmlFor="username" className="block text-xs font-medium text-ink-muted">
                Username
              </label>
              <input
                id="username"
                name="username"
                type="text"
                autoComplete="username"
                value={username}
                onChange={(event) => onUsernameChange(event.target.value)}
                required
                className="mt-1 w-full rounded border border-border-strong bg-surface px-3 py-2 text-sm text-ink focus:border-accent"
              />
            </div>
            <div>
              <label htmlFor="password" className="block text-xs font-medium text-ink-muted">
                Password
              </label>
              <input
                id="password"
                name="password"
                type="password"
                autoComplete="current-password"
                value={password}
                onChange={(event) => onPasswordChange(event.target.value)}
                required
                className="mt-1 w-full rounded border border-border-strong bg-surface px-3 py-2 text-sm text-ink focus:border-accent"
              />
            </div>
            <button
              type="submit"
              disabled={authBusy}
              className="w-full rounded border border-border-strong bg-surface px-4 py-2 text-sm font-medium text-ink hover:bg-surface-muted disabled:cursor-not-allowed disabled:opacity-60"
            >
              {authBusy ? "Signing in…" : "Sign in"}
            </button>
          </form>
        </section>

        {authError ? (
          <div
            role="alert"
            className="mt-4 rounded border border-err-border bg-err-soft px-3 py-2.5 text-sm text-err"
          >
            {authError}
          </div>
        ) : null}
      </div>
      <p className="mt-3 text-xs text-ink-subtle">Synthetic demo data only.</p>
    </main>
  );
}
