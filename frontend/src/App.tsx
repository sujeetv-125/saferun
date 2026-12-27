import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import type { FormEvent } from "react";
import {
  ApiError,
  armRunCrash,
  createDemoTicket,
  formatApiError,
  getMe,
  getRunDetail,
  getRunPayments,
  listLedger,
  listTickets,
  loginOperator,
  logout,
  startDemoSession,
  startTicketRun,
  submitActionDecision,
} from "./api";
import {
  DEMO_SCENARIOS,
  TERMINAL_RUN_STATUSES,
  actionStatusLabel,
  actionTypeLabel,
  eventTypeLabel,
  formatCents,
  formatTimestamp,
  runStatusLabel,
} from "./labels";
import type {
  AuthSession,
  DemoScenario,
  LedgerAction,
  PaymentRecord,
  PendingApproval,
  RunDetail,
  Ticket,
} from "./types";
import { mergeRunEventsById, useRunStream } from "./useRunStream";

const STATUS_BADGE_CLASS: Readonly<Record<string, string>> = {
  queued: "bg-slate-800 text-slate-200 ring-slate-600/50",
  running: "bg-sky-950/80 text-sky-300 ring-sky-500/40",
  waiting_approval: "bg-amber-950/80 text-amber-300 ring-amber-500/40",
  completed: "bg-emerald-950/80 text-emerald-300 ring-emerald-500/40",
  rejected: "bg-rose-950/80 text-rose-300 ring-rose-500/40",
  failed: "bg-red-950/80 text-red-300 ring-red-500/40",
};

function statusBadgeClasses(status: string): string {
  return STATUS_BADGE_CLASS[status] ?? "bg-slate-800 text-slate-200 ring-slate-600/50";
}

type PaymentsState =
  | { kind: "idle" }
  | { kind: "ready"; records: PaymentRecord[] }
  | { kind: "unavailable"; message: string };

export default function App() {
  const [session, setSession] = useState<AuthSession | null>(null);
  const [authChecked, setAuthChecked] = useState(false);
  const [demoDisabledMessage, setDemoDisabledMessage] = useState<string | null>(null);
  const [authBusy, setAuthBusy] = useState(false);
  const [authError, setAuthError] = useState<string | null>(null);

  const [username, setUsername] = useState("operator");
  const [password, setPassword] = useState("");

  const [tickets, setTickets] = useState<Ticket[]>([]);
  const [ticketsLoading, setTicketsLoading] = useState(false);
  const [ledger, setLedger] = useState<LedgerAction[]>([]);
  const [ledgerLoading, setLedgerLoading] = useState(false);
  const [ledgerError, setLedgerError] = useState<string | null>(null);

  const [actionError, setActionError] = useState<string | null>(null);
  const [scenarioBusy, setScenarioBusy] = useState<DemoScenario | null>(null);
  const [startingTicketId, setStartingTicketId] = useState<string | null>(null);

  const [selectedTicketId, setSelectedTicketId] = useState<string | null>(null);
  const [selectedRunId, setSelectedRunId] = useState<string | null>(null);
  const [runDetail, setRunDetail] = useState<RunDetail | null>(null);
  const [runError, setRunError] = useState<string | null>(null);
  const [paymentsState, setPaymentsState] = useState<PaymentsState>({ kind: "idle" });

  const [decisionBusy, setDecisionBusy] = useState(false);
  const [decisionNotice, setDecisionNotice] = useState<string | null>(null);
  const [crashBusy, setCrashBusy] = useState(false);
  const [crashNotice, setCrashNotice] = useState<string | null>(null);

  const selectedRunRef = useRef<string | null>(null);
  useEffect(() => {
    selectedRunRef.current = selectedRunId;
  }, [selectedRunId]);

  const handleSessionExpired = useCallback(() => {
    setSession(null);
    setTickets([]);
    setLedger([]);
    setLedgerError(null);
    setSelectedTicketId(null);
    setSelectedRunId(null);
    setRunDetail(null);
    setRunError(null);
    setPaymentsState({ kind: "idle" });
    setDecisionNotice(null);
    setCrashNotice(null);
    setActionError(null);
    setAuthError("Your session has expired. Please sign in again.");
  }, []);

  const refreshTickets = useCallback(async () => {
    setTicketsLoading(true);
    try {
      const next = await listTickets();
      setTickets(next);
    } catch (err) {
      if (err instanceof ApiError && err.status === 401) {
        handleSessionExpired();
        return;
      }
      setActionError(formatApiError(err));
    } finally {
      setTicketsLoading(false);
    }
  }, [handleSessionExpired]);

  const refreshLedger = useCallback(async () => {
    setLedgerLoading(true);
    try {
      const rows = await listLedger();
      setLedger(rows);
      setLedgerError(null);
    } catch (err) {
      if (err instanceof ApiError && err.status === 401) {
        handleSessionExpired();
        return;
      }
      setLedgerError(formatApiError(err));
    } finally {
      setLedgerLoading(false);
    }
  }, [handleSessionExpired]);

  const refreshPayments = useCallback(
    async (runId: string) => {
      try {
        const records = await getRunPayments(runId);
        if (selectedRunRef.current !== runId) {
          return;
        }
        setPaymentsState({ kind: "ready", records });
      } catch (err) {
        if (selectedRunRef.current !== runId) {
          return;
        }
        if (err instanceof ApiError && err.status === 401) {
          handleSessionExpired();
          return;
        }
        setPaymentsState({
          kind: "unavailable",
          message: formatApiError(err),
        });
      }
    },
    [handleSessionExpired],
  );

  const refreshRun = useCallback(
    async (runId: string) => {
      try {
        const detail = await getRunDetail(runId);
        if (selectedRunRef.current !== runId) {
          return;
        }
        setRunDetail(detail);
        setRunError(null);
        setTickets((prev) =>
          prev.map((ticket) =>
            ticket.id === detail.ticket_id
              ? { ...ticket, latest_run_id: detail.id, latest_run_status: detail.status }
              : ticket,
          ),
        );
      } catch (err) {
        if (selectedRunRef.current !== runId) {
          return;
        }
        if (err instanceof ApiError && err.status === 401) {
          handleSessionExpired();
          return;
        }
        setRunError(formatApiError(err));
      }
      void refreshPayments(runId);
      void refreshLedger();
    },
    [handleSessionExpired, refreshPayments, refreshLedger],
  );

  const stream = useRunStream({
    runId: selectedRunId,
    onRefreshNeeded: (runId) => {
      void refreshRun(runId);
    },
    onUnauthorized: handleSessionExpired,
  });

  useEffect(() => {
    let active = true;
    void (async () => {
      try {
        const me = await getMe();
        if (!active) {
          return;
        }
        setSession(me);
        setAuthError(null);
      } catch {
        if (!active) {
          return;
        }
        setSession(null);
      } finally {
        if (active) {
          setAuthChecked(true);
        }
      }
    })();
    return () => {
      active = false;
    };
  }, []);

  useEffect(() => {
    if (!session) {
      return;
    }
    let active = true;
    void (async () => {
      try {
        const [ticketRows, ledgerRows] = await Promise.all([
          listTickets(),
          listLedger(),
        ]);
        if (!active) {
          return;
        }
        setTickets(ticketRows);
        setLedger(ledgerRows);
        setLedgerError(null);
      } catch (err) {
        if (!active) {
          return;
        }
        if (err instanceof ApiError && err.status === 401) {
          handleSessionExpired();
          return;
        }
        setActionError(formatApiError(err));
      }
    })();
    return () => {
      active = false;
    };
  }, [session, handleSessionExpired]);

  useEffect(() => {
    if (!selectedRunId || !session) {
      return;
    }
    let active = true;
    const runId = selectedRunId;
    void (async () => {
      try {
        const detail = await getRunDetail(runId);
        if (!active || selectedRunRef.current !== runId) {
          return;
        }
        setRunDetail(detail);
        setRunError(null);
        setTickets((prev) =>
          prev.map((ticket) =>
            ticket.id === detail.ticket_id
              ? { ...ticket, latest_run_id: detail.id, latest_run_status: detail.status }
              : ticket,
          ),
        );
      } catch (err) {
        if (!active || selectedRunRef.current !== runId) {
          return;
        }
        if (err instanceof ApiError && err.status === 401) {
          handleSessionExpired();
          return;
        }
        setRunError(formatApiError(err));
      }
    })();
    void (async () => {
      try {
        const records = await getRunPayments(runId);
        if (!active || selectedRunRef.current !== runId) {
          return;
        }
        setPaymentsState({ kind: "ready", records });
      } catch (err) {
        if (!active || selectedRunRef.current !== runId) {
          return;
        }
        if (err instanceof ApiError && err.status === 401) {
          handleSessionExpired();
          return;
        }
        setPaymentsState({
          kind: "unavailable",
          message: formatApiError(err),
        });
      }
    })();
    return () => {
      active = false;
    };
  }, [selectedRunId, session, handleSessionExpired]);

  const handleTryDemo = async () => {
    setAuthBusy(true);
    setAuthError(null);
    try {
      const me = await startDemoSession();
      setSession(me);
      setDemoDisabledMessage(null);
    } catch (err) {
      if (err instanceof ApiError && err.status === 404) {
        setDemoDisabledMessage(
          "Demo mode is currently off on this server. Sign in as an operator instead.",
        );
        return;
      }
      setAuthError(formatApiError(err));
    } finally {
      setAuthBusy(false);
    }
  };

  const handleLogin = async (event: FormEvent<HTMLFormElement>) => {
    event.preventDefault();
    setAuthBusy(true);
    setAuthError(null);
    const submittedPassword = password;
    setPassword("");
    try {
      const me = await loginOperator(username.trim(), submittedPassword);
      setSession(me);
      setTickets([]);
      setLedger([]);
      setLedgerError(null);
      setSelectedTicketId(null);
      setSelectedRunId(null);
      setRunDetail(null);
      setRunError(null);
      setPaymentsState({ kind: "idle" });
      setDecisionNotice(null);
      setCrashNotice(null);
      setActionError(null);
    } catch (err) {
      setAuthError(formatApiError(err));
    } finally {
      setAuthBusy(false);
    }
  };

  const handleLogout = async () => {
    setAuthBusy(true);
    setActionError(null);
    try {
      await logout();
      setSession(null);
      setTickets([]);
      setLedger([]);
      setLedgerError(null);
      setSelectedTicketId(null);
      setSelectedRunId(null);
      setRunDetail(null);
      setRunError(null);
      setPaymentsState({ kind: "idle" });
      setDecisionNotice(null);
      setCrashNotice(null);
      setAuthError(null);
    } catch (err) {
      setActionError(formatApiError(err));
    } finally {
      setAuthBusy(false);
    }
  };

  const handleCreateDemoTicket = async (scenario: DemoScenario) => {
    setScenarioBusy(scenario);
    setActionError(null);
    try {
      const { ticket_id: ticketId } = await createDemoTicket(scenario);
      setSelectedTicketId(ticketId);
      await refreshTickets();
    } catch (err) {
      if (err instanceof ApiError && err.status === 401) {
        handleSessionExpired();
        return;
      }
      setActionError(formatApiError(err));
    } finally {
      setScenarioBusy(null);
    }
  };

  const selectRun = (runId: string, ticketId: string | null) => {
    setSelectedTicketId(ticketId);
    if (runId === selectedRunId) {
      void refreshRun(runId);
      return;
    }
    setSelectedRunId(runId);
    setRunError(null);
    setDecisionNotice(null);
    setCrashNotice(null);
    setPaymentsState({ kind: "idle" });
  };

  const handleStartOrOpenRun = async (ticket: Ticket) => {
    setActionError(null);
    setRunError(null);
    if (ticket.latest_run_id) {
      selectRun(ticket.latest_run_id, ticket.id);
      return;
    }
    setSelectedTicketId(ticket.id);
    setStartingTicketId(ticket.id);
    try {
      const started = await startTicketRun(ticket.id);
      selectRun(started.run_id, ticket.id);
      setTickets((prev) =>
        prev.map((item) =>
          item.id === ticket.id
            ? { ...item, latest_run_id: started.run_id, latest_run_status: started.status }
            : item,
        ),
      );
      await refreshRun(started.run_id);
    } catch (err) {
      if (err instanceof ApiError && err.status === 401) {
        handleSessionExpired();
        return;
      }
      setActionError(formatApiError(err));
    } finally {
      setStartingTicketId(null);
    }
  };

  const handleDecision = async (
    pending: PendingApproval,
    decision: "approve" | "reject",
  ) => {
    const activeRunId = selectedRunId;
    if (!activeRunId) {
      return;
    }
    setDecisionBusy(true);
    setDecisionNotice(null);
    setActionError(null);
    try {
      await submitActionDecision(pending.action_id, pending.args_hash, decision);
      setDecisionNotice(
        decision === "approve"
          ? "Approval submitted — worker resumed to execute the saved action."
          : "Rejection submitted — worker resumed to record the outcome.",
      );
      await refreshRun(activeRunId);
    } catch (err) {
      if (err instanceof ApiError && err.status === 401) {
        handleSessionExpired();
        return;
      }
      if (err instanceof ApiError && err.status === 409) {
        setDecisionNotice(
          `${formatApiError(err)} Reloaded the latest run state — please review it and click again to submit.`,
        );
        await refreshRun(activeRunId);
        return;
      }
      setActionError(formatApiError(err));
    } finally {
      setDecisionBusy(false);
    }
  };

  const handleArmCrash = async () => {
    if (!selectedRunId) {
      return;
    }
    const activeRunId = selectedRunId;
    setCrashBusy(true);
    setCrashNotice(null);
    setActionError(null);
    try {
      await armRunCrash(activeRunId);
      setCrashNotice(
        "Crash demo armed. Approve the refund to watch the worker exit and recover.",
      );
      await refreshRun(activeRunId);
    } catch (err) {
      if (err instanceof ApiError && err.status === 401) {
        handleSessionExpired();
        return;
      }
      setActionError(formatApiError(err));
      if (err instanceof ApiError && err.status === 409) {
        await refreshRun(activeRunId);
      }
    } finally {
      setCrashBusy(false);
    }
  };

  const selectedTicket = useMemo(
    () => tickets.find((item) => item.id === selectedTicketId) ?? null,
    [tickets, selectedTicketId],
  );

  const displayedEvents = useMemo(
    () => mergeRunEventsById(runDetail?.events ?? [], stream.events),
    [runDetail, stream.events],
  );

  const displayedStatus = stream.status ?? runDetail?.status ?? null;
  const demoLimitReached = session?.role === "visitor" && tickets.length >= 5;

  const pendingApproval =
    runDetail && runDetail.status === "waiting_approval"
      ? runDetail.pending_approval
      : null;

  const pendingAction = useMemo(() => {
    if (!pendingApproval || !runDetail) {
      return null;
    }
    return runDetail.actions.find((action) => action.id === pendingApproval.action_id) ?? null;
  }, [pendingApproval, runDetail]);

  const crashArmed = displayedEvents.some((event) => event.type === "demo.crash_armed");
  const crashFired = displayedEvents.some((event) => event.type === "demo.crash_fired");
  const crashSkipped = displayedEvents.some((event) => event.type === "demo.crash_skipped");
  const isTerminal = displayedStatus !== null && TERMINAL_RUN_STATUSES.has(displayedStatus);

  const showCrashPanel =
    (session?.role === "visitor" && displayedStatus === "waiting_approval") ||
    crashArmed ||
    crashFired ||
    crashSkipped;

  if (!authChecked) {
    return (
      <div className="min-h-screen bg-slate-950 text-slate-200 flex items-center justify-center p-6">
        <p className="text-sm text-slate-400">Checking session…</p>
      </div>
    );
  }

  return (
    <div className="min-h-screen bg-slate-950 text-slate-100">
      <header className="border-b border-slate-800 bg-slate-900/80 backdrop-blur">
        <div className="mx-auto flex max-w-6xl flex-wrap items-center justify-between gap-4 px-6 py-4">
          <div>
            <h1 className="text-xl font-semibold tracking-tight text-white">SafeRun</h1>
            <p className="text-xs text-slate-400">
              Crash-safe customer support agent console (synthetic mock data)
            </p>
          </div>
          {session ? (
            <div className="flex items-center gap-3">
              <div className="text-right">
                <p className="text-xs font-medium uppercase tracking-wide text-sky-400">
                  {session.role}
                </p>
                {session.subject !== session.role ? (
                  <p className="max-w-[220px] truncate text-xs text-slate-400">
                    {session.subject}
                  </p>
                ) : null}
              </div>
              <button
                type="button"
                onClick={handleLogout}
                disabled={authBusy}
                className="rounded-lg border border-slate-700 bg-slate-800 px-3 py-1.5 text-sm font-medium text-slate-100 hover:bg-slate-700 disabled:opacity-50"
              >
                Log out
              </button>
            </div>
          ) : null}
        </div>
      </header>

      <main className="mx-auto max-w-6xl px-6 py-8">
        {!session ? (
          <div className="mx-auto grid max-w-3xl gap-6 md:grid-cols-2">
            <section className="rounded-xl border border-slate-800 bg-slate-900/70 p-6">
              <h2 className="text-lg font-medium text-white">Try the demo</h2>
              <p className="mt-2 text-sm text-slate-400">
                Start an anonymous visitor session with private synthetic tickets. Uses the fake
                model only — no login required.
              </p>
              {demoDisabledMessage ? (
                <div
                  role="status"
                  className="mt-4 rounded-lg border border-amber-500/40 bg-amber-950/50 p-3 text-sm text-amber-200"
                >
                  {demoDisabledMessage}
                </div>
              ) : (
                <button
                  type="button"
                  onClick={handleTryDemo}
                  disabled={authBusy}
                  className="mt-5 w-full rounded-lg bg-sky-500 px-4 py-2.5 text-sm font-semibold text-slate-950 hover:bg-sky-400 disabled:opacity-50"
                >
                  {authBusy ? "Starting…" : "Try the demo"}
                </button>
              )}
            </section>

            <section className="rounded-xl border border-slate-800 bg-slate-900/70 p-6">
              <h2 className="text-lg font-medium text-white">Operator login</h2>
              <form className="mt-4 space-y-4" onSubmit={handleLogin}>
                <div>
                  <label htmlFor="username" className="block text-xs font-medium text-slate-300">
                    Username
                  </label>
                  <input
                    id="username"
                    name="username"
                    type="text"
                    autoComplete="username"
                    value={username}
                    onChange={(event) => setUsername(event.target.value)}
                    required
                    className="mt-1 w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 text-sm text-white focus:border-sky-500 focus:outline-none"
                  />
                </div>
                <div>
                  <label htmlFor="password" className="block text-xs font-medium text-slate-300">
                    Password
                  </label>
                  <input
                    id="password"
                    name="password"
                    type="password"
                    autoComplete="current-password"
                    value={password}
                    onChange={(event) => setPassword(event.target.value)}
                    required
                    className="mt-1 w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 text-sm text-white focus:border-sky-500 focus:outline-none"
                  />
                </div>
                <button
                  type="submit"
                  disabled={authBusy}
                  className="w-full rounded-lg border border-slate-600 bg-slate-800 px-4 py-2.5 text-sm font-medium text-white hover:bg-slate-700 disabled:opacity-50"
                >
                  {authBusy ? "Signing in…" : "Sign in"}
                </button>
              </form>
            </section>

            {authError ? (
              <div
                role="alert"
                className="md:col-span-2 rounded-lg border border-red-500/40 bg-red-950/60 p-4 text-sm text-red-200"
              >
                {authError}
              </div>
            ) : null}
          </div>
        ) : (
          <div className="space-y-6">
            {actionError ? (
              <div
                role="alert"
                className="flex items-start justify-between gap-4 rounded-lg border border-red-500/40 bg-red-950/60 p-4 text-sm text-red-200"
              >
                <span>{actionError}</span>
                <button
                  type="button"
                  onClick={() => setActionError(null)}
                  className="shrink-0 text-xs text-red-200 underline hover:text-white"
                >
                  Dismiss
                </button>
              </div>
            ) : null}

            {session.role === "visitor" ? (
              <section className="rounded-xl border border-slate-800 bg-slate-900/70 p-5">
                <div className="flex flex-wrap items-center justify-between gap-2">
                  <div>
                    <h2 className="text-base font-medium text-white">Demo scenarios</h2>
                    <p className="text-xs text-slate-400">
                      Create private synthetic tickets ({tickets.length} / 5 used)
                    </p>
                  </div>
                </div>
                <div className="mt-4 grid gap-3 md:grid-cols-3">
                  {DEMO_SCENARIOS.map((scenario) => (
                    <button
                      key={scenario.id}
                      type="button"
                      onClick={() => void handleCreateDemoTicket(scenario.id)}
                      disabled={scenarioBusy !== null || demoLimitReached}
                      className="rounded-lg border border-slate-700 bg-slate-950/80 p-3 text-left transition hover:border-sky-500/60 hover:bg-slate-900 disabled:cursor-not-allowed disabled:opacity-50"
                    >
                      <p className="text-sm font-medium text-white">{scenario.title}</p>
                      <p className="mt-1 text-xs text-slate-400">{scenario.subtitle}</p>
                    </button>
                  ))}
                </div>
                {demoLimitReached ? (
                  <p className="mt-3 text-xs text-amber-300">
                    Demo ticket limit reached (5 per session).
                  </p>
                ) : null}
              </section>
            ) : null}

            <div className="grid gap-6 lg:grid-cols-12">
              <section className="lg:col-span-5 rounded-xl border border-slate-800 bg-slate-900/70 p-5">
                <div className="flex items-center justify-between gap-2">
                  <h2 className="text-base font-medium text-white">Tickets</h2>
                  <button
                    type="button"
                    onClick={() => void refreshTickets()}
                    disabled={ticketsLoading}
                    className="rounded-md border border-slate-700 bg-slate-800 px-2.5 py-1 text-xs text-slate-200 hover:bg-slate-700 disabled:opacity-50"
                  >
                    {ticketsLoading ? "Refreshing…" : "Refresh"}
                  </button>
                </div>

                {tickets.length === 0 ? (
                  <p className="mt-4 text-sm text-slate-400">
                    {session.role === "visitor"
                      ? "No demo tickets yet. Choose a scenario above to create one."
                      : "No tickets found."}
                  </p>
                ) : (
                  <ul className="mt-4 space-y-3">
                    {tickets.map((ticket) => {
                      const isSelected = ticket.id === selectedTicketId;
                      return (
                        <li
                          key={ticket.id}
                          className={`rounded-lg border p-3 transition ${
                            isSelected
                              ? "border-sky-500/70 bg-slate-900"
                              : "border-slate-800 bg-slate-950/60"
                          }`}
                        >
                          <div className="flex items-start justify-between gap-2">
                            <h3 className="text-sm font-medium text-white">{ticket.subject}</h3>
                            {ticket.latest_run_status ? (
                              <span
                                className={`shrink-0 rounded-full px-2 py-0.5 text-xs font-medium ring-1 ${statusBadgeClasses(
                                  ticket.latest_run_status,
                                )}`}
                              >
                                {runStatusLabel(ticket.latest_run_status)}
                              </span>
                            ) : null}
                          </div>
                          <p className="mt-1 whitespace-pre-wrap break-words text-xs text-slate-300">
                            {ticket.body}
                          </p>
                          {ticket.order_ref ? (
                            <p className="mt-1 break-all text-xs text-slate-500">
                              Order ref: {ticket.order_ref}
                            </p>
                          ) : null}
                          <div className="mt-3 flex items-center justify-between gap-2">
                            <span className="text-[11px] text-slate-500">
                              {formatTimestamp(ticket.created_at)}
                            </span>
                            <button
                              type="button"
                              onClick={() => void handleStartOrOpenRun(ticket)}
                              disabled={startingTicketId === ticket.id}
                              className="rounded-md bg-sky-500/90 px-3 py-1 text-xs font-semibold text-slate-950 hover:bg-sky-400 disabled:opacity-50"
                            >
                              {startingTicketId === ticket.id
                                ? "Starting…"
                                : ticket.latest_run_id
                                  ? "View run"
                                  : "Start run"}
                            </button>
                          </div>
                        </li>
                      );
                    })}
                  </ul>
                )}
              </section>

              <section className="lg:col-span-7 space-y-5">
                {pendingApproval ? (
                  <section
                    aria-label="Approval required"
                    className="rounded-xl border border-amber-500/50 bg-amber-950/30 p-5"
                  >
                    <h2 className="text-base font-medium text-amber-200">Approval required</h2>
                    <p className="mt-1 text-xs text-amber-100/80">
                      Review the exact saved action arguments before approving or rejecting.
                    </p>
                    <dl className="mt-3 grid gap-2 rounded-lg border border-amber-500/30 bg-slate-950/80 p-3 text-xs">
                      <div className="flex flex-wrap justify-between gap-2">
                        <dt className="text-slate-400">Action type</dt>
                        <dd className="font-medium text-white">
                          {pendingAction ? actionTypeLabel(pendingAction.type) : "Pending action"}
                        </dd>
                      </div>
                      <div className="flex flex-wrap justify-between gap-2">
                        <dt className="text-slate-400">Amount</dt>
                        <dd className="font-medium text-white">
                          {typeof pendingApproval.args.amount_cents === "number"
                            ? `${formatCents(pendingApproval.args.amount_cents)} (${pendingApproval.args.amount_cents} cents)`
                            : pendingAction?.amount_cents !== null &&
                                pendingAction?.amount_cents !== undefined
                              ? `${formatCents(pendingAction.amount_cents)} (${pendingAction.amount_cents} cents)`
                              : "No refund amount"}
                        </dd>
                      </div>
                      <div>
                        <dt className="text-slate-400">Exact saved args</dt>
                        <dd className="mt-1 overflow-x-auto rounded bg-slate-900 p-2 font-mono text-[11px] text-slate-200">
                          <pre className="whitespace-pre-wrap break-all">
                            {JSON.stringify(pendingApproval.args, null, 2)}
                          </pre>
                        </dd>
                      </div>
                      <div>
                        <dt className="text-slate-400">Args hash</dt>
                        <dd className="mt-0.5 break-all font-mono text-[11px] text-slate-300">
                          {pendingApproval.args_hash}
                        </dd>
                      </div>
                    </dl>
                    {decisionNotice ? (
                      <div
                        role="status"
                        className="mt-3 rounded-lg border border-amber-400/40 bg-slate-950/70 p-2.5 text-xs text-amber-100"
                      >
                        {decisionNotice}
                      </div>
                    ) : null}
                    <div className="mt-4 flex flex-wrap gap-3">
                      <button
                        type="button"
                        onClick={() => void handleDecision(pendingApproval, "approve")}
                        disabled={decisionBusy}
                        className="rounded-lg bg-emerald-500 px-4 py-2 text-sm font-semibold text-slate-950 hover:bg-emerald-400 disabled:cursor-not-allowed disabled:opacity-50"
                      >
                        {decisionBusy ? "Sending…" : "Approve"}
                      </button>
                      <button
                        type="button"
                        onClick={() => void handleDecision(pendingApproval, "reject")}
                        disabled={decisionBusy}
                        className="rounded-lg border border-rose-500/60 bg-rose-950/70 px-4 py-2 text-sm font-medium text-rose-100 hover:bg-rose-900/70 disabled:cursor-not-allowed disabled:opacity-50"
                      >
                        {decisionBusy ? "Sending…" : "Reject"}
                      </button>
                    </div>
                  </section>
                ) : decisionNotice ? (
                  <div
                    role="status"
                    className="rounded-lg border border-slate-700 bg-slate-900/70 p-3 text-xs text-slate-200"
                  >
                    {decisionNotice}
                  </div>
                ) : null}

                {showCrashPanel ? (
                  <section
                    aria-label="Crash recovery demo"
                    className="rounded-xl border border-slate-700 bg-slate-900/70 p-5"
                  >
                    <div className="flex flex-wrap items-center justify-between gap-3">
                      <div>
                        <h2 className="text-base font-medium text-white">Crash demo</h2>
                        <p className="mt-0.5 text-xs text-slate-400">
                          Kills the worker right after the payment service accepts the refund and
                          before the result is saved.
                        </p>
                      </div>
                      {session.role === "visitor" && displayedStatus === "waiting_approval" ? (
                        <button
                          type="button"
                          onClick={() => void handleArmCrash()}
                          disabled={crashBusy || crashArmed}
                          className="rounded-lg border border-orange-500/60 bg-orange-950/70 px-3.5 py-2 text-xs font-semibold text-orange-100 hover:bg-orange-900/70 disabled:cursor-not-allowed disabled:opacity-50"
                        >
                          {crashBusy
                            ? "Arming…"
                            : crashArmed
                              ? "Crash armed"
                              : "Arm crash demo"}
                        </button>
                      ) : null}
                    </div>
                    {crashSkipped ? (
                      <p
                        role="status"
                        className="mt-3 rounded-lg border border-slate-700 bg-slate-950/80 p-3 text-xs text-slate-200"
                      >
                        Crash skipped (cooldown): another demo crash fired within the last 60 s.
                        The run continued normally.
                      </p>
                    ) : crashFired && !isTerminal ? (
                      <p
                        role="status"
                        className="mt-3 rounded-lg border border-orange-500/40 bg-orange-950/40 p-3 text-xs text-orange-200"
                      >
                        Crash fired — worker exited before saving the refund result. Recovering
                        safely using the saved idempotency key…
                      </p>
                    ) : crashFired && isTerminal ? (
                      <p
                        role="status"
                        className="mt-3 rounded-lg border border-emerald-500/40 bg-emerald-950/40 p-3 text-xs text-emerald-200"
                      >
                        Crash fired and recovered: run finished as{" "}
                        {runStatusLabel(displayedStatus ?? "")}.
                      </p>
                    ) : crashArmed ? (
                      <p
                        role="status"
                        className="mt-3 rounded-lg border border-amber-500/40 bg-amber-950/40 p-3 text-xs text-amber-200"
                      >
                        Crash armed: approve this refund and the worker will exit after the payment
                        service accepts it.
                      </p>
                    ) : crashNotice ? (
                      <p role="status" className="mt-3 text-xs text-slate-300">
                        {crashNotice}
                      </p>
                    ) : null}
                  </section>
                ) : null}

                <div className="rounded-xl border border-slate-800 bg-slate-900/70 p-5">
                  <div className="flex flex-wrap items-center justify-between gap-3">
                    <div>
                      <h2 className="text-base font-medium text-white">Run status &amp; timeline</h2>
                      {selectedTicket ? (
                        <p className="mt-0.5 text-xs text-slate-400">{selectedTicket.subject}</p>
                      ) : null}
                    </div>
                    {selectedRunId && displayedStatus ? (
                      <div className="flex items-center gap-2">
                        <span
                          className={`rounded-full px-2.5 py-0.5 text-xs font-medium ring-1 ${statusBadgeClasses(
                            displayedStatus,
                          )}`}
                        >
                          {runStatusLabel(displayedStatus)}
                        </span>
                        <StreamIndicator connection={stream.connection} />
                      </div>
                    ) : null}
                  </div>

                  {!selectedRunId ? (
                    <p className="mt-4 text-sm text-slate-400">
                      Select a ticket and start or view a run to see live updates.
                    </p>
                  ) : (
                    <div className="mt-4 space-y-4">
                      {runError ? (
                        <div
                          role="alert"
                          className="rounded-lg border border-red-500/40 bg-red-950/60 p-3 text-sm text-red-200"
                        >
                          {runError}
                        </div>
                      ) : null}

                      {stream.connection === "reconnecting" ? (
                        <div
                          role="status"
                          className="rounded-lg border border-amber-500/40 bg-amber-950/50 p-3 text-xs text-amber-200"
                        >
                          Live stream dropped temporarily — reconnecting…
                        </div>
                      ) : null}

                      {stream.connection === "error" && stream.error ? (
                        <div
                          role="alert"
                          className="flex flex-wrap items-center justify-between gap-3 rounded-lg border border-amber-500/40 bg-amber-950/50 p-3 text-sm text-amber-200"
                        >
                          <span>{stream.error.message}</span>
                          <button
                            type="button"
                            onClick={stream.retry}
                            className="rounded-md border border-amber-400/50 bg-amber-900/60 px-3 py-1 text-xs font-medium text-amber-100 hover:bg-amber-800/60"
                          >
                            Retry
                          </button>
                        </div>
                      ) : null}

                      {runDetail && runDetail.actions.length > 0 ? (
                        <div>
                          <h3 className="text-xs font-semibold uppercase tracking-wide text-slate-400">
                            Saved actions
                          </h3>
                          <ul className="mt-2 divide-y divide-slate-800 rounded-lg border border-slate-800 bg-slate-950/60">
                            {runDetail.actions.map((action) => (
                              <li
                                key={action.id}
                                className="flex flex-wrap items-center justify-between gap-2 px-3 py-2 text-sm"
                              >
                                <span className="font-medium text-slate-100">
                                  {actionTypeLabel(action.type)}{" "}
                                  {action.amount_cents !== null ? (
                                    <span className="text-slate-300">
                                      ({formatCents(action.amount_cents)})
                                    </span>
                                  ) : null}
                                </span>
                                <span className="text-xs text-slate-300">
                                  {actionStatusLabel(action.status)}
                                </span>
                              </li>
                            ))}
                          </ul>
                        </div>
                      ) : null}

                      <section aria-label="Payment service ledger">
                        <div className="flex items-center justify-between gap-2">
                          <h3 className="text-xs font-semibold uppercase tracking-wide text-slate-400">
                            Payment service records
                          </h3>
                          <button
                            type="button"
                            onClick={() => void refreshPayments(selectedRunId)}
                            className="text-[11px] text-sky-400 hover:text-sky-300"
                          >
                            Refresh
                          </button>
                        </div>
                        {paymentsState.kind === "unavailable" ? (
                          <div
                            role="alert"
                            className="mt-2 rounded-lg border border-amber-500/40 bg-amber-950/40 p-3 text-xs text-amber-200"
                          >
                            Payment service unavailable — could not verify recorded payments.{" "}
                            <span className="text-amber-100/80">{paymentsState.message}</span>
                          </div>
                        ) : paymentsState.kind === "ready" ? (
                          paymentsState.records.length === 0 ? (
                            <p className="mt-2 text-xs text-slate-400">
                              No payments recorded for this run yet.
                            </p>
                          ) : (
                            <div className="mt-2 overflow-x-auto rounded-lg border border-slate-800 bg-slate-950/60">
                              <table className="w-full text-left text-xs">
                                <thead className="border-b border-slate-800 text-slate-400">
                                  <tr>
                                    <th className="px-3 py-2 font-medium">Type</th>
                                    <th className="px-3 py-2 font-medium">Amount</th>
                                    <th className="px-3 py-2 font-medium">Status</th>
                                    <th className="px-3 py-2 font-medium">Created</th>
                                  </tr>
                                </thead>
                                <tbody className="divide-y divide-slate-800/80 text-slate-200">
                                  {paymentsState.records.map((record, index) => (
                                    <tr key={`${record.type}-${record.created_at}-${index}`}>
                                      <td className="px-3 py-2">
                                        {actionTypeLabel(record.type)}
                                      </td>
                                      <td className="px-3 py-2">
                                        {formatCents(record.amount_cents)}
                                      </td>
                                      <td className="px-3 py-2">{record.status}</td>
                                      <td className="px-3 py-2 text-slate-400">
                                        {formatTimestamp(record.created_at)}
                                      </td>
                                    </tr>
                                  ))}
                                </tbody>
                              </table>
                            </div>
                          )
                        ) : (
                          <p className="mt-2 text-xs text-slate-500">Loading payment records…</p>
                        )}
                      </section>

                      <div>
                        <h3 className="text-xs font-semibold uppercase tracking-wide text-slate-400">
                          Timeline
                        </h3>
                        {displayedEvents.length === 0 ? (
                          <p className="mt-2 text-sm text-slate-400">Waiting for events…</p>
                        ) : (
                          <ol className="mt-2 space-y-2">
                            {displayedEvents.map((event) => (
                              <li
                                key={event.id}
                                className="rounded-lg border border-slate-800 bg-slate-950/60 px-3 py-2"
                              >
                                <div className="flex items-start justify-between gap-3">
                                  <p className="text-sm text-slate-100">
                                    {eventTypeLabel(event.type)}
                                  </p>
                                  <span className="shrink-0 text-[11px] text-slate-500">
                                    #{event.id}
                                  </span>
                                </div>
                                <p className="mt-0.5 text-[11px] text-slate-500">
                                  {formatTimestamp(event.created_at)}
                                </p>
                              </li>
                            ))}
                          </ol>
                        )}
                      </div>
                    </div>
                  )}
                </div>
              </section>
            </div>

            <section
              aria-label="Action ledger"
              className="rounded-xl border border-slate-800 bg-slate-900/70 p-5"
            >
              <div className="flex items-center justify-between gap-2">
                <div>
                  <h2 className="text-base font-medium text-white">Action ledger</h2>
                  <p className="text-xs text-slate-400">
                    All saved actions visible to your session
                  </p>
                </div>
                <button
                  type="button"
                  onClick={() => void refreshLedger()}
                  disabled={ledgerLoading}
                  className="rounded-md border border-slate-700 bg-slate-800 px-2.5 py-1 text-xs text-slate-200 hover:bg-slate-700 disabled:opacity-50"
                >
                  {ledgerLoading ? "Refreshing…" : "Refresh"}
                </button>
              </div>
              {ledgerError ? (
                <div
                  role="alert"
                  className="mt-3 rounded-lg border border-red-500/40 bg-red-950/60 p-3 text-xs text-red-200"
                >
                  {ledgerError}
                </div>
              ) : ledger.length === 0 ? (
                <p className="mt-3 text-sm text-slate-400">No ledger actions yet.</p>
              ) : (
                <div className="mt-3 overflow-x-auto rounded-lg border border-slate-800 bg-slate-950/60">
                  <table className="w-full text-left text-xs">
                    <thead className="border-b border-slate-800 text-slate-400">
                      <tr>
                        <th className="px-3 py-2 font-medium">Type</th>
                        <th className="px-3 py-2 font-medium">Amount</th>
                        <th className="px-3 py-2 font-medium">Mode</th>
                        <th className="px-3 py-2 font-medium">Status</th>
                        <th className="px-3 py-2 font-medium">Run</th>
                        <th className="px-3 py-2 font-medium">Updated</th>
                      </tr>
                    </thead>
                    <tbody className="divide-y divide-slate-800/80 text-slate-200">
                      {ledger.map((row) => (
                        <tr key={row.id}>
                          <td className="px-3 py-2">{actionTypeLabel(row.type)}</td>
                          <td className="px-3 py-2">{formatCents(row.amount_cents)}</td>
                          <td className="px-3 py-2">{row.is_auto ? "Auto" : "Approval"}</td>
                          <td className="px-3 py-2">{actionStatusLabel(row.status)}</td>
                          <td className="px-3 py-2">
                            <button
                              type="button"
                              onClick={() => selectRun(row.run_id, row.ticket_id)}
                              className="font-mono text-[11px] text-sky-400 hover:text-sky-300 underline"
                            >
                              {row.run_id.slice(0, 8)}
                            </button>
                          </td>
                          <td className="px-3 py-2 text-slate-400">
                            {formatTimestamp(row.updated_at)}
                          </td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
              )}
            </section>
          </div>
        )}
      </main>
    </div>
  );
}

function StreamIndicator({
  connection,
}: {
  connection: "idle" | "connecting" | "live" | "reconnecting" | "ended" | "error";
}) {
  if (connection === "live") {
    return <span className="text-xs text-emerald-400">Live</span>;
  }
  if (connection === "reconnecting") {
    return <span className="text-xs text-amber-300">Reconnecting…</span>;
  }
  if (connection === "connecting") {
    return <span className="text-xs text-sky-300">Connecting…</span>;
  }
  if (connection === "ended") {
    return <span className="text-xs text-slate-400">Stream ended</span>;
  }
  if (connection === "error") {
    return <span className="text-xs text-amber-300">Disconnected</span>;
  }
  return null;
}
