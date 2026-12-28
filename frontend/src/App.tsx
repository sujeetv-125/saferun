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
import { AuthScreen } from "./components/AuthScreen";
import { PaymentsAndLedgerPane } from "./components/PaymentsAndLedgerPane";
import { TicketDetailPane } from "./components/TicketDetailPane";
import { TicketInbox } from "./components/TicketInbox";
import { VisitorGuide } from "./components/VisitorGuide";
import { TERMINAL_RUN_STATUSES } from "./labels";
import { computeVisitorGuideState } from "./timeline";
import type {
  AuthSession,
  DemoScenario,
  LedgerAction,
  PaymentsState,
  PendingApproval,
  RunDetail,
  Ticket,
} from "./types";
import { mergeRunEventsById, useRunStream } from "./useRunStream";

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
  const [guideDismissed, setGuideDismissed] = useState(false);
  const [confirmedCrashRunIds, setConfirmedCrashRunIds] = useState<string[]>([]);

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
  const setActiveRunId = useCallback((nextRunId: string | null) => {
    selectedRunRef.current = nextRunId;
    setSelectedRunId(nextRunId);
  }, []);

  const resetWorkspace = useCallback(() => {
    setTickets([]);
    setLedger([]);
    setLedgerError(null);
    setSelectedTicketId(null);
    setActiveRunId(null);
    setRunDetail(null);
    setRunError(null);
    setPaymentsState({ kind: "idle" });
    setDecisionNotice(null);
    setCrashNotice(null);
    setActionError(null);
    setGuideDismissed(false);
    setConfirmedCrashRunIds([]);
  }, [setActiveRunId]);

  const handleSessionExpired = useCallback(() => {
    setSession(null);
    resetWorkspace();
    setAuthError("Your session has expired. Please sign in again.");
  }, [resetWorkspace]);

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

  const recordConfirmedCrash = useCallback(
    (runId: string, events: ReadonlyArray<{ type: string }>) => {
      const hasCrash = events.some(
        (e) =>
          e.type === "demo.crash_armed" ||
          e.type === "demo.crash_fired" ||
          e.type === "demo.crash_skipped",
      );
      if (!hasCrash) {
        return;
      }
      setConfirmedCrashRunIds((prev) =>
        prev.includes(runId) ? prev : [...prev, runId],
      );
    },
    [],
  );

  const refreshRun = useCallback(
    async (runId: string) => {
      try {
        const detail = await getRunDetail(runId);
        if (selectedRunRef.current !== runId) {
          return;
        }
        setRunDetail(detail);
        recordConfirmedCrash(detail.id, detail.events);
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
    [handleSessionExpired, refreshPayments, refreshLedger, recordConfirmedCrash],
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
        recordConfirmedCrash(detail.id, detail.events);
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
  }, [selectedRunId, session, handleSessionExpired, recordConfirmedCrash]);

  const handleTryDemo = async () => {
    setAuthBusy(true);
    setAuthError(null);
    try {
      const me = await startDemoSession();
      setSession(me);
      setDemoDisabledMessage(null);
      setGuideDismissed(false);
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
      resetWorkspace();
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
      resetWorkspace();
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
      setActiveRunId(null);
      setRunDetail(null);
      setRunError(null);
      setPaymentsState({ kind: "idle" });
      setDecisionNotice(null);
      setCrashNotice(null);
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
    if (runId === selectedRunRef.current) {
      void refreshRun(runId);
      return;
    }
    setActiveRunId(runId);
    setRunDetail(null);
    setRunError(null);
    setDecisionNotice(null);
    setCrashNotice(null);
    setPaymentsState({ kind: "loading" });
  };

  const handleSelectTicket = (ticket: Ticket) => {
    setActionError(null);
    setRunError(null);
    setSelectedTicketId(ticket.id);
    if (ticket.latest_run_id) {
      selectRun(ticket.latest_run_id, ticket.id);
      return;
    }
    setActiveRunId(null);
    setRunDetail(null);
    setDecisionNotice(null);
    setCrashNotice(null);
    setPaymentsState({ kind: "idle" });
  };

  const handleStartRun = async (ticket: Ticket) => {
    setActionError(null);
    setRunError(null);
    setSelectedTicketId(ticket.id);
    setStartingTicketId(ticket.id);
    try {
      const started = await startTicketRun(ticket.id);
      const isNewRun = started.run_id !== selectedRunRef.current;
      selectRun(started.run_id, ticket.id);
      setTickets((prev) =>
        prev.map((item) =>
          item.id === ticket.id
            ? { ...item, latest_run_id: started.run_id, latest_run_status: started.status }
            : item,
        ),
      );
      if (isNewRun) {
        void refreshLedger();
      }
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
          ? "Approval submitted — worker resumed to run the saved action."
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
          `${formatApiError(err)} Reloaded the latest state — review it and click again to submit.`,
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
        "Crash demo armed. Approve the refund to see the worker exit and recover.",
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

  const displayedStatus = stream.status ?? runDetail?.status ?? selectedTicket?.latest_run_status ?? null;
  const demoLimitReached = session?.role === "visitor" && tickets.length >= 5;

  const pendingApproval =
    runDetail && runDetail.status === "waiting_approval"
      ? runDetail.pending_approval
      : null;

  const crashArmed = displayedEvents.some((event) => event.type === "demo.crash_armed");
  const crashFired = displayedEvents.some((event) => event.type === "demo.crash_fired");
  const crashSkipped = displayedEvents.some((event) => event.type === "demo.crash_skipped");
  const isTerminal = displayedStatus !== null && TERMINAL_RUN_STATUSES.has(displayedStatus);

  const guideState = useMemo(
    () =>
      computeVisitorGuideState({
        tickets,
        selectedTicket,
        events: displayedEvents,
        ledger,
        crashEventConfirmed: confirmedCrashRunIds.length > 0,
      }),
    [tickets, selectedTicket, displayedEvents, ledger, confirmedCrashRunIds],
  );

  if (!authChecked) {
    return (
      <main className="flex min-h-screen items-center justify-center bg-canvas p-6">
        <p className="text-sm text-ink-muted" aria-live="polite">
          Checking session…
        </p>
      </main>
    );
  }

  if (!session) {
    return (
      <AuthScreen
        username={username}
        password={password}
        authBusy={authBusy}
        authError={authError}
        demoDisabledMessage={demoDisabledMessage}
        onUsernameChange={setUsername}
        onPasswordChange={setPassword}
        onTryDemo={() => void handleTryDemo()}
        onLogin={(event) => void handleLogin(event)}
      />
    );
  }

  const hasOpenTicket = selectedTicket !== null;

  return (
    <div className="flex min-h-screen flex-col bg-canvas text-ink desk:h-screen desk:overflow-hidden">
      <header className="flex shrink-0 flex-wrap items-center justify-between gap-3 border-b border-border bg-surface px-4 py-2.5">
        <div className="flex items-baseline gap-2.5">
          <h1 className="text-base font-semibold tracking-tight text-ink">SafeRun</h1>
          <span className="hidden text-xs text-ink-subtle sm:inline">
            Support console · synthetic data
          </span>
        </div>
        <div className="flex items-center gap-3">
          <span className="text-xs font-medium text-ink-muted">
            {session.role === "operator" ? "operator" : "Demo visitor"}
          </span>
          <button
            type="button"
            onClick={() => void handleLogout()}
            disabled={authBusy}
            className="rounded border border-border-strong bg-surface px-2.5 py-1 text-xs font-medium text-ink hover:bg-surface-muted disabled:cursor-not-allowed disabled:opacity-60"
          >
            Log out
          </button>
        </div>
      </header>

      {actionError ? (
        <div
          role="alert"
          className="flex shrink-0 items-center justify-between gap-4 border-b border-err-border bg-err-soft px-4 py-2 text-sm text-err"
        >
          <span>{actionError}</span>
          <button
            type="button"
            onClick={() => setActionError(null)}
            className="shrink-0 text-xs font-medium underline hover:text-ink"
          >
            Dismiss
          </button>
        </div>
      ) : null}

      {session.role === "visitor" && !guideDismissed ? (
        <div className="shrink-0">
          <VisitorGuide guide={guideState} onDismiss={() => setGuideDismissed(true)} />
        </div>
      ) : null}

      <main className="flex flex-col desk:grid desk:min-h-0 desk:flex-1 desk:grid-cols-[290px_minmax(0,1fr)_340px] desk:grid-rows-[minmax(0,1fr)] desk:overflow-hidden">
        <div
          className={
            hasOpenTicket
              ? "hidden desk:flex desk:h-full desk:min-h-0 desk:flex-col desk:overflow-hidden"
              : "flex min-h-0 flex-col desk:h-full desk:overflow-hidden"
          }
        >
          <TicketInbox
            role={session.role}
            tickets={tickets}
            ticketsLoading={ticketsLoading}
            selectedTicketId={selectedTicketId}
            scenarioBusy={scenarioBusy}
            demoLimitReached={demoLimitReached}
            onRefresh={() => void refreshTickets()}
            onCreateDemoTicket={(scenario) => void handleCreateDemoTicket(scenario)}
            onSelectTicket={handleSelectTicket}
          />
        </div>

        <div
          className={
            hasOpenTicket
              ? "flex min-h-0 flex-col desk:h-full desk:overflow-hidden"
              : "hidden desk:flex desk:h-full desk:min-h-0 desk:flex-col desk:overflow-hidden"
          }
        >
          <TicketDetailPane
            role={session.role}
            ticket={selectedTicket}
            selectedRunId={selectedRunId}
            runDetail={runDetail}
            runError={runError}
            displayedStatus={displayedStatus}
            displayedEvents={displayedEvents}
            streamConnection={stream.connection}
            streamError={stream.error}
            pendingApproval={pendingApproval}
            startingTicketId={startingTicketId}
            decisionBusy={decisionBusy}
            decisionNotice={decisionNotice}
            crashBusy={crashBusy}
            crashNotice={crashNotice}
            crashArmed={crashArmed}
            crashFired={crashFired}
            crashSkipped={crashSkipped}
            isTerminal={isTerminal}
            onBack={() => {
              if (selectedRunId) {
                recordConfirmedCrash(selectedRunId, displayedEvents);
              }
              setSelectedTicketId(null);
              setActiveRunId(null);
              setRunDetail(null);
              setRunError(null);
              setPaymentsState({ kind: "idle" });
              setDecisionNotice(null);
              setCrashNotice(null);
            }}
            onStartRun={(ticket) => void handleStartRun(ticket)}
            onDecision={(pending, decision) => void handleDecision(pending, decision)}
            onArmCrash={() => void handleArmCrash()}
            onRetryStream={stream.retry}
          />
        </div>

        <div className="flex min-h-0 flex-col border-t border-border desk:h-full desk:overflow-hidden desk:border-t-0">
          <PaymentsAndLedgerPane
            selectedRunId={selectedRunId}
            displayedStatus={displayedStatus}
            hasCrashFired={crashFired}
            paymentsState={paymentsState}
            tickets={tickets}
            ledger={ledger}
            ledgerLoading={ledgerLoading}
            ledgerError={ledgerError}
            onRefreshPayments={(runId) => void refreshPayments(runId)}
            onRefreshLedger={() => void refreshLedger()}
            onOpenLedgerRun={(runId, ticketId) => selectRun(runId, ticketId)}
          />
        </div>
      </main>
    </div>
  );
}
