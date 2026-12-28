import {
  actionStatusLabel,
  actionStatusTone,
  actionTypeLabel,
  formatCents,
  formatExactTimestamp,
  formatFriendlyDate,
  formatOrderSummary,
  runStatusLabel,
  runStatusTone,
} from "../labels";
import type { PendingApproval, Role, RunDetail, RunEvent, Ticket } from "../types";
import type { StreamConnectionState, StreamErrorInfo } from "../useRunStream";
import { ActivityTimeline } from "./ActivityTimeline";
import { ApprovalPanel } from "./ApprovalPanel";
import { StatusBadge } from "./StatusBadge";

interface TicketDetailPaneProps {
  role: Role;
  ticket: Ticket | null;
  selectedRunId: string | null;
  runDetail: RunDetail | null;
  runError: string | null;
  displayedStatus: string | null;
  displayedEvents: RunEvent[];
  streamConnection: StreamConnectionState;
  streamError: StreamErrorInfo | null;
  pendingApproval: PendingApproval | null;
  startingTicketId: string | null;
  decisionBusy: boolean;
  decisionNotice: string | null;
  crashBusy: boolean;
  crashNotice: string | null;
  crashArmed: boolean;
  crashFired: boolean;
  crashSkipped: boolean;
  isTerminal: boolean;
  onBack: () => void;
  onStartRun: (ticket: Ticket) => void;
  onDecision: (pending: PendingApproval, decision: "approve" | "reject") => void;
  onArmCrash: () => void;
  onRetryStream: () => void;
}

function StreamIndicator({ connection }: { connection: StreamConnectionState }) {
  if (connection === "live") {
    return <span className="text-xs font-medium text-ok">Live</span>;
  }
  if (connection === "reconnecting") {
    return <span className="text-xs font-medium text-warn">Reconnecting…</span>;
  }
  if (connection === "connecting") {
    return <span className="text-xs text-ink-muted">Connecting…</span>;
  }
  if (connection === "ended") {
    return <span className="text-xs text-ink-subtle">Stream ended</span>;
  }
  if (connection === "error") {
    return <span className="text-xs font-medium text-warn">Disconnected</span>;
  }
  return null;
}

export function TicketDetailPane({
  role,
  ticket,
  selectedRunId,
  runDetail,
  runError,
  displayedStatus,
  displayedEvents,
  streamConnection,
  streamError,
  pendingApproval,
  startingTicketId,
  decisionBusy,
  decisionNotice,
  crashBusy,
  crashNotice,
  crashArmed,
  crashFired,
  crashSkipped,
  isTerminal,
  onBack,
  onStartRun,
  onDecision,
  onArmCrash,
  onRetryStream,
}: TicketDetailPaneProps) {
  if (!ticket) {
    return (
      <section
        aria-label="Ticket details"
        className="flex min-h-0 flex-col items-center justify-center bg-surface px-6 py-12 text-center desk:h-full desk:flex-1 desk:border-r desk:border-border"
      >
        <p className="text-sm text-ink-muted">
          Select a ticket from the inbox to read the message and review agent activity.
        </p>
      </section>
    );
  }

  const pendingAction =
    pendingApproval && runDetail
      ? (runDetail.actions.find((action) => action.id === pendingApproval.action_id) ?? null)
      : null;

  const runDetailReady =
    runDetail !== null &&
    runDetail.id === selectedRunId &&
    runDetail.status === "waiting_approval";
  const canArmCrash =
    role === "visitor" &&
    displayedStatus === "waiting_approval" &&
    runDetailReady;

  const crashControlContent = (compact: boolean) => (
    <section
      aria-label="Crash recovery demo"
      className={
        compact
          ? "rounded border border-warn-border bg-surface px-3 py-2"
          : "py-3.5"
      }
    >
      <div
        className={
          compact
            ? "flex flex-wrap items-center justify-between gap-2.5"
            : "space-y-3"
        }
      >
        <div className={compact ? "min-w-0 flex-1" : ""}>
          <h3 className="text-xs font-semibold uppercase tracking-wide text-ink-subtle">
            Crash demo
          </h3>
          <p className={compact ? "mt-0.5 text-xs text-ink-muted" : "mt-1.5 text-sm text-ink-muted"}>
            Arming this crash stops the worker right after the payment service accepts the refund
            and before the result is saved, then recovers automatically.
          </p>
        </div>
        <div className={compact ? "shrink-0" : "flex flex-wrap items-center gap-3"}>
          <button
            type="button"
            onClick={onArmCrash}
            disabled={crashBusy || crashArmed}
            className="rounded border border-border-strong bg-surface px-3.5 py-2 text-sm font-medium text-ink hover:bg-surface-muted disabled:cursor-not-allowed disabled:opacity-60"
          >
            {crashBusy ? "Arming…" : crashArmed ? "Crash armed" : "Arm crash demo"}
          </button>
          {!compact && crashNotice && !crashArmed && !crashFired && !crashSkipped ? (
            <p role="status" aria-live="polite" className="text-sm text-ink-muted">
              {crashNotice}
            </p>
          ) : null}
        </div>
      </div>
      {compact && crashNotice && !crashArmed && !crashFired && !crashSkipped ? (
        <p role="status" aria-live="polite" className="mt-1.5 text-xs text-ink-muted">
          {crashNotice}
        </p>
      ) : null}
    </section>
  );

  return (
    <section
      aria-label="Ticket details"
      className="flex min-h-0 flex-col overflow-y-auto bg-surface desk:h-full desk:flex-1 desk:border-r desk:border-border"
    >
      <div className="border-b border-border px-5 py-3">
        <button
          type="button"
          onClick={onBack}
          className="mb-2 inline-flex items-center rounded border border-border-strong bg-surface px-2.5 py-1 text-xs font-medium text-ink hover:bg-surface-muted desk:hidden"
        >
          Back to tickets
        </button>

        <div className="flex flex-wrap items-start justify-between gap-3">
          <h2 className="text-lg font-semibold leading-snug text-ink">{ticket.subject}</h2>
          <div className="flex min-h-5 items-center gap-2.5">
            {displayedStatus ? (
              <StatusBadge tone={runStatusTone(displayedStatus)}>
                {runStatusLabel(displayedStatus)}
              </StatusBadge>
            ) : (
              <StatusBadge tone="neutral">Not started</StatusBadge>
            )}
            <span aria-live="polite">
              <StreamIndicator connection={streamConnection} />
            </span>
          </div>
        </div>
      </div>

      <div className="divide-y divide-border px-5">
        <section aria-label="Customer message" className="py-3.5">
          <div className="flex flex-wrap items-baseline justify-between gap-2">
            <h3 className="text-xs font-semibold uppercase tracking-wide text-ink-subtle">
              Customer message
            </h3>
            <time
              dateTime={ticket.created_at}
              title={formatExactTimestamp(ticket.created_at)}
              className="tabular-nums text-xs text-ink-subtle"
            >
              {formatFriendlyDate(ticket.created_at)}
            </time>
          </div>
          <p className="mt-2 whitespace-pre-wrap break-words text-sm leading-relaxed text-ink">
            {ticket.body}
          </p>
          <p className="mt-3 text-sm text-ink-muted">
            <span className="font-medium text-ink">Order: </span>
            {formatOrderSummary(ticket)}
          </p>

          <details className="mt-3">
            <summary className="cursor-pointer text-xs font-medium text-ink-muted hover:text-ink">
              Technical details
            </summary>
            <dl className="mt-2 space-y-1 text-xs">
              <div className="flex flex-wrap gap-x-2">
                <dt className="text-ink-subtle">Ticket ID:</dt>
                <dd className="break-all font-mono text-ink">{ticket.id}</dd>
              </div>
              <div className="flex flex-wrap gap-x-2">
                <dt className="text-ink-subtle">Customer ID:</dt>
                <dd className="break-all font-mono text-ink">{ticket.customer_id}</dd>
              </div>
              {ticket.order_ref ? (
                <div className="flex flex-wrap gap-x-2">
                  <dt className="text-ink-subtle">Order ref:</dt>
                  <dd className="break-all font-mono text-ink">{ticket.order_ref}</dd>
                </div>
              ) : null}
              {selectedRunId ? (
                <div className="flex flex-wrap gap-x-2">
                  <dt className="text-ink-subtle">Run ID:</dt>
                  <dd className="break-all font-mono text-ink">{selectedRunId}</dd>
                </div>
              ) : null}
            </dl>
          </details>
        </section>

        {pendingApproval ? (
          <div className="py-3.5">
            <ApprovalPanel
              pending={pendingApproval}
              pendingAction={pendingAction}
              selectedTicket={ticket}
              busy={decisionBusy}
              notice={decisionNotice}
              crashControl={canArmCrash ? crashControlContent(true) : undefined}
              onDecision={onDecision}
            />
          </div>
        ) : (
          <>
            {decisionNotice ? (
              <div className="py-3.5">
                <div
                  role="status"
                  aria-live="polite"
                  className="border-l-4 border-l-accent bg-accent-soft px-3.5 py-2.5 text-sm text-ink"
                >
                  {decisionNotice}
                </div>
              </div>
            ) : null}
            {canArmCrash ? crashControlContent(false) : null}
          </>
        )}

        <section aria-label="Agent activity" className="py-3.5">
          <h3 className="text-xs font-semibold uppercase tracking-wide text-ink-subtle">
            Agent activity
          </h3>

          {!selectedRunId ? (
            <div className="mt-3 space-y-3">
              <p className="text-sm text-ink-muted">
                No agent run has started for this ticket yet.
              </p>
              <button
                type="button"
                onClick={() => onStartRun(ticket)}
                disabled={startingTicketId === ticket.id}
                className="rounded bg-accent px-4 py-2 text-sm font-medium text-white hover:bg-accent-hover disabled:cursor-not-allowed disabled:opacity-60"
              >
                {startingTicketId === ticket.id ? "Starting…" : "Start run"}
              </button>
            </div>
          ) : (
            <div className="mt-3 space-y-4">
              {runError ? (
                <div
                  role="alert"
                  className="border-l-4 border-l-err bg-err-soft px-3.5 py-2.5 text-sm text-err"
                >
                  {runError}
                </div>
              ) : null}

              {streamConnection === "reconnecting" ? (
                <div
                  role="status"
                  aria-live="polite"
                  className="border-l-4 border-l-warn bg-warn-soft px-3.5 py-2.5 text-sm text-warn"
                >
                  Live updates paused — reconnecting…
                </div>
              ) : null}

              {streamConnection === "error" && streamError ? (
                <div
                  role="alert"
                  className="flex flex-wrap items-center justify-between gap-3 border-l-4 border-l-warn bg-warn-soft px-3.5 py-2.5 text-sm text-warn"
                >
                  <span>{streamError.message}</span>
                  <button
                    type="button"
                    onClick={onRetryStream}
                    className="rounded border border-warn-border bg-surface px-3 py-1 text-xs font-medium text-warn hover:bg-canvas"
                  >
                    Retry
                  </button>
                </div>
              ) : null}

              {runDetail && runDetail.actions.length > 0 ? (
                <ul
                  aria-label="Planned actions"
                  className="divide-y divide-border border-y border-border"
                >
                  {runDetail.actions.map((action) => (
                    <li
                      key={action.id}
                      className="flex flex-wrap items-center justify-between gap-2 py-2 text-sm"
                    >
                      <span className="font-medium text-ink">
                        {actionTypeLabel(action.type)}
                        {action.amount_cents !== null ? (
                          <span className="tabular-nums ml-2 font-normal text-ink-muted">
                            {formatCents(action.amount_cents)}
                          </span>
                        ) : null}
                      </span>
                      <StatusBadge tone={actionStatusTone(action.status)}>
                        {actionStatusLabel(action.status)}
                      </StatusBadge>
                    </li>
                  ))}
                </ul>
              ) : null}

              <ActivityTimeline
                events={displayedEvents}
                runStatus={displayedStatus}
                crashArmed={crashArmed}
                crashFired={crashFired}
                crashSkipped={crashSkipped}
                isTerminal={isTerminal}
              />
            </div>
          )}
        </section>
      </div>
    </section>
  );
}
