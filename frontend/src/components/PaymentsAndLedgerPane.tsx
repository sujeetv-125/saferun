import {
  actionStatusLabel,
  actionStatusTone,
  actionTypeLabel,
  formatCents,
  formatExactTimestamp,
  formatFriendlyDate,
  paymentStatusLabel,
  paymentStatusTone,
} from "../labels";
import { buildPaymentSummary } from "../timeline";
import type { LedgerAction, PaymentsState, Ticket } from "../types";
import { StatusBadge } from "./StatusBadge";

interface PaymentsAndLedgerPaneProps {
  selectedRunId: string | null;
  displayedStatus: string | null;
  hasCrashFired: boolean;
  paymentsState: PaymentsState;
  tickets: Ticket[];
  ledger: LedgerAction[];
  ledgerLoading: boolean;
  ledgerError: string | null;
  onRefreshPayments: (runId: string) => void;
  onRefreshLedger: () => void;
  onOpenLedgerRun: (runId: string, ticketId: string) => void;
}

export function PaymentsAndLedgerPane({
  selectedRunId,
  displayedStatus,
  hasCrashFired,
  paymentsState,
  tickets,
  ledger,
  ledgerLoading,
  ledgerError,
  onRefreshPayments,
  onRefreshLedger,
  onOpenLedgerRun,
}: PaymentsAndLedgerPaneProps) {
  const summary = buildPaymentSummary({
    hasSelectedRun: selectedRunId !== null,
    paymentsState,
    hasCrashFired,
    runStatus: displayedStatus,
  });

  const ticketSubjects = new Map(tickets.map((t) => [t.id, t.subject]));

  return (
    <aside
      aria-label="Payments and ledger"
      className="flex min-h-0 flex-col overflow-y-auto bg-canvas desk:h-full desk:flex-1"
    >
      <section aria-label="What the payment service recorded" className="border-b border-border bg-surface px-4 py-4">
        <div className="flex items-start justify-between gap-2">
          <h2 className="text-sm font-semibold text-ink">
            What the payment service recorded
          </h2>
          {selectedRunId ? (
            <button
              type="button"
              onClick={() => onRefreshPayments(selectedRunId)}
              disabled={paymentsState.kind === "loading"}
              aria-label="Refresh payments"
              className="shrink-0 rounded border border-border-strong bg-surface px-2.5 py-1 text-xs font-medium text-ink hover:bg-surface-muted disabled:cursor-not-allowed disabled:opacity-60"
            >
              {paymentsState.kind === "loading" ? "Refreshing…" : "Refresh"}
            </button>
          ) : null}
        </div>

        {!selectedRunId ? (
          <p className="mt-3 text-sm text-ink-muted">
            Select a ticket with a run to check recorded payments.
          </p>
        ) : (
          <div className="mt-3 min-h-[72px] space-y-3">
            {paymentsState.kind === "unavailable" ? (
              <div
                role="alert"
                className="border-l-4 border-l-warn bg-warn-soft px-3 py-2.5 text-sm text-warn"
              >
                <p className="font-medium">{summary?.headline}</p>
                <p className="mt-1 text-xs text-ink-muted">{paymentsState.message}</p>
              </div>
            ) : (
              <div aria-live="polite" className="space-y-1">
                <p className="text-sm font-medium text-ink">{summary?.headline}</p>
                {summary?.recoveryNote ? (
                  <p
                    className={`text-sm font-medium ${
                      summary.tone === "ok"
                        ? "text-ok"
                        : summary.tone === "err"
                          ? "text-err"
                          : "text-warn"
                    }`}
                  >
                    {summary.recoveryNote}
                  </p>
                ) : null}
              </div>
            )}

            {paymentsState.kind === "ready" ? (
              paymentsState.records.length === 0 ? (
                <p className="text-sm text-ink-muted">
                  No payments recorded for this run yet.
                </p>
              ) : (
                <table className="w-full text-left text-sm">
                  <thead className="border-b border-border text-xs text-ink-subtle">
                    <tr>
                      <th className="py-1.5 pr-2 font-medium">Type</th>
                      <th className="py-1.5 pr-2 font-medium">Amount</th>
                      <th className="py-1.5 font-medium">Status</th>
                    </tr>
                  </thead>
                  <tbody className="divide-y divide-border">
                    {paymentsState.records.map((record, index) => (
                      <tr key={`${record.type}-${record.created_at}-${index}`}>
                        <td className="py-2 pr-2 align-top">
                          <div className="font-medium text-ink">
                            {actionTypeLabel(record.type)}
                          </div>
                          <time
                            dateTime={record.created_at}
                            title={formatExactTimestamp(record.created_at)}
                            className="tabular-nums text-xs text-ink-subtle"
                          >
                            {formatFriendlyDate(record.created_at)}
                          </time>
                        </td>
                        <td className="tabular-nums py-2 pr-2 align-top text-ink">
                          {formatCents(record.amount_cents)}
                        </td>
                        <td className="py-2 align-top">
                          <StatusBadge tone={paymentStatusTone(record.status)}>
                            {paymentStatusLabel(record.status)}
                          </StatusBadge>
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              )
            ) : null}
          </div>
        )}
      </section>

      <section aria-label="Ledger" className="flex-1 bg-canvas px-4 py-4">
        <div className="flex items-center justify-between gap-2">
          <h2 className="text-sm font-semibold text-ink">Ledger</h2>
          <button
            type="button"
            onClick={onRefreshLedger}
            disabled={ledgerLoading}
            aria-label="Refresh ledger"
            className="shrink-0 rounded border border-border-strong bg-surface px-2.5 py-1 text-xs font-medium text-ink hover:bg-surface-muted disabled:cursor-not-allowed disabled:opacity-60"
          >
            {ledgerLoading ? "Refreshing…" : "Refresh"}
          </button>
        </div>

        {ledgerError ? (
          <div
            role="alert"
            className="mt-3 border-l-4 border-l-err bg-err-soft px-3 py-2.5 text-sm text-err"
          >
            {ledgerError}
          </div>
        ) : ledgerLoading && ledger.length === 0 ? (
          <p className="mt-3 text-sm text-ink-muted" aria-live="polite">
            Loading ledger…
          </p>
        ) : ledger.length === 0 ? (
          <p className="mt-3 text-sm text-ink-muted">No actions recorded in the ledger yet.</p>
        ) : (
          <div className="mt-3 space-y-3">
            <table className="w-full text-left text-sm">
              <thead className="border-b border-border text-xs text-ink-subtle">
                <tr>
                  <th className="py-1.5 pr-2 font-medium">Action</th>
                  <th className="py-1.5 pr-2 font-medium">Amount</th>
                  <th className="py-1.5 font-medium">State</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-border">
                {ledger.map((row) => {
                  const subject = ticketSubjects.get(row.ticket_id);
                  return (
                    <tr key={row.id}>
                      <td className="py-2 pr-2 align-top">
                        <button
                          type="button"
                          onClick={() => onOpenLedgerRun(row.run_id, row.ticket_id)}
                          aria-label={`Open ${actionTypeLabel(row.type)} for ${subject ?? "ticket"}`}
                          className="font-medium text-accent underline decoration-border-strong underline-offset-2 hover:text-accent-hover"
                        >
                          {actionTypeLabel(row.type)}
                        </button>
                        <div className="text-xs text-ink-subtle">
                          <span>{row.is_auto ? "Auto" : "Approval"}</span> ·{" "}
                          <time
                            dateTime={row.updated_at}
                            title={formatExactTimestamp(row.updated_at)}
                            className="tabular-nums"
                          >
                            {formatFriendlyDate(row.updated_at)}
                          </time>
                        </div>
                      </td>
                      <td className="tabular-nums py-2 pr-2 align-top text-ink">
                        {formatCents(row.amount_cents)}
                      </td>
                      <td className="py-2 align-top">
                        <StatusBadge tone={actionStatusTone(row.status)}>
                          {actionStatusLabel(row.status)}
                        </StatusBadge>
                      </td>
                    </tr>
                  );
                })}
              </tbody>
            </table>

            <details className="border-t border-border pt-2">
              <summary className="cursor-pointer text-xs font-medium text-ink-muted hover:text-ink">
                Technical details
              </summary>
              <ul className="mt-2 space-y-2 font-mono text-xs text-ink-muted">
                {ledger.map((row) => (
                  <li key={row.id} className="break-all">
                    <div>
                      <span className="text-ink-subtle">action:</span> {row.id}
                    </div>
                    <div>
                      <span className="text-ink-subtle">run:</span> {row.run_id}
                    </div>
                    {row.order_id ? (
                      <div>
                        <span className="text-ink-subtle">order:</span> {row.order_id}
                      </div>
                    ) : null}
                  </li>
                ))}
              </ul>
            </details>
          </div>
        )}
      </section>
    </aside>
  );
}
