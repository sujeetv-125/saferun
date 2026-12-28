import {
  DEMO_SCENARIOS,
  formatExactTimestamp,
  formatFriendlyDate,
  runStatusLabel,
  runStatusTone,
  ticketPreview,
} from "../labels";
import type { DemoScenario, Role, Ticket } from "../types";
import { StatusBadge } from "./StatusBadge";

interface TicketInboxProps {
  role: Role;
  tickets: Ticket[];
  ticketsLoading: boolean;
  selectedTicketId: string | null;
  scenarioBusy: DemoScenario | null;
  demoLimitReached: boolean;
  onRefresh: () => void;
  onCreateDemoTicket: (scenario: DemoScenario) => void;
  onSelectTicket: (ticket: Ticket) => void;
}

export function TicketInbox({
  role,
  tickets,
  ticketsLoading,
  selectedTicketId,
  scenarioBusy,
  demoLimitReached,
  onRefresh,
  onCreateDemoTicket,
  onSelectTicket,
}: TicketInboxProps) {
  return (
    <nav
      aria-label="Ticket inbox"
      className="flex min-h-0 flex-col bg-surface desk:h-full desk:flex-1 desk:overflow-hidden desk:border-r desk:border-border"
    >
      <div className="flex items-center justify-between gap-2 border-b border-border px-4 py-3">
        <h2 className="text-sm font-semibold text-ink">
          Tickets{" "}
          <span className="tabular-nums font-normal text-ink-subtle">
            ({tickets.length})
          </span>
        </h2>
        <button
          type="button"
          onClick={onRefresh}
          disabled={ticketsLoading}
          aria-label="Refresh tickets"
          className="rounded border border-border-strong bg-surface px-2.5 py-1 text-xs font-medium text-ink hover:bg-surface-muted disabled:cursor-not-allowed disabled:opacity-60"
        >
          {ticketsLoading ? "Refreshing…" : "Refresh"}
        </button>
      </div>

      {role === "visitor" ? (
        <div className="border-b border-border bg-canvas px-4 py-3">
          <div className="flex items-baseline justify-between gap-2">
            <h3 className="text-xs font-semibold text-ink">New demo ticket</h3>
            <span className="tabular-nums text-xs text-ink-subtle">
              {tickets.length} of 5 used
            </span>
          </div>
          <div className="mt-2 flex flex-col gap-1.5">
            {DEMO_SCENARIOS.map((scenario) => (
              <button
                key={scenario.id}
                type="button"
                onClick={() => onCreateDemoTicket(scenario.id)}
                disabled={scenarioBusy !== null || demoLimitReached}
                className="flex items-baseline justify-between gap-2 rounded border border-border-strong bg-surface px-2.5 py-1.5 text-left text-sm text-ink hover:border-accent hover:bg-accent-soft disabled:cursor-not-allowed disabled:opacity-55"
              >
                <span className="font-medium">
                  {scenarioBusy === scenario.id ? "Creating…" : scenario.shortTitle}
                </span>
                <span className="text-xs text-ink-muted">Create</span>
              </button>
            ))}
          </div>
          {demoLimitReached ? (
            <p className="mt-2 text-xs text-warn" role="status">
              Demo ticket limit reached (5 per session).
            </p>
          ) : null}
        </div>
      ) : null}

      <div className="min-h-0 flex-1 overflow-y-auto">
        {ticketsLoading && tickets.length === 0 ? (
          <p className="px-4 py-6 text-sm text-ink-muted" aria-live="polite">
            Loading tickets…
          </p>
        ) : tickets.length === 0 ? (
          <p className="px-4 py-6 text-sm text-ink-muted">
            {role === "visitor"
              ? "No demo tickets yet. Choose a scenario above to create one."
              : "No tickets yet. Run the seed script to load sample tickets."}
          </p>
        ) : (
          <ul className="divide-y divide-border">
            {tickets.map((ticket) => {
              const isSelected = ticket.id === selectedTicketId;
              const statusText = ticket.latest_run_status
                ? runStatusLabel(ticket.latest_run_status)
                : "Not started";
              return (
                <li key={ticket.id}>
                  <button
                    type="button"
                    onClick={() => onSelectTicket(ticket)}
                    aria-pressed={isSelected}
                    className={`block w-full border-l-3 px-4 py-3 text-left transition-colors ${
                      isSelected
                        ? "border-l-accent bg-accent-soft"
                        : "border-l-transparent bg-surface hover:bg-canvas"
                    }`}
                  >
                    <div className="flex items-start justify-between gap-2">
                      <span className="text-sm font-medium text-ink">
                        {ticket.subject}
                      </span>
                    </div>
                    <p className="mt-1 line-clamp-2 text-sm text-ink-muted">
                      {ticketPreview(ticket.body)}
                    </p>
                    <div className="mt-2 flex items-center justify-between gap-2">
                      <StatusBadge tone={runStatusTone(ticket.latest_run_status)}>
                        {statusText}
                      </StatusBadge>
                      <time
                        dateTime={ticket.created_at}
                        title={formatExactTimestamp(ticket.created_at)}
                        className="tabular-nums text-xs text-ink-subtle"
                      >
                        {formatFriendlyDate(ticket.created_at)}
                      </time>
                    </div>
                  </button>
                </li>
              );
            })}
          </ul>
        )}
      </div>
    </nav>
  );
}
