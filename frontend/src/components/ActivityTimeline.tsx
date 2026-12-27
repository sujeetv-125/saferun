import {
  formatExactTimestamp,
  formatFriendlyDate,
  runStatusLabel,
} from "../labels";
import { buildTimelineItems } from "../timeline";
import type { TimelineTone } from "../timeline";
import type { RunEvent } from "../types";
import { StatusBadge } from "./StatusBadge";

interface ActivityTimelineProps {
  events: RunEvent[];
  runStatus: string | null;
  crashArmed: boolean;
  crashFired: boolean;
  crashSkipped: boolean;
  isTerminal: boolean;
}

const DOT_CLASS: Readonly<Record<TimelineTone, string>> = {
  neutral: "bg-border-strong",
  ok: "bg-ok",
  warn: "bg-warn",
  err: "bg-err",
};

export function ActivityTimeline({
  events,
  runStatus,
  crashArmed,
  crashFired,
  crashSkipped,
  isTerminal,
}: ActivityTimelineProps) {
  const items = buildTimelineItems(events, runStatus);

  return (
    <div className="space-y-4">
      {crashSkipped ? (
        <div
          role="status"
          aria-live="polite"
          className="border-l-4 border-l-border-strong bg-neutral-bg px-3.5 py-2.5 text-sm text-neutral-ink"
        >
          <span className="font-semibold">Crash skipped (cooldown): </span>
          another demo crash fired within the last 60 seconds. The run continued normally.
        </div>
      ) : crashFired && !isTerminal ? (
        <div
          role="status"
          aria-live="polite"
          className="border-l-4 border-l-err bg-err-soft px-3.5 py-2.5 text-sm text-err"
        >
          <span className="font-semibold">Crash fired — Recovering: </span>
          the worker exited before saving the refund result. Recovering safely with the saved
          idempotency key…
        </div>
      ) : crashFired && isTerminal ? (
        <div
          role="status"
          aria-live="polite"
          className={`border-l-4 px-3.5 py-2.5 text-sm ${
            runStatus === "completed"
              ? "border-l-ok bg-ok-soft text-ok"
              : "border-l-err bg-err-soft text-err"
          }`}
        >
          <span className="font-semibold">
            {runStatus === "completed"
              ? "Crash fired and recovered: "
              : "Crash fired: "}
          </span>
          run finished as {runStatusLabel(runStatus ?? "")}.
        </div>
      ) : crashArmed ? (
        <div
          role="status"
          aria-live="polite"
          className="border-l-4 border-l-warn bg-warn-soft px-3.5 py-2.5 text-sm text-warn"
        >
          <span className="font-semibold">Crash armed: </span>
          approve this refund and the worker will stop after the payment service accepts it.
        </div>
      ) : null}

      {items.length === 0 ? (
        <p className="text-sm text-ink-muted" aria-live="polite">
          Waiting for activity…
        </p>
      ) : (
        <ol className="divide-y divide-border">
          {items.map((item) => {
            if (item.kind === "execution_pair") {
              const rowClass = item.isRecovery
                ? "border-l-4 border-l-ok bg-ok-soft px-3 py-2.5"
                : "py-2.5";
              const hoverTitle = `Started: ${formatExactTimestamp(item.startEvent.created_at)} | Finished: ${formatExactTimestamp(item.finishEvent.created_at)}`;
              return (
                <li key={item.key} className={`flex items-start gap-3 ${rowClass}`}>
                  <span
                    aria-hidden="true"
                    className={`mt-1.5 h-2 w-2 shrink-0 rounded-full ${DOT_CLASS[item.tone]}`}
                  />
                  <div className="min-w-0 flex-1">
                    <div className="flex flex-wrap items-center justify-between gap-2">
                      <p className="text-sm font-medium text-ink">{item.title}</p>
                      <StatusBadge tone={item.tone}>{item.badge}</StatusBadge>
                    </div>
                    <p className="mt-0.5 text-sm text-ink-muted">{item.detail}</p>
                    <time
                      dateTime={item.startEvent.created_at}
                      title={hoverTitle}
                      className="tabular-nums mt-0.5 block text-xs text-ink-subtle"
                    >
                      {formatFriendlyDate(item.startEvent.created_at)}
                    </time>
                  </div>
                </li>
              );
            }

            const rowClass = item.isCrash
              ? "border-l-4 border-l-err bg-err-soft px-3 py-2.5"
              : item.tone === "err"
                ? "border-l-4 border-l-err bg-err-soft/50 px-3 py-2.5"
                : item.isRecovery
                  ? "border-l-4 border-l-warn bg-warn-soft px-3 py-2.5"
                  : "py-2.5";

            return (
              <li key={item.key} className={`flex items-start gap-3 ${rowClass}`}>
                <span
                  aria-hidden="true"
                  className={`mt-1.5 h-2 w-2 shrink-0 rounded-full ${DOT_CLASS[item.tone]}`}
                />
                <div className="min-w-0 flex-1">
                  <div className="flex flex-wrap items-center justify-between gap-2">
                    <p
                      className={`text-sm ${
                        item.isCrash ? "font-semibold text-err" : "font-medium text-ink"
                      }`}
                    >
                      {item.title}
                    </p>
                    {item.badge ? (
                      <StatusBadge tone={item.tone}>{item.badge}</StatusBadge>
                    ) : null}
                  </div>
                  {item.detail ? (
                    <p className="mt-0.5 text-sm text-ink-muted">{item.detail}</p>
                  ) : null}
                  <time
                    dateTime={item.event.created_at}
                    title={formatExactTimestamp(item.event.created_at)}
                    className="tabular-nums mt-0.5 block text-xs text-ink-subtle"
                  >
                    {formatFriendlyDate(item.event.created_at)}
                  </time>
                </div>
              </li>
            );
          })}
        </ol>
      )}

      {events.length > 0 ? (
        <details className="border-t border-border pt-2">
          <summary className="cursor-pointer text-xs font-medium text-ink-muted hover:text-ink">
            Technical details
          </summary>
          <ul className="mt-2 space-y-1 font-mono text-xs text-ink-muted">
            {events.map((event) => (
              <li
                key={event.id}
                className="flex flex-wrap items-baseline justify-between gap-x-3 gap-y-0.5"
              >
                <span>
                  <span className="text-ink-subtle">#{event.id}</span> {event.type}
                </span>
                <span className="tabular-nums text-ink-subtle">{event.created_at}</span>
              </li>
            ))}
          </ul>
        </details>
      ) : null}
    </div>
  );
}
