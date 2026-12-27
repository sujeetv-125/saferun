import type { VisitorGuideState } from "../timeline";
import { StatusBadge } from "./StatusBadge";

interface VisitorGuideProps {
  guide: VisitorGuideState;
  onDismiss: () => void;
}

export function VisitorGuide({ guide, onDismiss }: VisitorGuideProps) {
  const activeStep = guide.steps.find((step) => step.current) ?? null;

  return (
    <section
      aria-label="Demo guide"
      className="border-b border-border bg-surface px-4 py-2.5"
    >
      <div className="flex items-start justify-between gap-3">
        <div className="flex min-w-0 flex-1 flex-wrap items-center gap-x-5 gap-y-1.5">
          <ol className="flex flex-wrap items-center gap-x-4 gap-y-1.5">
            {guide.steps.map((step, index) => (
              <li
                key={step.id}
                aria-current={step.current ? "step" : undefined}
                className="flex items-center gap-2 text-sm"
              >
                <span
                  className={`tabular-nums text-xs font-semibold ${
                    step.done
                      ? "text-ok"
                      : step.current
                        ? "text-accent"
                        : "text-ink-subtle"
                  }`}
                >
                  {index + 1}.
                </span>
                <span
                  className={
                    step.done
                      ? "text-ink-muted line-through"
                      : step.current
                        ? "font-semibold text-ink"
                        : "text-ink-muted"
                  }
                >
                  {step.label}
                </span>
                <StatusBadge
                  tone={step.done ? "ok" : step.current ? "neutral" : "neutral"}
                >
                  {step.done ? "Done" : step.current ? "Current" : "Pending"}
                </StatusBadge>
              </li>
            ))}
          </ol>

          <p className="text-xs text-ink-muted" aria-live="polite">
            {guide.allDone
              ? "All three steps complete."
              : activeStep
                ? activeStep.hint
                : null}
          </p>
        </div>

        <button
          type="button"
          onClick={onDismiss}
          aria-label="Dismiss guide"
          className="shrink-0 rounded border border-border-strong bg-surface px-2.5 py-1 text-xs font-medium text-ink-muted hover:bg-surface-muted hover:text-ink"
        >
          Dismiss
        </button>
      </div>
    </section>
  );
}
