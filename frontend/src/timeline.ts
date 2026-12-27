import {
  TERMINAL_RUN_STATUSES,
  eventTypeLabel,
  formatDuration,
  runStatusLabel,
} from "./labels";
import type { LedgerAction, PaymentsState, RunEvent, Ticket } from "./types";

export type TimelineTone = "neutral" | "ok" | "warn" | "err";

export type TimelineItem =
  | {
      kind: "execution_pair";
      key: string;
      startEvent: RunEvent;
      finishEvent: RunEvent;
      title: string;
      detail: string;
      badge: string;
      tone: TimelineTone;
      isRecovery: boolean;
    }
  | {
      kind: "event";
      key: string;
      event: RunEvent;
      title: string;
      detail: string | null;
      badge: string | null;
      tone: TimelineTone;
      isCrash: boolean;
      isRecovery: boolean;
    };

function eventToneAndBadge(eventType: string): { tone: TimelineTone; badge: string | null } {
  if (eventType === "demo.crash_fired") {
    return { tone: "err", badge: "Crash" };
  }
  if (eventType === "demo.crash_armed") {
    return { tone: "warn", badge: "Armed" };
  }
  if (eventType === "demo.crash_skipped") {
    return { tone: "neutral", badge: "Skipped" };
  }
  if (eventType === "approval.approved" || eventType === "action.approved") {
    return { tone: "ok", badge: "Approved" };
  }
  if (eventType === "action.succeeded") {
    return { tone: "ok", badge: "Succeeded" };
  }
  if (
    eventType === "approval.rejected" ||
    eventType === "action.rejected" ||
    eventType === "plan.rejected"
  ) {
    return { tone: "err", badge: "Rejected" };
  }
  if (
    eventType === "run.failed" ||
    eventType === "action.failed" ||
    eventType === "action.conflict_needs_attention" ||
    eventType === "plan.invalid_output" ||
    eventType === "plan.llm_failed" ||
    eventType === "plan.llm_auth_error" ||
    eventType === "plan.llm_blocked"
  ) {
    return { tone: "err", badge: "Needs attention" };
  }
  if (
    eventType === "action.unknown" ||
    eventType === "action.awaiting_approval" ||
    eventType === "plan.llm_unavailable" ||
    eventType === "plan.llm_rate_limited"
  ) {
    return { tone: "warn", badge: "Waiting" };
  }
  return { tone: "neutral", badge: null };
}

/**
 * Merges each adjacent action.execution_started + action.execution_finished pair
 * into one row without guessing across intervening events, action types, or outcomes.
 */
export function buildTimelineItems(
  events: ReadonlyArray<RunEvent>,
  runStatus: string | null = null,
): TimelineItem[] {
  const items: TimelineItem[] = [];
  let seenCrashFired = false;
  const isActiveRun = runStatus !== null && !TERMINAL_RUN_STATUSES.has(runStatus);

  for (let i = 0; i < events.length; ) {
    const current = events[i]!;
    const next = events[i + 1];

    if (
      current.type === "action.execution_started" &&
      next?.type === "action.execution_finished"
    ) {
      const duration = formatDuration(current.created_at, next.created_at);
      items.push({
        kind: "execution_pair",
        key: `pair-${current.id}-${next.id}`,
        startEvent: current,
        finishEvent: next,
        title: seenCrashFired
          ? "Recovery retry: payment service request"
          : "Payment service request",
        detail: duration ? `Started and finished in ${duration}` : "Started and finished",
        badge: seenCrashFired ? "Recovery" : "Finished",
        tone: seenCrashFired ? "ok" : "neutral",
        isRecovery: seenCrashFired,
      });
      i += 2;
      continue;
    }

    if (current.type === "action.execution_started") {
      const interruptedByCrash = next?.type === "demo.crash_fired";
      const isLastActive = i === events.length - 1 && isActiveRun;
      items.push({
        kind: "event",
        key: `evt-${current.id}`,
        event: current,
        title: seenCrashFired
          ? "Recovery retry started"
          : "Started request to the payment service",
        detail: interruptedByCrash
          ? "Interrupted by worker crash before the result was saved"
          : isLastActive
            ? "Waiting for finish event"
            : "No finish event recorded",
        badge: interruptedByCrash ? "Interrupted" : isLastActive ? "In progress" : "Incomplete",
        tone: interruptedByCrash ? "err" : "warn",
        isCrash: false,
        isRecovery: seenCrashFired,
      });
      i += 1;
      continue;
    }

    if (current.type === "demo.crash_fired") {
      seenCrashFired = true;
      items.push({
        kind: "event",
        key: `evt-${current.id}`,
        event: current,
        title: "Worker crashed",
        detail:
          "Stopped after the payment service accepted the refund and before saving the result",
        badge: "Crash",
        tone: "err",
        isCrash: true,
        isRecovery: false,
      });
      i += 1;
      continue;
    }

    const { tone, badge } = eventToneAndBadge(current.type);
    items.push({
      kind: "event",
      key: `evt-${current.id}`,
      event: current,
      title: eventTypeLabel(current.type),
      detail: null,
      badge,
      tone,
      isCrash: false,
      isRecovery: false,
    });
    i += 1;
  }

  return items;
}

export interface PaymentSummary {
  headline: string;
  recoveryNote: string | null;
  tone: TimelineTone;
}

function pluralizeType(type: string, count: number): string {
  if (type === "refund") {
    return `${count} ${count === 1 ? "refund" : "refunds"}`;
  }
  if (type === "replacement") {
    return `${count} ${count === 1 ? "replacement" : "replacements"}`;
  }
  if (type === "email") {
    return `${count} ${count === 1 ? "email" : "emails"}`;
  }
  const clean = type.replaceAll("_", " ");
  return `${count} ${count === 1 ? clean : `${clean}s`}`;
}

function joinList(parts: string[]): string {
  if (parts.length === 1) {
    return parts[0]!;
  }
  if (parts.length === 2) {
    return `${parts[0]} and ${parts[1]}`;
  }
  return `${parts.slice(0, -1).join(", ")}, and ${parts[parts.length - 1]}`;
}

/**
 * Builds the payment summary line strictly from loaded payment data.
 * Claims recovery only when the real demo.crash_fired event exists.
 */
export function buildPaymentSummary({
  hasSelectedRun,
  paymentsState,
  hasCrashFired,
  runStatus,
}: {
  hasSelectedRun: boolean;
  paymentsState: PaymentsState;
  hasCrashFired: boolean;
  runStatus: string | null;
}): PaymentSummary | null {
  if (!hasSelectedRun) {
    return null;
  }
  if (paymentsState.kind === "idle" || paymentsState.kind === "loading") {
    return {
      headline: "Loading payment service records…",
      recoveryNote: null,
      tone: "neutral",
    };
  }
  if (paymentsState.kind === "unavailable") {
    return {
      headline: "Payment service unavailable — cannot verify recorded payments.",
      recoveryNote: null,
      tone: "warn",
    };
  }

  const counts = new Map<string, number>();
  for (const record of paymentsState.records) {
    counts.set(record.type, (counts.get(record.type) ?? 0) + 1);
  }

  const orderedTypes = ["refund", "replacement", "email"];
  const parts: string[] = [];
  for (const type of orderedTypes) {
    const count = counts.get(type);
    if (count) {
      parts.push(pluralizeType(type, count));
      counts.delete(type);
    }
  }
  for (const [type, count] of counts.entries()) {
    parts.push(pluralizeType(type, count));
  }

  const headline =
    parts.length === 0
      ? "0 records from the payment service yet."
      : `${joinList(parts)} recorded by the payment service.`;

  let recoveryNote: string | null = null;
  let tone: TimelineTone = "neutral";

  if (hasCrashFired) {
    if (runStatus && TERMINAL_RUN_STATUSES.has(runStatus)) {
      if (runStatus === "completed") {
        recoveryNote = "Recovered after worker crash.";
        tone = "ok";
      } else {
        recoveryNote = `Worker crash occurred; run ended as ${runStatusLabel(runStatus).toLowerCase()}.`;
        tone = "err";
      }
    } else {
      recoveryNote = "Worker crash recorded — recovery in progress.";
      tone = "warn";
    }
  }

  return { headline, recoveryNote, tone };
}

export interface GuideStep {
  id: "create" | "crash" | "approve";
  label: string;
  done: boolean;
  current: boolean;
  hint: string;
}

export interface VisitorGuideState {
  steps: GuideStep[];
  allDone: boolean;
}

export function isLargeRefundTicket(ticket: Ticket): boolean {
  if (ticket.order_price_cents !== null && ticket.order_price_cents !== undefined) {
    return ticket.order_price_cents > 5000;
  }
  return ticket.subject === "Refund request for Noise-Cancelling Headphones";
}

export function computeVisitorGuideState({
  tickets,
  selectedTicket,
  events,
  ledger,
  crashEventConfirmed = false,
}: {
  tickets: ReadonlyArray<Ticket>;
  selectedTicket: Ticket | null;
  events: ReadonlyArray<RunEvent>;
  ledger: ReadonlyArray<LedgerAction>;
  crashEventConfirmed?: boolean;
}): VisitorGuideState {
  const largeTicket =
    tickets.find((t) => isLargeRefundTicket(t)) ??
    tickets.find((t) => t.latest_run_status === "waiting_approval") ??
    null;

  const step1Done = largeTicket !== null;
  const step2Done =
    crashEventConfirmed ||
    events.some(
      (e) =>
        e.type === "demo.crash_armed" ||
        e.type === "demo.crash_fired" ||
        e.type === "demo.crash_skipped",
    );
  const step3Done =
    events.some((e) => e.type === "approval.approved") ||
    ledger.some(
      (a) =>
        !a.is_auto &&
        a.type === "refund" &&
        (a.status === "approved" ||
          a.status === "executing" ||
          a.status === "unknown" ||
          a.status === "succeeded"),
    );

  let step2Hint = "When the run pauses for approval, click Arm crash demo.";
  if (largeTicket && !largeTicket.latest_run_id) {
    step2Hint = "Open the large refund ticket and start the run.";
  } else if (
    largeTicket &&
    largeTicket.latest_run_status !== "waiting_approval" &&
    selectedTicket?.id !== largeTicket.id
  ) {
    step2Hint = "Select the large refund ticket to watch its run.";
  } else if (
    selectedTicket &&
    (selectedTicket.latest_run_status === "queued" ||
      selectedTicket.latest_run_status === "running")
  ) {
    step2Hint = "Waiting for the agent to pause for approval.";
  }

  const raw: Array<Omit<GuideStep, "current">> = [
    {
      id: "create",
      label: "Create a large refund",
      done: step1Done,
      hint: "Choose Large refund ($90.00) in the ticket list.",
    },
    {
      id: "crash",
      label: "Press crash",
      done: step2Done,
      hint: step2Hint,
    },
    {
      id: "approve",
      label: "Approve",
      done: step3Done,
      hint: "Review the saved refund details and click Approve.",
    },
  ];

  const firstPendingIndex = raw.findIndex((step) => !step.done);
  const steps: GuideStep[] = raw.map((step, index) => ({
    ...step,
    current: index === firstPendingIndex,
  }));

  return {
    steps,
    allDone: firstPendingIndex === -1,
  };
}
