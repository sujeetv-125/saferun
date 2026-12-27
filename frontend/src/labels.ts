import type { DemoScenario, Ticket } from "./types";

export const TERMINAL_RUN_STATUSES = new Set([
  "completed",
  "failed",
  "rejected",
]);

export const DEMO_SCENARIOS: ReadonlyArray<{
  id: DemoScenario;
  title: string;
  shortTitle: string;
  subtitle: string;
}> = [
  {
    id: "small_refund",
    title: "Small refund ($20.00)",
    shortTitle: "Small refund · $20.00",
    subtitle: "Processes automatically",
  },
  {
    id: "large_refund",
    title: "Large refund ($90.00)",
    shortTitle: "Large refund · $90.00",
    subtitle: "Pauses for approval; supports crash demo",
  },
  {
    id: "replacement",
    title: "Replacement ($30.00)",
    shortTitle: "Replacement · $30.00",
    subtitle: "Ships automatically",
  },
];

const RUN_STATUS_LABELS: Readonly<Record<string, string>> = {
  queued: "Queued",
  running: "Running",
  waiting_approval: "Waiting for approval",
  completed: "Completed",
  failed: "Failed",
  rejected: "Rejected",
};

const ACTION_STATUS_LABELS: Readonly<Record<string, string>> = {
  proposed: "Proposed",
  awaiting_approval: "Awaiting approval",
  approved: "Approved",
  executing: "In progress",
  unknown: "Outcome unknown (retrying)",
  succeeded: "Succeeded",
  rejected: "Rejected",
  failed: "Failed",
};

const ACTION_TYPE_LABELS: Readonly<Record<string, string>> = {
  refund: "Refund",
  replacement: "Replacement",
  email: "Email",
};

const PAYMENT_STATUS_LABELS: Readonly<Record<string, string>> = {
  succeeded: "Recorded",
  accepted: "Accepted",
  completed: "Completed",
  sent: "Sent",
  refunded: "Refunded",
  replaced: "Replaced",
  failed: "Failed",
  pending: "Pending",
};

const EMAIL_TEMPLATE_LABELS: Readonly<Record<string, string>> = {
  refund_issued: "Refund issued",
  replacement_sent: "Replacement sent",
  request_rejected: "Request rejected",
};

const EVENT_TYPE_LABELS: Readonly<Record<string, string>> = {
  "plan.saved": "Agent proposed a plan and saved actions before acting",
  "plan.rejected": "Policy rejected the proposed action",
  "plan.no_action": "No action needed for this ticket",
  "plan.invalid_output": "Agent returned an unusable response — needs review",
  "plan.llm_unavailable": "Model temporarily unavailable — will retry",
  "plan.llm_rate_limited": "Model rate limit reached — will retry later",
  "plan.llm_failed": "Model retries exhausted — needs review",
  "plan.llm_auth_error": "Model sign-in failed — needs review",
  "plan.llm_blocked": "Model response blocked by safety filters",
  "action.saved": "Saved action to the ledger",
  "action.proposed": "Action proposed",
  "action.awaiting_approval": "Paused for human approval",
  "action.approved": "Action approved",
  "action.rejected": "Action rejected by policy or reviewer",
  "action.executing": "Sending request to the payment service",
  "action.execution_started": "Started request to the payment service",
  "action.execution_finished": "Finished request to the payment service",
  "action.unknown": "Outcome unknown — will retry safely with the same key",
  "action.succeeded": "Payment service confirmed success",
  "action.failed": "Action failed",
  "action.conflict_needs_attention": "Conflict during payment retry — needs review",
  "approval.approved": "Reviewer approved the saved action",
  "approval.rejected": "Reviewer rejected the saved action",
  "demo.crash_armed": "Crash demo armed — worker will stop after payment acceptance",
  "demo.crash_fired": "Worker crashed after the payment service accepted the refund and before saving the result",
  "demo.crash_skipped": "Crash skipped because another demo crash ran within the last 60 seconds",
  "run.failed": "Run ended with an error",
};

export function runStatusLabel(status: string): string {
  return RUN_STATUS_LABELS[status] ?? status;
}

export function actionStatusLabel(status: string): string {
  return ACTION_STATUS_LABELS[status] ?? status;
}

export function actionTypeLabel(type: string): string {
  return ACTION_TYPE_LABELS[type] ?? type;
}

export function paymentStatusLabel(status: string): string {
  const known = PAYMENT_STATUS_LABELS[status];
  if (known) {
    return known;
  }
  const cleaned = status.replaceAll("_", " ");
  return cleaned.length > 0 ? cleaned[0]!.toUpperCase() + cleaned.slice(1) : status;
}

export function emailTemplateLabel(template: string): string {
  return EMAIL_TEMPLATE_LABELS[template] ?? template.replaceAll("_", " ");
}

export function eventTypeLabel(type: string): string {
  return EVENT_TYPE_LABELS[type] ?? type.replaceAll(".", " · ").replaceAll("_", " ");
}

export function formatCents(cents: number | null | undefined): string {
  if (cents === null || cents === undefined) {
    return "—";
  }
  const negative = cents < 0;
  const abs = Math.abs(Math.trunc(cents));
  const dollars = Math.floor(abs / 100);
  const remainder = String(abs % 100).padStart(2, "0");
  return `${negative ? "-" : ""}$${dollars}.${remainder}`;
}

export function formatExactTimestamp(iso: string): string {
  const parsed = new Date(iso);
  if (Number.isNaN(parsed.getTime())) {
    return iso;
  }
  return `${parsed.toLocaleString(undefined, {
    dateStyle: "medium",
    timeStyle: "medium",
  })} (${parsed.toISOString()})`;
}

export function formatFriendlyDay(iso: string, now: Date = new Date()): string {
  const parsed = new Date(iso);
  if (Number.isNaN(parsed.getTime())) {
    return iso;
  }
  const sameYear = parsed.getFullYear() === now.getFullYear();
  return parsed.toLocaleDateString(undefined, {
    month: "short",
    day: "numeric",
    ...(sameYear ? {} : { year: "numeric" }),
  });
}

export function formatFriendlyDate(iso: string, now: Date = new Date()): string {
  const parsed = new Date(iso);
  if (Number.isNaN(parsed.getTime())) {
    return iso;
  }
  const timePart = parsed.toLocaleTimeString(undefined, {
    hour: "numeric",
    minute: "2-digit",
  });
  const startOfToday = new Date(now.getFullYear(), now.getMonth(), now.getDate()).getTime();
  const startOfDate = new Date(parsed.getFullYear(), parsed.getMonth(), parsed.getDate()).getTime();
  const diffDays = Math.round((startOfToday - startOfDate) / 86_400_000);

  if (diffDays === 0) {
    return `Today, ${timePart}`;
  }
  if (diffDays === 1) {
    return `Yesterday, ${timePart}`;
  }
  return `${formatFriendlyDay(iso, now)}, ${timePart}`;
}

export function formatDuration(startIso: string, endIso: string): string | null {
  const startMs = new Date(startIso).getTime();
  const endMs = new Date(endIso).getTime();
  if (Number.isNaN(startMs) || Number.isNaN(endMs) || endMs < startMs) {
    return null;
  }
  const elapsed = endMs - startMs;
  if (elapsed < 1000) {
    return `${elapsed} ms`;
  }
  if (elapsed < 60_000) {
    const seconds = (elapsed / 1000).toFixed(1).replace(/\.0$/, "");
    return `${seconds} s`;
  }
  const minutes = Math.floor(elapsed / 60_000);
  const remSeconds = Math.round((elapsed % 60_000) / 1000);
  return `${minutes}m ${remSeconds}s`;
}

export function formatOrderSummary(ticket: Ticket, now: Date = new Date()): string {
  if (ticket.order_product_name) {
    const parts: string[] = [ticket.order_product_name];
    if (ticket.order_price_cents !== null && ticket.order_price_cents !== undefined) {
      parts.push(formatCents(ticket.order_price_cents));
    }
    if (ticket.order_delivered_at) {
      parts.push(`Delivered ${formatFriendlyDay(ticket.order_delivered_at, now)}`);
    } else {
      parts.push("Not yet delivered");
    }
    return parts.join(" · ");
  }
  if (ticket.order_ref) {
    if (ticket.order_product_name === undefined) {
      return "Order attached (ID in technical details)";
    }
    return "No matching order for this customer";
  }
  return "No order linked";
}

export type BadgeTone = "neutral" | "ok" | "warn" | "err";

export function runStatusTone(status: string | null): BadgeTone {
  switch (status) {
    case "completed":
      return "ok";
    case "waiting_approval":
      return "warn";
    case "failed":
    case "rejected":
      return "err";
    default:
      return "neutral";
  }
}

export function actionStatusTone(status: string): BadgeTone {
  switch (status) {
    case "succeeded":
    case "approved":
      return "ok";
    case "awaiting_approval":
    case "unknown":
    case "executing":
      return "warn";
    case "failed":
    case "rejected":
      return "err";
    default:
      return "neutral";
  }
}

export function paymentStatusTone(status: string): BadgeTone {
  switch (status) {
    case "succeeded":
    case "accepted":
    case "completed":
    case "sent":
    case "refunded":
    case "replaced":
      return "ok";
    case "pending":
      return "warn";
    case "failed":
      return "err";
    default:
      return "neutral";
  }
}

export function ticketPreview(body: string, maxLength = 96): string {
  const normalized = body.replace(/\s+/g, " ").trim();
  if (normalized.length <= maxLength) {
    return normalized;
  }
  return `${normalized.slice(0, maxLength - 1).trimEnd()}…`;
}
