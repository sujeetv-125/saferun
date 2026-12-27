import type { DemoScenario } from "./types";

export const TERMINAL_RUN_STATUSES = new Set([
  "completed",
  "failed",
  "rejected",
]);

export const DEMO_SCENARIOS: ReadonlyArray<{
  id: DemoScenario;
  title: string;
  subtitle: string;
}> = [
  {
    id: "small_refund",
    title: "Small refund ($20.00)",
    subtitle: "Within auto limit — processes automatically",
  },
  {
    id: "large_refund",
    title: "Large refund ($90.00)",
    subtitle: "Over $50.00 limit — pauses for approval and supports crash demo",
  },
  {
    id: "replacement",
    title: "Replacement ($30.00)",
    subtitle: "Eligible order — sends mock replacement automatically",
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
  executing: "Executing",
  unknown: "Outcome unknown (will retry)",
  succeeded: "Succeeded",
  rejected: "Rejected",
  failed: "Failed",
};

const ACTION_TYPE_LABELS: Readonly<Record<string, string>> = {
  refund: "Refund",
  replacement: "Replacement",
  email: "Email",
};

const EVENT_TYPE_LABELS: Readonly<Record<string, string>> = {
  "plan.saved": "Agent proposed a plan and saved actions before execution",
  "plan.rejected": "Policy rejected the proposed action",
  "plan.no_action": "No action needed for this ticket",
  "plan.invalid_output": "Agent output was invalid — manual attention needed",
  "plan.llm_unavailable": "Model was temporarily unavailable — retrying",
  "plan.llm_rate_limited": "Model rate limit reached — retrying later",
  "plan.llm_failed": "Model attempts exhausted — manual attention needed",
  "plan.llm_auth_error": "Model authentication failed — manual attention needed",
  "plan.llm_blocked": "Model response blocked by safety filters",
  "action.saved": "Action committed to the ledger",
  "action.proposed": "Action proposed",
  "action.awaiting_approval": "Action saved and waiting for human approval",
  "action.approved": "Action approved",
  "action.rejected": "Action rejected by policy or reviewer",
  "action.executing": "Sending request to the payment service",
  "action.unknown": "Payment service outcome unknown — will retry safely",
  "action.succeeded": "Payment service confirmed success",
  "action.failed": "Action failed",
  "action.conflict_needs_attention":
    "Conflict or retry error detected — manual attention needed",
  "approval.approved": "Reviewer approved the exact saved action",
  "approval.rejected": "Reviewer rejected the exact saved action",
  "demo.crash_armed": "Crash demo armed — worker will exit after refund acceptance",
  "demo.crash_fired": "Crash demo fired — worker exited before saving the result",
  "demo.crash_skipped": "Crash demo skipped because the global cooldown is active",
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

export function formatTimestamp(iso: string): string {
  const parsed = new Date(iso);
  if (Number.isNaN(parsed.getTime())) {
    return iso;
  }
  return parsed.toLocaleString();
}
