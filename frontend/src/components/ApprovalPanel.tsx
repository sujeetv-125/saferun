import type { ReactNode } from "react";
import {
  actionTypeLabel,
  emailTemplateLabel,
  formatCents,
  formatOrderSummary,
} from "../labels";
import type { PendingApproval, RunAction, Ticket } from "../types";

interface ApprovalPanelProps {
  pending: PendingApproval;
  pendingAction: RunAction | null;
  selectedTicket: Ticket | null;
  busy: boolean;
  notice: string | null;
  crashControl?: ReactNode;
  onDecision: (pending: PendingApproval, decision: "approve" | "reject") => void;
}

const HANDLED_ARG_KEYS = new Set(["order_id", "amount_cents", "recipient", "template"]);

function inferActionType(pending: PendingApproval, pendingAction: RunAction | null): string {
  if (pendingAction) {
    return actionTypeLabel(pendingAction.type);
  }
  if (typeof pending.args.template === "string") {
    return "Email";
  }
  if (typeof pending.args.amount_cents === "number") {
    return "Refund";
  }
  if (typeof pending.args.order_id === "string") {
    return "Replacement";
  }
  return "Pending action";
}

function formatReadableValue(value: unknown): string {
  if (value === null || value === undefined) {
    return "—";
  }
  if (typeof value === "string" || typeof value === "number" || typeof value === "boolean") {
    return String(value);
  }
  return JSON.stringify(value);
}

export function ApprovalPanel({
  pending,
  pendingAction,
  selectedTicket,
  busy,
  notice,
  crashControl,
  onDecision,
}: ApprovalPanelProps) {
  const args = pending.args;
  const amountCents =
    typeof args.amount_cents === "number"
      ? args.amount_cents
      : (pendingAction?.amount_cents ?? null);

  const hasOrderId = typeof args.order_id === "string" && args.order_id.length > 0;
  let orderDisplay: { text: string; warn: boolean } | null = null;
  if (hasOrderId) {
    const orderId = args.order_id as string;
    if (selectedTicket?.order_product_name && selectedTicket.order_ref === orderId) {
      orderDisplay = { text: formatOrderSummary(selectedTicket), warn: false };
    } else if (selectedTicket?.order_ref && selectedTicket.order_ref !== orderId) {
      orderDisplay = {
        text: "Different order from this ticket (ID in technical details)",
        warn: true,
      };
    } else {
      orderDisplay = {
        text: "Order attached (ID in technical details)",
        warn: false,
      };
    }
  }

  const recipient =
    typeof args.recipient === "string" && args.recipient.length > 0
      ? args.recipient
      : null;

  const template =
    typeof args.template === "string" && args.template.length > 0
      ? emailTemplateLabel(args.template)
      : null;

  const extraEntries = Object.entries(args).filter(([key]) => !HANDLED_ARG_KEYS.has(key));

  return (
    <section
      aria-label="Approval needed"
      className="border-l-4 border-l-warn bg-warn-soft px-4 py-3"
    >
      <h3 className="text-base font-semibold text-ink">Approval needed</h3>
      <p className="mt-0.5 text-sm text-ink-muted">
        Review the exact saved action details before approving or rejecting.
      </p>

      <dl className="mt-2 divide-y divide-warn-border text-sm">
        <div className="flex flex-wrap justify-between gap-2 py-1.5">
          <dt className="text-ink-muted">Action</dt>
          <dd className="font-medium text-ink">{inferActionType(pending, pendingAction)}</dd>
        </div>
        {amountCents !== null ? (
          <div className="flex flex-wrap justify-between gap-2 py-1.5">
            <dt className="text-ink-muted">Amount</dt>
            <dd className="tabular-nums font-semibold text-ink">{formatCents(amountCents)}</dd>
          </div>
        ) : null}
        {orderDisplay ? (
          <div className="flex flex-wrap justify-between gap-2 py-1.5">
            <dt className="text-ink-muted">Order</dt>
            <dd className={`font-medium ${orderDisplay.warn ? "text-warn" : "text-ink"}`}>
              {orderDisplay.text}
            </dd>
          </div>
        ) : null}
        {recipient ? (
          <div className="flex flex-wrap justify-between gap-2 py-1.5">
            <dt className="text-ink-muted">Recipient</dt>
            <dd className="break-all font-medium text-ink">{recipient}</dd>
          </div>
        ) : null}
        {template ? (
          <div className="flex flex-wrap justify-between gap-2 py-1.5">
            <dt className="text-ink-muted">Template</dt>
            <dd className="font-medium text-ink">{template}</dd>
          </div>
        ) : null}
        {extraEntries.map(([key, value]) => (
          <div key={key} className="flex flex-wrap justify-between gap-2 py-1.5">
            <dt className="text-ink-muted capitalize">{key.replaceAll("_", " ")}</dt>
            <dd className="break-all font-medium text-ink">{formatReadableValue(value)}</dd>
          </div>
        ))}
      </dl>

      {notice ? (
        <div
          role="status"
          aria-live="polite"
          className="mt-2.5 border-l-2 border-l-warn bg-surface px-3 py-2 text-sm text-ink"
        >
          {notice}
        </div>
      ) : null}

      {crashControl ? <div className="mt-2.5">{crashControl}</div> : null}

      <div className="mt-3 flex flex-wrap gap-2.5">
        <button
          type="button"
          onClick={() => onDecision(pending, "approve")}
          disabled={busy}
          className="rounded bg-accent px-4 py-2 text-sm font-medium text-white hover:bg-accent-hover disabled:cursor-not-allowed disabled:opacity-60"
        >
          {busy ? "Sending…" : "Approve"}
        </button>
        <button
          type="button"
          onClick={() => onDecision(pending, "reject")}
          disabled={busy}
          className="rounded border border-err-border bg-surface px-4 py-2 text-sm font-medium text-err hover:bg-err-soft disabled:cursor-not-allowed disabled:opacity-60"
        >
          {busy ? "Sending…" : "Reject"}
        </button>
      </div>

      <details className="mt-3 border-t border-warn-border pt-2">
        <summary className="cursor-pointer text-xs font-medium text-ink-muted hover:text-ink">
          Technical details
        </summary>
        <dl className="mt-2 space-y-2 text-xs">
          <div>
            <dt className="text-ink-subtle">Action ID</dt>
            <dd className="mt-0.5 break-all font-mono text-ink">{pending.action_id}</dd>
          </div>
          <div>
            <dt className="text-ink-subtle">Args hash</dt>
            <dd className="mt-0.5 break-all font-mono text-ink">{pending.args_hash}</dd>
          </div>
          <div>
            <dt className="text-ink-subtle">Full saved args</dt>
            <dd className="mt-0.5 overflow-x-auto bg-surface p-2 font-mono text-ink">
              <pre className="whitespace-pre-wrap break-all">
                {JSON.stringify(pending.args, null, 2)}
              </pre>
            </dd>
          </div>
        </dl>
      </details>
    </section>
  );
}
