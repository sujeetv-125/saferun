import { describe, expect, it } from "vitest";
import { buildPaymentSummary, buildTimelineItems } from "./timeline";
import type { RunEvent } from "./types";

describe("buildPaymentSummary", () => {
  it("returns null when no run is selected", () => {
    expect(
      buildPaymentSummary({
        hasSelectedRun: false,
        paymentsState: { kind: "idle" },
        hasCrashFired: false,
        runStatus: null,
      }),
    ).toBeNull();
  });

  it("claims nothing while loading or idle, even if crash event exists", () => {
    for (const kind of ["idle", "loading"] as const) {
      const summary = buildPaymentSummary({
        hasSelectedRun: true,
        paymentsState: { kind },
        hasCrashFired: true,
        runStatus: "completed",
      });
      expect(summary?.headline).toMatch(/loading/i);
      expect(summary?.recoveryNote).toBeNull();
      expect(summary?.headline).not.toMatch(/refund|email|0|recover/i);
    }
  });

  it("claims nothing when unavailable, even if crash event exists", () => {
    const summary = buildPaymentSummary({
      hasSelectedRun: true,
      paymentsState: { kind: "unavailable", message: "HTTP 503" },
      hasCrashFired: true,
      runStatus: "completed",
    });
    expect(summary?.headline).toMatch(/unavailable/i);
    expect(summary?.recoveryNote).toBeNull();
    expect(summary?.headline).not.toMatch(/0|no payments|refund|recover/i);
  });

  it("reports zero records accurately and never claims recovery without crash event", () => {
    const summary = buildPaymentSummary({
      hasSelectedRun: true,
      paymentsState: { kind: "ready", records: [] },
      hasCrashFired: false,
      runStatus: "completed",
    });
    expect(summary?.headline).toBe("0 records from the payment service yet.");
    expect(summary?.recoveryNote).toBeNull();
  });

  it("counts loaded records accurately without claiming recovery when no crash event exists", () => {
    const oneRefund = buildPaymentSummary({
      hasSelectedRun: true,
      paymentsState: {
        kind: "ready",
        records: [
          { type: "refund", amount_cents: 9000, status: "accepted", created_at: "2026-12-27T12:00:00Z" },
        ],
      },
      hasCrashFired: false,
      runStatus: "completed",
    });
    expect(oneRefund?.headline).toBe("1 refund recorded by the payment service.");
    expect(oneRefund?.recoveryNote).toBeNull();

    const refundAndEmail = buildPaymentSummary({
      hasSelectedRun: true,
      paymentsState: {
        kind: "ready",
        records: [
          { type: "refund", amount_cents: 2000, status: "accepted", created_at: "2026-12-27T12:00:00Z" },
          { type: "email", amount_cents: null, status: "sent", created_at: "2026-12-27T12:00:01Z" },
        ],
      },
      hasCrashFired: false,
      runStatus: "completed",
    });
    expect(refundAndEmail?.headline).toBe("1 refund and 1 email recorded by the payment service.");
    expect(refundAndEmail?.recoveryNote).toBeNull();

    const plural = buildPaymentSummary({
      hasSelectedRun: true,
      paymentsState: {
        kind: "ready",
        records: [
          { type: "refund", amount_cents: 2000, status: "accepted", created_at: "2026-12-27T12:00:00Z" },
          { type: "refund", amount_cents: 3000, status: "accepted", created_at: "2026-12-27T12:00:01Z" },
          { type: "replacement", amount_cents: null, status: "replaced", created_at: "2026-12-27T12:00:02Z" },
          { type: "email", amount_cents: null, status: "sent", created_at: "2026-12-27T12:00:03Z" },
        ],
      },
      hasCrashFired: false,
      runStatus: "completed",
    });
    expect(plural?.headline).toBe(
      "2 refunds, 1 replacement, and 1 email recorded by the payment service.",
    );
  });

  it("claims recovery only when demo.crash_fired exists and reflects run status", () => {
    const records = [
      { type: "refund", amount_cents: 9000, status: "accepted", created_at: "2026-12-27T12:00:00Z" },
    ];
    const inProgress = buildPaymentSummary({
      hasSelectedRun: true,
      paymentsState: { kind: "ready", records },
      hasCrashFired: true,
      runStatus: "running",
    });
    expect(inProgress?.recoveryNote).toMatch(/recovery in progress/i);

    const completed = buildPaymentSummary({
      hasSelectedRun: true,
      paymentsState: { kind: "ready", records },
      hasCrashFired: true,
      runStatus: "completed",
    });
    expect(completed?.recoveryNote).toBe("Recovered after worker crash.");

    const failed = buildPaymentSummary({
      hasSelectedRun: true,
      paymentsState: { kind: "ready", records },
      hasCrashFired: true,
      runStatus: "failed",
    });
    expect(failed?.recoveryNote).toBe("Worker crash occurred; run ended as failed.");
  });
});

describe("buildTimelineItems", () => {
  it("merges adjacent execution start/finish pairs without guessing outcome", () => {
    const events: RunEvent[] = [
      { id: 1, type: "plan.saved", created_at: "2026-12-27T12:00:00.000Z" },
      { id: 2, type: "action.execution_started", created_at: "2026-12-27T12:00:01.000Z" },
      { id: 3, type: "action.execution_finished", created_at: "2026-12-27T12:00:01.250Z" },
    ];
    const items = buildTimelineItems(events, "completed");
    expect(items).toHaveLength(2);
    expect(items[1]?.kind).toBe("execution_pair");
    if (items[1]?.kind === "execution_pair") {
      expect(items[1].title).toBe("Payment service request");
      expect(items[1].detail).toBe("Started and finished in 250 ms");
      expect(items[1].badge).toBe("Finished");
      expect(items[1].isRecovery).toBe(false);
    }
  });

  it("does not pair across a crash event and marks interrupted start and recovery retry", () => {
    const events: RunEvent[] = [
      { id: 1, type: "approval.approved", created_at: "2026-12-27T12:00:00.000Z" },
      { id: 2, type: "action.execution_started", created_at: "2026-12-27T12:00:01.000Z" },
      { id: 3, type: "demo.crash_fired", created_at: "2026-12-27T12:00:02.000Z" },
      { id: 4, type: "action.execution_started", created_at: "2026-12-27T12:00:24.000Z" },
      { id: 5, type: "action.execution_finished", created_at: "2026-12-27T12:00:25.200Z" },
    ];
    const items = buildTimelineItems(events, "completed");
    expect(items).toHaveLength(4);
    expect(items[1]?.kind).toBe("event");
    if (items[1]?.kind === "event") {
      expect(items[1].badge).toBe("Interrupted");
      expect(items[1].detail).toMatch(/Interrupted by worker crash/i);
    }
    expect(items[2]?.kind).toBe("event");
    if (items[2]?.kind === "event") {
      expect(items[2].isCrash).toBe(true);
      expect(items[2].title).toBe("Worker crashed");
    }
    expect(items[3]?.kind).toBe("execution_pair");
    if (items[3]?.kind === "execution_pair") {
      expect(items[3].isRecovery).toBe(true);
      expect(items[3].badge).toBe("Recovery");
      expect(items[3].detail).toBe("Started and finished in 1.2 s");
    }
  });

  it("never pairs non-adjacent or duplicate execution starts", () => {
    const events: RunEvent[] = [
      { id: 1, type: "action.execution_started", created_at: "2026-12-27T12:00:01.000Z" },
      { id: 2, type: "action.execution_started", created_at: "2026-12-27T12:00:05.000Z" },
      { id: 3, type: "action.execution_finished", created_at: "2026-12-27T12:00:05.300Z" },
    ];
    const items = buildTimelineItems(events, "completed");
    expect(items).toHaveLength(2);
    expect(items[0]?.kind).toBe("event");
    if (items[0]?.kind === "event") {
      expect(items[0].badge).toBe("Incomplete");
    }
    expect(items[1]?.kind).toBe("execution_pair");
  });
});
