import { render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import App from "./App";
import { CSRF_HEADER_NAME, CSRF_HEADER_VALUE } from "./api";
import type { Ticket } from "./types";

class StubEventSource {
  static CONNECTING = 0;
  static OPEN = 1;
  static CLOSED = 2;
  readyState = StubEventSource.OPEN;
  addEventListener() {}
  removeEventListener() {}
  close() {
    this.readyState = StubEventSource.CLOSED;
  }
}

function jsonResponse(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { "Content-Type": "application/json" },
  });
}

describe("Part A layout and crash control placement", () => {
  beforeEach(() => {
    vi.stubGlobal("EventSource", StubEventSource);
  });

  afterEach(() => {
    vi.unstubAllGlobals();
    vi.restoreAllMocks();
  });

  it("places crash control directly above Approve/Reject for visitors and allows approving without arming", async () => {
    const user = userEvent.setup();
    const ticket: Ticket = {
      id: "t-vis-90",
      customer_id: "c-vis",
      subject: "Refund request for Noise-Cancelling Headphones",
      body: "My headphones arrived defective. Please refund $90.00.",
      order_ref: "ord-vis-90",
      order_product_name: "Noise-Cancelling Headphones",
      order_price_cents: 9000,
      order_delivered_at: "2026-12-24T12:00:00Z",
      owner_subject: "visitor:1",
      created_at: "2026-12-27T12:00:00Z",
      latest_run_id: "r-vis-90",
      latest_run_status: "waiting_approval",
    };
    const postedDecisions: Array<{ args_hash: string; decision: string }> = [];
    let crashCalls = 0;

    vi.stubGlobal(
      "fetch",
      vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
        const url = String(input);
        const method = init?.method ?? "GET";
        if (url === "/auth/me") {
          return jsonResponse({ subject: "visitor:1", role: "visitor" });
        }
        if (url === "/tickets") {
          return jsonResponse([ticket]);
        }
        if (url === "/ledger") {
          return jsonResponse([]);
        }
        if (url === "/runs/r-vis-90") {
          return jsonResponse({
            id: "r-vis-90",
            ticket_id: "t-vis-90",
            status: "waiting_approval",
            created_at: "2026-12-27T12:00:00Z",
            updated_at: "2026-12-27T12:00:01Z",
            events: [
              { id: 1, type: "action.saved", created_at: "2026-12-27T12:00:00Z" },
              { id: 2, type: "plan.saved", created_at: "2026-12-27T12:00:01Z" },
            ],
            actions: [
              {
                id: "act-vis-90",
                type: "refund",
                amount_cents: 9000,
                status: "awaiting_approval",
                created_at: "2026-12-27T12:00:00Z",
                updated_at: "2026-12-27T12:00:01Z",
              },
            ],
            pending_approval: {
              action_id: "act-vis-90",
              args_hash: "hash-vis-90",
              args: { order_id: "ord-vis-90", amount_cents: 9000 },
            },
          });
        }
        if (url === "/runs/r-vis-90/payments") {
          return jsonResponse([]);
        }
        if (url === "/runs/r-vis-90/crash" && method === "POST") {
          crashCalls += 1;
          return jsonResponse({ run_id: "r-vis-90", status: "waiting_approval", armed: true }, 202);
        }
        if (url === "/actions/act-vis-90/decision" && method === "POST") {
          expect(new Headers(init?.headers).get(CSRF_HEADER_NAME)).toBe(CSRF_HEADER_VALUE);
          postedDecisions.push(JSON.parse(String(init?.body)) as { args_hash: string; decision: string });
          return jsonResponse({ run_id: "r-vis-90", status: "queued" }, 200);
        }
        throw new Error(`Unexpected fetch: ${method} ${url}`);
      }),
    );

    render(<App />);
    await user.click(await screen.findByRole("button", { name: /Noise-Cancelling Headphones/ }));

    const approval = await screen.findByRole("region", { name: "Approval needed" });
    const crashBtn = within(approval).getByRole("button", { name: "Arm crash demo" });
    const approveBtn = within(approval).getByRole("button", { name: "Approve" });
    const rejectBtn = within(approval).getByRole("button", { name: "Reject" });

    // Crash button precedes Approve and Reject in document order inside Approval needed.
    expect(crashBtn.compareDocumentPosition(approveBtn) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
    expect(crashBtn.compareDocumentPosition(rejectBtn) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();

    // Main grid clamps desktop row height and panes stretch independently.
    const main = screen.getByRole("main");
    expect(main.className).toContain("desk:grid-rows-[minmax(0,1fr)]");
    expect(screen.getByRole("navigation", { name: "Ticket inbox" }).className).toContain("desk:h-full");
    expect(screen.getByRole("region", { name: "Ticket details" }).className).toContain("desk:h-full");
    expect(screen.getByRole("complementary", { name: "Payments and ledger" }).className).toContain("desk:h-full");

    // Approving without arming works with zero crash calls.
    await user.click(approveBtn);
    await waitFor(() => expect(postedDecisions).toHaveLength(1));
    expect(postedDecisions[0]).toEqual({ args_hash: "hash-vis-90", decision: "approve" });
    expect(crashCalls).toBe(0);
  });

  it("does not render crash control for operators on waiting_approval runs", async () => {
    const user = userEvent.setup();
    const ticket: Ticket = {
      id: "t-op-90",
      customer_id: "c-op",
      subject: "Desk Lamp refund",
      body: "Please refund $50.01.",
      order_ref: "ord-op-90",
      order_product_name: "Desk Lamp",
      order_price_cents: 5001,
      order_delivered_at: "2026-12-24T12:00:00Z",
      owner_subject: null,
      created_at: "2026-12-27T12:00:00Z",
      latest_run_id: "r-op-90",
      latest_run_status: "waiting_approval",
    };

    vi.stubGlobal(
      "fetch",
      vi.fn(async (input: RequestInfo | URL) => {
        const url = String(input);
        if (url === "/auth/me") {
          return jsonResponse({ subject: "operator", role: "operator" });
        }
        if (url === "/tickets") {
          return jsonResponse([ticket]);
        }
        if (url === "/ledger") {
          return jsonResponse([]);
        }
        if (url === "/runs/r-op-90") {
          return jsonResponse({
            id: "r-op-90",
            ticket_id: "t-op-90",
            status: "waiting_approval",
            created_at: "2026-12-27T12:00:00Z",
            updated_at: "2026-12-27T12:00:01Z",
            events: [],
            actions: [],
            pending_approval: {
              action_id: "act-op-90",
              args_hash: "hash-op-90",
              args: { order_id: "ord-op-90", amount_cents: 5001 },
            },
          });
        }
        if (url === "/runs/r-op-90/payments") {
          return jsonResponse([]);
        }
        throw new Error(`Unexpected fetch: ${url}`);
      }),
    );

    render(<App />);
    await user.click(await screen.findByRole("button", { name: /Desk Lamp refund/ }));
    await screen.findByRole("region", { name: "Approval needed" });
    expect(screen.queryByRole("button", { name: "Arm crash demo" })).not.toBeInTheDocument();
  });
});
