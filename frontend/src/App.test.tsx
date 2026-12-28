import { act, render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import App from "./App";
import { CSRF_HEADER_NAME, CSRF_HEADER_VALUE } from "./api";
import type { LedgerAction, RunDetail, Ticket } from "./types";

type Listener = (event: MessageEvent<string> | Event) => void;

class MockEventSource {
  static CONNECTING = 0;
  static OPEN = 1;
  static CLOSED = 2;
  static instances: MockEventSource[] = [];

  readonly url: string;
  readonly withCredentials: boolean;
  readyState: number = MockEventSource.CONNECTING;
  closed = false;
  private listeners = new Map<string, Set<Listener>>();

  constructor(url: string, init?: EventSourceInit) {
    this.url = url;
    this.withCredentials = Boolean(init?.withCredentials);
    MockEventSource.instances.push(this);
  }

  addEventListener(type: string, listener: EventListenerOrEventListenerObject) {
    const fn = listener as Listener;
    const set = this.listeners.get(type) ?? new Set<Listener>();
    set.add(fn);
    this.listeners.set(type, set);
  }

  removeEventListener(type: string, listener: EventListenerOrEventListenerObject) {
    const fn = listener as Listener;
    this.listeners.get(type)?.delete(fn);
  }

  close() {
    this.closed = true;
    this.readyState = MockEventSource.CLOSED;
  }

  emitOpen() {
    this.readyState = MockEventSource.OPEN;
    for (const fn of this.listeners.get("open") ?? []) {
      fn(new Event("open"));
    }
  }

  emit(type: string, data: unknown, lastEventId = "") {
    const evt = new MessageEvent<string>(type, {
      data: JSON.stringify(data),
      lastEventId,
    });
    for (const fn of this.listeners.get(type) ?? []) {
      fn(evt);
    }
  }

  emitError(nextReadyState: number) {
    this.readyState = nextReadyState;
    for (const fn of this.listeners.get("error") ?? []) {
      fn(new Event("error"));
    }
  }
}

function jsonResponse(body: unknown, status = 200, headers: Record<string, string> = {}): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: {
      "Content-Type": "application/json",
      ...headers,
    },
  });
}

function getHeader(init: RequestInit | undefined, name: string): string | null {
  if (!init?.headers) {
    return null;
  }
  return new Headers(init.headers).get(name);
}

describe("SafeRun frontend", () => {
  beforeEach(() => {
    MockEventSource.instances = [];
    vi.stubGlobal("EventSource", MockEventSource);
    window.localStorage.clear();
    window.sessionStorage.clear();
  });

  afterEach(() => {
    vi.unstubAllGlobals();
    vi.restoreAllMocks();
  });

  it("explains when demo mode is off and sends CSRF header on POSTs without web storage", async () => {
    const user = userEvent.setup();
    const fetchMock = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input);
      const method = init?.method ?? "GET";
      if (method === "POST") {
        expect(getHeader(init, CSRF_HEADER_NAME)).toBe(CSRF_HEADER_VALUE);
      }
      if (url === "/auth/me" && method === "GET") {
        return jsonResponse({ detail: "Authentication required" }, 401);
      }
      if (url === "/auth/demo" && method === "POST") {
        return jsonResponse({ detail: "Not found" }, 404);
      }
      if (url === "/auth/login" && method === "POST") {
        return jsonResponse({ subject: "operator", role: "operator" }, 200);
      }
      if (url === "/tickets" && method === "GET") {
        return jsonResponse([], 200);
      }
      if (url === "/ledger" && method === "GET") {
        return jsonResponse([], 200);
      }
      throw new Error(`Unexpected fetch: ${method} ${url}`);
    });
    vi.stubGlobal("fetch", fetchMock);

    render(<App />);
    await user.click(await screen.findByRole("button", { name: "Try the demo" }));

    expect(
      await screen.findByText(/Demo mode is currently off on this server/i),
    ).toBeInTheDocument();

    await user.type(screen.getByLabelText("Password"), "secret-passphrase-123");
    await user.click(screen.getByRole("button", { name: "Sign in" }));

    expect(await screen.findByText("operator")).toBeInTheDocument();
    expect(window.localStorage.length).toBe(0);
    expect(window.sessionStorage.length).toBe(0);
    expect(screen.queryByRole("heading", { name: "New demo ticket" })).not.toBeInTheDocument();
  });

  it("renders readable 429 (with Retry-After), 503, and 409 messages with no POST retry", async () => {
    const user = userEvent.setup();
    let loginCalls = 0;
    const responses = [
      jsonResponse({ detail: "Too many requests. Please try again later." }, 429, {
        "Retry-After": "42",
      }),
      jsonResponse({ detail: "Rate limit store down" }, 503),
      jsonResponse({ detail: "Resource modified" }, 409),
    ];
    const fetchMock = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input);
      if (url === "/auth/me") {
        return jsonResponse({ detail: "Authentication required" }, 401);
      }
      if (url === "/auth/login") {
        expect(getHeader(init, CSRF_HEADER_NAME)).toBe(CSRF_HEADER_VALUE);
        const resp = responses[loginCalls++];
        if (!resp) {
          throw new Error("Unexpected extra POST retry");
        }
        return resp;
      }
      throw new Error(`Unexpected fetch: ${url}`);
    });
    vi.stubGlobal("fetch", fetchMock);

    render(<App />);
    const passwordInput = await screen.findByLabelText("Password");
    const submitBtn = screen.getByRole("button", { name: "Sign in" });

    await user.type(passwordInput, "pw-attempt-1");
    await user.click(submitBtn);
    expect(await screen.findByRole("alert")).toHaveTextContent(/Retry after 42 s/i);
    expect(loginCalls).toBe(1);

    await user.type(passwordInput, "pw-attempt-2");
    await user.click(submitBtn);
    expect(await screen.findByRole("alert")).toHaveTextContent(/Service temporarily unavailable/i);
    expect(loginCalls).toBe(2);

    await user.type(passwordInput, "pw-attempt-3");
    await user.click(submitBtn);
    expect(await screen.findByRole("alert")).toHaveTextContent(/Conflict/i);
    expect(loginCalls).toBe(3);
  });

  it("escapes hostile ticket text as plain text", async () => {
    const xssTicket: Ticket = {
      id: "ticket-xss",
      customer_id: "cust-1",
      subject: `<script>alert("xss-subject")</script>`,
      body: `<img src=x onerror="window.__xss=1" /> Please refund $20`,
      order_ref: `<b>order-1</b>`,
      owner_subject: "visitor:1",
      created_at: "2026-12-27T12:00:00Z",
      latest_run_id: null,
      latest_run_status: null,
    };
    const fetchMock = vi.fn(async (input: RequestInfo | URL) => {
      const url = String(input);
      if (url === "/auth/me") {
        return jsonResponse({ subject: "visitor:1", role: "visitor" });
      }
      if (url === "/tickets") {
        return jsonResponse([xssTicket]);
      }
      if (url === "/ledger") {
        return jsonResponse([]);
      }
      throw new Error(`Unexpected fetch: ${url}`);
    });
    vi.stubGlobal("fetch", fetchMock);

    const user = userEvent.setup();
    const { container } = render(<App />);

    const inbox = await screen.findByRole("navigation", { name: "Ticket inbox" });
    const subjectEl = await within(inbox).findByText(xssTicket.subject);
    await user.click(subjectEl);

    const detail = screen.getByRole("region", { name: "Ticket details" });
    expect(within(detail).getByText(xssTicket.subject)).toBeInTheDocument();
    expect(within(detail).getByText(xssTicket.body)).toBeInTheDocument();
    const messageSection = within(detail).getByRole("region", { name: "Customer message" });
    await user.click(within(messageSection).getByText("Technical details"));
    expect(within(messageSection).getByText(xssTicket.order_ref!)).toBeVisible();
    expect(container.querySelector("script")).toBeNull();
    expect(container.querySelector("img")).toBeNull();
    expect(container.querySelector("b")).toBeNull();
  });

  it("deduplicates SSE events by id, closes on end, refetches run, and resets on run switch", async () => {
    const user = userEvent.setup();
    const tickets: Ticket[] = [
      {
        id: "t-1",
        customer_id: "c-1",
        subject: "First ticket",
        body: "Refund $20",
        order_ref: "o-1",
        owner_subject: "visitor:1",
        created_at: "2026-12-27T12:00:00Z",
        latest_run_id: "r-1",
        latest_run_status: "running",
      },
      {
        id: "t-2",
        customer_id: "c-2",
        subject: "Second ticket",
        body: "Replacement",
        order_ref: "o-2",
        owner_subject: "visitor:1",
        created_at: "2026-12-27T12:01:00Z",
        latest_run_id: "r-2",
        latest_run_status: "queued",
      },
    ];
    let run1Fetches = 0;
    const run1Detail: RunDetail = {
      id: "r-1",
      ticket_id: "t-1",
      status: "running",
      created_at: "2026-12-27T12:00:00Z",
      updated_at: "2026-12-27T12:00:00Z",
      events: [{ id: 1, type: "plan.saved", created_at: "2026-12-27T12:00:01Z" }],
      actions: [],
      pending_approval: null,
    };
    const run2Detail: RunDetail = {
      id: "r-2",
      ticket_id: "t-2",
      status: "queued",
      created_at: "2026-12-27T12:01:00Z",
      updated_at: "2026-12-27T12:01:00Z",
      events: [],
      actions: [],
      pending_approval: null,
    };

    const fetchMock = vi.fn(async (input: RequestInfo | URL) => {
      const url = String(input);
      if (url === "/auth/me") {
        return jsonResponse({ subject: "visitor:1", role: "visitor" });
      }
      if (url === "/tickets") {
        return jsonResponse(tickets);
      }
      if (url === "/ledger") {
        return jsonResponse([]);
      }
      if (url === "/runs/r-1") {
        run1Fetches += 1;
        return jsonResponse(
          run1Fetches >= 3 ? { ...run1Detail, status: "completed" } : run1Detail,
        );
      }
      if (url === "/runs/r-1/payments" || url === "/runs/r-2/payments") {
        return jsonResponse([]);
      }
      if (url === "/runs/r-2") {
        return jsonResponse(run2Detail);
      }
      throw new Error(`Unexpected fetch: ${url}`);
    });
    vi.stubGlobal("fetch", fetchMock);

    render(<App />);
    await user.click(await screen.findByRole("button", { name: /First ticket/ }));

    await waitFor(() => expect(MockEventSource.instances).toHaveLength(1));
    const es1 = MockEventSource.instances[0]!;
    expect(es1.url).toBe("/runs/r-1/events");
    expect(es1.withCredentials).toBe(true);

    act(() => {
      es1.emitOpen();
      es1.emit("run_event", { id: 1, type: "plan.saved", created_at: "2026-12-27T12:00:01Z" }, "1");
      es1.emit("run_event", { id: 2, type: "action.executing", created_at: "2026-12-27T12:00:02Z" }, "2");
      es1.emit("run_event", { id: 2, type: "action.executing", created_at: "2026-12-27T12:00:02Z" }, "2");
    });

    const activity = screen.getByRole("region", { name: "Agent activity" });
    await waitFor(() => {
      expect(within(activity).getAllByText("#2")).toHaveLength(1);
    });
    expect(within(activity).getAllByText("#1")).toHaveLength(1);
    expect(run1Fetches).toBeGreaterThanOrEqual(2);

    act(() => {
      es1.emit("end", { status: "completed" });
    });
    expect(es1.closed).toBe(true);
    expect(await screen.findByText("Stream ended")).toBeInTheDocument();

    await user.click(screen.getByRole("button", { name: /Second ticket/ }));
    await waitFor(() => expect(MockEventSource.instances).toHaveLength(2));
    const es2 = MockEventSource.instances[1]!;
    expect(es2.url).toBe("/runs/r-2/events");
    expect(within(screen.getByRole("region", { name: "Agent activity" })).queryByText("#2")).not.toBeInTheDocument();
  });

  it("shows reconnecting on temporary drop and clear 429/404/401 messages with retry on closed stream", async () => {
    const user = userEvent.setup();
    const ticket: Ticket = {
      id: "t-err",
      customer_id: "c-1",
      subject: "Error stream ticket",
      body: "Body",
      order_ref: "o-1",
      owner_subject: "visitor:1",
      created_at: "2026-12-27T12:00:00Z",
      latest_run_id: "r-err",
      latest_run_status: "running",
    };

    const probeStatuses: Array<{ status: number; retryAfter?: string }> = [
      { status: 429, retryAfter: "5" },
      { status: 404 },
      { status: 401 },
    ];
    let probeIndex = 0;

    const fetchMock = vi.fn(async (input: RequestInfo | URL) => {
      const url = String(input);
      if (url === "/auth/me") {
        return jsonResponse({ subject: "visitor:1", role: "visitor" });
      }
      if (url === "/tickets") {
        return jsonResponse([ticket]);
      }
      if (url === "/ledger") {
        return jsonResponse([]);
      }
      if (url === "/runs/r-err") {
        return jsonResponse({
          id: "r-err",
          ticket_id: "t-err",
          status: "running",
          created_at: "2026-12-27T12:00:00Z",
          updated_at: "2026-12-27T12:00:00Z",
          events: [],
          actions: [],
          pending_approval: null,
        });
      }
      if (url === "/runs/r-err/payments") {
        return jsonResponse([]);
      }
      if (url === "/runs/r-err/events") {
        const next = probeStatuses[probeIndex++] ?? { status: 503 };
        return jsonResponse(
          { detail: `error ${next.status}` },
          next.status,
          next.retryAfter ? { "Retry-After": next.retryAfter } : {},
        );
      }
      throw new Error(`Unexpected fetch: ${url}`);
    });
    vi.stubGlobal("fetch", fetchMock);

    render(<App />);
    await user.click(await screen.findByRole("button", { name: /Error stream ticket/ }));
    await waitFor(() => expect(MockEventSource.instances).toHaveLength(1));
    const es1 = MockEventSource.instances[0]!;

    act(() => {
      es1.emitError(MockEventSource.CONNECTING);
    });
    expect(await screen.findByRole("status")).toHaveTextContent(/reconnecting/i);
    expect(es1.closed).toBe(false);

    act(() => {
      es1.emitError(MockEventSource.CLOSED);
    });
    expect(await screen.findByText(/429/)).toHaveTextContent(/Retry after 5 s/i);
    await user.click(screen.getByRole("button", { name: "Retry" }));
    await waitFor(() => expect(MockEventSource.instances).toHaveLength(2));

    act(() => {
      MockEventSource.instances[1]!.emitError(MockEventSource.CLOSED);
    });
    expect(await screen.findByText(/404/)).toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: "Retry" }));
    await waitFor(() => expect(MockEventSource.instances).toHaveLength(3));

    act(() => {
      MockEventSource.instances[2]!.emitError(MockEventSource.CLOSED);
    });
    expect(await screen.findByRole("button", { name: "Sign in" })).toBeInTheDocument();
    expect(screen.getByRole("alert")).toHaveTextContent(/expired/i);
  });

  it("approval sends exact displayed args_hash, disables while sending, and reloads on 409 requiring a new click", async () => {
    const user = userEvent.setup();
    const ticket: Ticket = {
      id: "t-app",
      customer_id: "c-1",
      subject: "Large refund",
      body: "Please refund $90.00",
      order_ref: "ord-90",
      owner_subject: "visitor:1",
      created_at: "2026-12-27T12:00:00Z",
      latest_run_id: "r-app",
      latest_run_status: "waiting_approval",
    };
    const firstHash = "hash-displayed-v1";
    const reloadedHash = "hash-reloaded-v2";
    let currentHash = firstHash;
    let resolveFirstPost: ((resp: Response) => void) | null = null;
    const sentBodies: Array<{ args_hash: string; decision: string }> = [];

    const fetchMock = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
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
      if (url === "/runs/r-app") {
        return jsonResponse({
          id: "r-app",
          ticket_id: "t-app",
          status: "waiting_approval",
          created_at: "2026-12-27T12:00:00Z",
          updated_at: "2026-12-27T12:00:00Z",
          events: [],
          actions: [
            {
              id: "act-90",
              type: "refund",
              amount_cents: 9000,
              status: "awaiting_approval",
              created_at: "2026-12-27T12:00:00Z",
              updated_at: "2026-12-27T12:00:00Z",
            },
          ],
          pending_approval: {
            action_id: "act-90",
            args_hash: currentHash,
            args: { order_id: "ord-90", amount_cents: 9000 },
          },
        });
      }
      if (url === "/runs/r-app/payments") {
        return jsonResponse([]);
      }
      if (url === "/actions/act-90/decision" && method === "POST") {
        expect(getHeader(init, CSRF_HEADER_NAME)).toBe(CSRF_HEADER_VALUE);
        const body = JSON.parse(String(init?.body)) as { args_hash: string; decision: string };
        sentBodies.push(body);
        if (sentBodies.length === 1) {
          currentHash = reloadedHash;
          return new Promise<Response>((resolve) => {
            resolveFirstPost = resolve;
          });
        }
        return jsonResponse({ run_id: "r-app", status: "queued" }, 200);
      }
      throw new Error(`Unexpected fetch: ${method} ${url}`);
    });
    vi.stubGlobal("fetch", fetchMock);

    render(<App />);
    const inbox = await screen.findByRole("navigation", { name: "Ticket inbox" });
    await user.click(await within(inbox).findByText("Large refund"));
    const approvalRegion = await screen.findByRole("region", { name: "Approval needed" });
    expect(within(approvalRegion).getByText("$90.00")).toBeInTheDocument();
    // Hash is kept inside closed Technical details by default and visible when opened.
    const hashEl = within(approvalRegion).getByText(firstHash);
    expect(hashEl).not.toBeVisible();
    await user.click(within(approvalRegion).getByText("Technical details"));
    expect(hashEl).toBeVisible();

    const approveBtn = within(approvalRegion).getByRole("button", { name: "Approve" });
    const rejectBtn = within(approvalRegion).getByRole("button", { name: "Reject" });
    await user.click(approveBtn);

    // Buttons are disabled while sending.
    await waitFor(() => {
      expect(approveBtn).toBeDisabled();
      expect(rejectBtn).toBeDisabled();
    });
    expect(sentBodies).toEqual([{ args_hash: firstHash, decision: "approve" }]);

    // Respond with 409; UI must reload and require a new click (never auto-retry).
    act(() => {
      resolveFirstPost?.(jsonResponse({ detail: "Action hash mismatch" }, 409));
    });
    expect(await within(approvalRegion).findByText(reloadedHash)).toBeVisible();
    expect(within(approvalRegion).getByRole("status")).toHaveTextContent(/Conflict/i);
    expect(sentBodies).toHaveLength(1);

    // Second explicit click sends the newly displayed hash.
    await user.click(within(approvalRegion).getByRole("button", { name: "Approve" }));
    await waitFor(() => expect(sentBodies).toHaveLength(2));
    expect(sentBodies[1]).toEqual({ args_hash: reloadedHash, decision: "approve" });
  });

  it("shows unavailable (never no payments) when GET /runs/{id}/payments returns 503", async () => {
    const user = userEvent.setup();
    const ticket: Ticket = {
      id: "t-pay",
      customer_id: "c-1",
      subject: "Payments down ticket",
      body: "Body",
      order_ref: "ord-1",
      owner_subject: "visitor:1",
      created_at: "2026-12-27T12:00:00Z",
      latest_run_id: "r-pay",
      latest_run_status: "completed",
    };
    const ledgerRows: LedgerAction[] = [
      {
        id: "led-1",
        run_id: "r-pay",
        ticket_id: "t-pay",
        type: "refund",
        order_id: "ord-1",
        amount_cents: 2000,
        is_auto: true,
        status: "succeeded",
        created_at: "2026-12-27T12:00:00Z",
        updated_at: "2026-12-27T12:00:05Z",
      },
    ];
    let paymentsStatus = 503;

    const fetchMock = vi.fn(async (input: RequestInfo | URL) => {
      const url = String(input);
      if (url === "/auth/me") {
        return jsonResponse({ subject: "visitor:1", role: "visitor" });
      }
      if (url === "/tickets") {
        return jsonResponse([ticket]);
      }
      if (url === "/ledger") {
        return jsonResponse(ledgerRows);
      }
      if (url === "/runs/r-pay") {
        return jsonResponse({
          id: "r-pay",
          ticket_id: "t-pay",
          status: "completed",
          created_at: "2026-12-27T12:00:00Z",
          updated_at: "2026-12-27T12:00:05Z",
          events: [],
          actions: [],
          pending_approval: null,
        });
      }
      if (url === "/runs/r-pay/payments") {
        if (paymentsStatus === 503) {
          return jsonResponse({ detail: "Payment service unavailable" }, 503);
        }
        return jsonResponse([], 200);
      }
      throw new Error(`Unexpected fetch: ${url}`);
    });
    vi.stubGlobal("fetch", fetchMock);

    render(<App />);
    // Ledger table renders visible action row.
    expect(await screen.findByText("Auto")).toBeInTheDocument();

    const inbox = screen.getByRole("navigation", { name: "Ticket inbox" });
    await user.click(within(inbox).getByText("Payments down ticket"));
    expect(await screen.findByRole("alert")).toHaveTextContent(/Payment service unavailable/i);
    expect(screen.queryByText(/No payments recorded/i)).not.toBeInTheDocument();
    expect(screen.queryByText(/0 records/i)).not.toBeInTheDocument();

    // When service recovers and returns 200 [], only then show "No payments recorded".
    paymentsStatus = 200;
    await user.click(screen.getByRole("button", { name: "Refresh payments" }));
    expect(await screen.findByText(/No payments recorded for this run yet/i)).toBeInTheDocument();
    expect(screen.getByText("0 records from the payment service yet.")).toBeInTheDocument();
  });

  it("renders crash demo states strictly from real events (armed, fired/recovering, skipped)", async () => {
    const user = userEvent.setup();
    const ticket: Ticket = {
      id: "t-crash",
      customer_id: "c-1",
      subject: "Crash demo ticket",
      body: "Refund $90",
      order_ref: "ord-90",
      owner_subject: "visitor:1",
      created_at: "2026-12-27T12:00:00Z",
      latest_run_id: "r-crash",
      latest_run_status: "waiting_approval",
    };
    let armed = false;

    const fetchMock = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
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
      if (url === "/runs/r-crash" && method === "GET") {
        return jsonResponse({
          id: "r-crash",
          ticket_id: "t-crash",
          status: "waiting_approval",
          created_at: "2026-12-27T12:00:00Z",
          updated_at: "2026-12-27T12:00:00Z",
          events: armed
            ? [{ id: 10, type: "demo.crash_armed", created_at: "2026-12-27T12:00:02Z" }]
            : [],
          actions: [],
          pending_approval: null,
        });
      }
      if (url === "/runs/r-crash/payments") {
        return jsonResponse([]);
      }
      if (url === "/runs/r-crash/crash" && method === "POST") {
        expect(getHeader(init, CSRF_HEADER_NAME)).toBe(CSRF_HEADER_VALUE);
        armed = true;
        return jsonResponse({ run_id: "r-crash", status: "waiting_approval", armed: true }, 202);
      }
      throw new Error(`Unexpected fetch: ${method} ${url}`);
    });
    vi.stubGlobal("fetch", fetchMock);

    render(<App />);
    await user.click(await screen.findByRole("button", { name: /Crash demo ticket/ }));
    await user.click(await screen.findByRole("button", { name: "Arm crash demo" }));
    expect(await screen.findByText(/Crash armed:/i)).toBeInTheDocument();

    const es = MockEventSource.instances[0]!;
    act(() => {
      es.emit("status", { status: "running" });
      es.emit("run_event", { id: 11, type: "demo.crash_fired", created_at: "2026-12-27T12:00:05Z" }, "11");
    });
    expect(await screen.findByText(/Crash fired.*Recovering/i)).toBeInTheDocument();

    act(() => {
      es.emit("run_event", { id: 12, type: "demo.crash_skipped", created_at: "2026-12-27T12:00:06Z" }, "12");
    });
    expect(await screen.findByText(/Crash skipped \(cooldown\)/i)).toBeInTheDocument();
  });

  it("shows readable order details instead of order UUIDs and keeps recipient visible in approval", async () => {
    const user = userEvent.setup();
    const orderUuid = "20000000-0000-4000-8000-000000000099";
    const ticket: Ticket = {
      id: "30000000-0000-4000-8000-000000000099",
      customer_id: "10000000-0000-4000-8000-000000000099",
      subject: "Refund request for Noise-Cancelling Headphones",
      body: "Defective headphones.",
      order_ref: orderUuid,
      order_product_name: "Noise-Cancelling Headphones",
      order_price_cents: 9000,
      order_delivered_at: "2026-12-24T12:00:00Z",
      owner_subject: "visitor:1",
      created_at: "2026-12-27T12:00:00Z",
      latest_run_id: "40000000-0000-4000-8000-000000000099",
      latest_run_status: "waiting_approval",
    };

    const fetchMock = vi.fn(async (input: RequestInfo | URL) => {
      const url = String(input);
      if (url === "/auth/me") {
        return jsonResponse({ subject: "visitor:1", role: "visitor" });
      }
      if (url === "/tickets") {
        return jsonResponse([ticket]);
      }
      if (url === "/ledger") {
        return jsonResponse([]);
      }
      if (url === `/runs/${ticket.latest_run_id}`) {
        return jsonResponse({
          id: ticket.latest_run_id,
          ticket_id: ticket.id,
          status: "waiting_approval",
          created_at: "2026-12-27T12:00:00Z",
          updated_at: "2026-12-27T12:00:00Z",
          events: [],
          actions: [
            {
              id: "act-ord",
              type: "refund",
              amount_cents: 9000,
              status: "awaiting_approval",
              created_at: "2026-12-27T12:00:00Z",
              updated_at: "2026-12-27T12:00:00Z",
            },
          ],
          pending_approval: {
            action_id: "act-ord",
            args_hash: "sha256-test-hash",
            args: {
              order_id: orderUuid,
              amount_cents: 9000,
              recipient: "demo-customer@example.com",
            },
          },
        });
      }
      if (url === `/runs/${ticket.latest_run_id}/payments`) {
        return jsonResponse([]);
      }
      throw new Error(`Unexpected fetch: ${url}`);
    });
    vi.stubGlobal("fetch", fetchMock);

    render(<App />);
    await user.click(await screen.findByRole("button", { name: /Noise-Cancelling Headphones/ }));

    const messageRegion = await screen.findByRole("region", { name: "Customer message" });
    expect(within(messageRegion).getByText(/Noise-Cancelling Headphones · \$90\.00 · Delivered/)).toBeVisible();
    expect(within(messageRegion).getByText(orderUuid)).not.toBeVisible();

    const approvalRegion = screen.getByRole("region", { name: "Approval needed" });
    expect(within(approvalRegion).getByText(/Noise-Cancelling Headphones · \$90\.00 · Delivered/)).toBeVisible();
    expect(within(approvalRegion).getByText("demo-customer@example.com")).toBeVisible();
    expect(within(approvalRegion).getByText("sha256-test-hash")).not.toBeVisible();

    // Back button returns to inbox state (clears open ticket).
    await user.click(screen.getByRole("button", { name: "Back to tickets" }));
    expect(screen.queryByRole("region", { name: "Customer message" })).not.toBeInTheDocument();
  });

  it("shows truthful payment summary across loading, unavailable, zero, and loaded states", async () => {
    const user = userEvent.setup();
    const ticket: Ticket = {
      id: "t-sum",
      customer_id: "c-1",
      subject: "Summary check ticket",
      body: "Please refund $90.00",
      order_ref: null,
      owner_subject: "visitor:1",
      created_at: "2026-12-27T12:00:00Z",
      latest_run_id: "r-sum",
      latest_run_status: "completed",
    };
    let resolvePayments: ((resp: Response) => void) | null = null;
    let callCount = 0;

    const fetchMock = vi.fn(async (input: RequestInfo | URL) => {
      const url = String(input);
      if (url === "/auth/me") {
        return jsonResponse({ subject: "visitor:1", role: "visitor" });
      }
      if (url === "/tickets") {
        return jsonResponse([ticket]);
      }
      if (url === "/ledger") {
        return jsonResponse([]);
      }
      if (url === "/runs/r-sum") {
        return jsonResponse({
          id: "r-sum",
          ticket_id: "t-sum",
          status: "completed",
          created_at: "2026-12-27T12:00:00Z",
          updated_at: "2026-12-27T12:00:10Z",
          events: [{ id: 1, type: "plan.saved", created_at: "2026-12-27T12:00:01Z" }],
          actions: [],
          pending_approval: null,
        });
      }
      if (url === "/runs/r-sum/payments") {
        callCount += 1;
        if (callCount === 1) {
          return new Promise<Response>((resolve) => {
            resolvePayments = resolve;
          });
        }
        if (callCount === 2) {
          return jsonResponse({ detail: "Payment service unavailable" }, 503);
        }
        if (callCount === 3) {
          return jsonResponse([], 200);
        }
        return jsonResponse(
          [{ type: "refund", amount_cents: 9000, status: "accepted", created_at: "2026-12-27T12:00:05Z" }],
          200,
        );
      }
      throw new Error(`Unexpected fetch: ${url}`);
    });
    vi.stubGlobal("fetch", fetchMock);

    render(<App />);
    await user.click(await screen.findByRole("button", { name: /Summary check ticket/ }));

    const paymentRegion = screen.getByRole("region", { name: "What the payment service recorded" });
    expect(within(paymentRegion).getByText("Loading payment service records…")).toBeInTheDocument();

    act(() => {
      resolvePayments?.(jsonResponse({ detail: "temp" }, 503));
    });
    expect(
      await within(paymentRegion).findByText(
        "Payment service unavailable — cannot verify recorded payments.",
      ),
    ).toBeInTheDocument();
    expect(within(paymentRegion).queryByText(/refund recorded/i)).not.toBeInTheDocument();

    await user.click(within(paymentRegion).getByRole("button", { name: "Refresh payments" }));
    expect(
      await within(paymentRegion).findByText(
        "Payment service unavailable — cannot verify recorded payments.",
      ),
    ).toBeInTheDocument();

    await user.click(within(paymentRegion).getByRole("button", { name: "Refresh payments" }));
    expect(
      await within(paymentRegion).findByText("0 records from the payment service yet."),
    ).toBeInTheDocument();

    await user.click(within(paymentRegion).getByRole("button", { name: "Refresh payments" }));
    expect(
      await within(paymentRegion).findByText("1 refund recorded by the payment service."),
    ).toBeInTheDocument();
    expect(within(paymentRegion).queryByText(/recovered/i)).not.toBeInTheDocument();
  });

  it("advances the three-step visitor guide from real state and allows dismissal", async () => {
    const user = userEvent.setup();
    const createdTicket: Ticket = {
      id: "t-guide",
      customer_id: "c-guide",
      subject: "Refund request for Noise-Cancelling Headphones",
      body: "My headphones arrived defective. Please refund $90.00.",
      order_ref: "ord-guide",
      order_product_name: "Noise-Cancelling Headphones",
      order_price_cents: 9000,
      order_delivered_at: "2026-12-24T12:00:00Z",
      owner_subject: "visitor:1",
      created_at: "2026-12-27T12:00:00Z",
      latest_run_id: null,
      latest_run_status: null,
    };
    let ticketsState: Ticket[] = [];
    let runEvents: Array<{ id: number; type: string; created_at: string }> = [];
    let runStatus = "waiting_approval";

    const fetchMock = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input);
      const method = init?.method ?? "GET";
      if (url === "/auth/me") {
        return jsonResponse({ subject: "visitor:1", role: "visitor" });
      }
      if (url === "/tickets" && method === "GET") {
        return jsonResponse(ticketsState);
      }
      if (url === "/ledger" && method === "GET") {
        return jsonResponse([]);
      }
      if (url === "/demo/tickets" && method === "POST") {
        ticketsState = [createdTicket];
        return jsonResponse({ ticket_id: createdTicket.id }, 201);
      }
      if (url === `/tickets/${createdTicket.id}/runs` && method === "POST") {
        ticketsState = [
          { ...createdTicket, latest_run_id: "r-guide", latest_run_status: "waiting_approval" },
        ];
        return jsonResponse({ run_id: "r-guide", status: "waiting_approval" }, 202);
      }
      if (url === "/runs/r-guide" && method === "GET") {
        return jsonResponse({
          id: "r-guide",
          ticket_id: createdTicket.id,
          status: runStatus,
          created_at: "2026-12-27T12:00:00Z",
          updated_at: "2026-12-27T12:00:01Z",
          events: runEvents,
          actions: [
            {
              id: "act-guide",
              type: "refund",
              amount_cents: 9000,
              status: runStatus === "waiting_approval" ? "awaiting_approval" : "approved",
              created_at: "2026-12-27T12:00:00Z",
              updated_at: "2026-12-27T12:00:01Z",
            },
          ],
          pending_approval:
            runStatus === "waiting_approval"
              ? {
                  action_id: "act-guide",
                  args_hash: "hash-guide",
                  args: { order_id: "ord-guide", amount_cents: 9000 },
                }
              : null,
        });
      }
      if (url === "/runs/r-guide/payments" && method === "GET") {
        return jsonResponse([]);
      }
      if (url === "/runs/r-guide/crash" && method === "POST") {
        runEvents = [
          { id: 1, type: "demo.crash_armed", created_at: "2026-12-27T12:00:02Z" },
        ];
        return jsonResponse({ run_id: "r-guide", status: "waiting_approval", armed: true }, 202);
      }
      if (url === "/actions/act-guide/decision" && method === "POST") {
        runStatus = "queued";
        runEvents = [
          ...runEvents,
          { id: 2, type: "approval.approved", created_at: "2026-12-27T12:00:03Z" },
        ];
        return jsonResponse({ run_id: "r-guide", status: "queued" }, 200);
      }
      throw new Error(`Unexpected fetch: ${method} ${url}`);
    });
    vi.stubGlobal("fetch", fetchMock);

    render(<App />);
    const guide = await screen.findByRole("region", { name: "Demo guide" });
    const stepItems = within(guide).getAllByRole("listitem");
    expect(stepItems[0]).toHaveAttribute("aria-current", "step");
    expect(stepItems[0]).toHaveTextContent("Current");

    // Step 1: create large refund ticket.
    await user.click(screen.getByRole("button", { name: /Large refund · \$90\.00/ }));
    await waitFor(() => {
      expect(within(guide).getAllByRole("listitem")[0]).toHaveTextContent("Done");
      expect(within(guide).getAllByRole("listitem")[1]).toHaveAttribute("aria-current", "step");
    });

    // Start the run and press crash.
    await user.click(await screen.findByRole("button", { name: "Start run" }));
    await user.click(await screen.findByRole("button", { name: "Arm crash demo" }));
    await waitFor(() => {
      expect(within(guide).getAllByRole("listitem")[1]).toHaveTextContent("Done");
      expect(within(guide).getAllByRole("listitem")[2]).toHaveAttribute("aria-current", "step");
    });

    // Step 3: approve.
    await user.click(await screen.findByRole("button", { name: "Approve" }));
    await waitFor(() => {
      expect(within(guide).getAllByRole("listitem")[2]).toHaveTextContent("Done");
      expect(within(guide).getByText("All three steps complete.")).toBeInTheDocument();
    });

    // Dismiss hides the guide.
    await user.click(within(guide).getByRole("button", { name: "Dismiss guide" }));
    expect(screen.queryByRole("region", { name: "Demo guide" })).not.toBeInTheDocument();
  });

  it("waits for runDetail before showing Arm crash demo after Start run and sends crash POST on click", async () => {
    const user = userEvent.setup();
    const ticket: Ticket = {
      id: "t-race-start",
      customer_id: "c-race",
      subject: "Refund request for Noise-Cancelling Headphones",
      body: "My headphones arrived defective. Please refund $90.00.",
      order_ref: "ord-race",
      order_product_name: "Noise-Cancelling Headphones",
      order_price_cents: 9000,
      order_delivered_at: "2026-12-24T12:00:00Z",
      owner_subject: "visitor:1",
      created_at: "2026-12-27T12:00:00Z",
      latest_run_id: null,
      latest_run_status: null,
    };
    const pendingGetRunResolvers: Array<(resp: Response) => void> = [];
    let getRunCalls = 0;
    let crashPosts = 0;
    let runEvents: Array<{ id: number; type: string; created_at: string }> = [];

    const makeRunDetail = () => ({
      id: "r-race-start",
      ticket_id: ticket.id,
      status: "waiting_approval",
      created_at: "2026-12-27T12:00:00Z",
      updated_at: "2026-12-27T12:00:01Z",
      events: runEvents,
      actions: [
        {
          id: "act-race-start",
          type: "refund",
          amount_cents: 9000,
          status: "awaiting_approval",
          created_at: "2026-12-27T12:00:00Z",
          updated_at: "2026-12-27T12:00:01Z",
        },
      ],
      pending_approval: {
        action_id: "act-race-start",
        args_hash: "hash-race-start",
        args: { order_id: "ord-race", amount_cents: 9000 },
      },
    });

    const fetchMock = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input);
      const method = init?.method ?? "GET";
      if (url === "/auth/me") {
        return jsonResponse({ subject: "visitor:1", role: "visitor" });
      }
      if (url === "/tickets" && method === "GET") {
        return jsonResponse([ticket]);
      }
      if (url === "/ledger" && method === "GET") {
        return jsonResponse([]);
      }
      if (url === `/tickets/${ticket.id}/runs` && method === "POST") {
        return jsonResponse({ run_id: "r-race-start", status: "waiting_approval" }, 202);
      }
      if (url === "/runs/r-race-start" && method === "GET") {
        getRunCalls += 1;
        if (crashPosts === 0) {
          return new Promise<Response>((resolve) => {
            pendingGetRunResolvers.push(resolve);
          });
        }
        return jsonResponse(makeRunDetail());
      }
      if (url === "/runs/r-race-start/payments" && method === "GET") {
        return jsonResponse([]);
      }
      if (url === "/runs/r-race-start/crash" && method === "POST") {
        crashPosts += 1;
        runEvents = [{ id: 1, type: "demo.crash_armed", created_at: "2026-12-27T12:00:02Z" }];
        return jsonResponse({ run_id: "r-race-start", status: "waiting_approval", armed: true }, 202);
      }
      throw new Error(`Unexpected fetch: ${method} ${url}`);
    });
    vi.stubGlobal("fetch", fetchMock);

    render(<App />);
    const inbox = await screen.findByRole("navigation", { name: "Ticket inbox" });
    await user.click(await within(inbox).findByRole("button", { name: /Noise-Cancelling Headphones/ }));
    await user.click(await screen.findByRole("button", { name: "Start run" }));

    await waitFor(() => expect(getRunCalls).toBeGreaterThanOrEqual(1));
    // While GET /runs/{id} is pending, Arm crash demo must not mount outside Approval needed.
    expect(screen.queryByRole("button", { name: "Arm crash demo" })).not.toBeInTheDocument();

    // Only one initial GET /runs/{id} should be issued (no duplicate racing fetch).
    expect(getRunCalls).toBe(1);

    // Resolve GET /runs/{id}; button mounts once inside Approval needed.
    act(() => {
      for (const resolve of pendingGetRunResolvers) {
        resolve(jsonResponse(makeRunDetail()));
      }
    });

    const approval = await screen.findByRole("region", { name: "Approval needed" });
    const crashBtn = within(approval).getByRole("button", { name: "Arm crash demo" });
    await user.click(crashBtn);

    const guide = screen.getByRole("region", { name: "Demo guide" });
    await waitFor(() => {
      expect(crashPosts).toBe(1);
      expect(within(guide).getAllByRole("listitem")[1]).toHaveTextContent("Done");
      expect(within(guide).getAllByRole("listitem")[2]).toHaveAttribute("aria-current", "step");
    });
  });

  it("waits for refreshed runDetail before showing Arm crash demo when SSE status arrives first", async () => {
    const user = userEvent.setup();
    const ticket: Ticket = {
      id: "t-race-sse",
      customer_id: "c-race",
      subject: "Refund request for Noise-Cancelling Headphones",
      body: "My headphones arrived defective. Please refund $90.00.",
      order_ref: "ord-race-sse",
      order_product_name: "Noise-Cancelling Headphones",
      order_price_cents: 9000,
      order_delivered_at: "2026-12-24T12:00:00Z",
      owner_subject: "visitor:1",
      created_at: "2026-12-27T12:00:00Z",
      latest_run_id: "r-race-sse",
      latest_run_status: "running",
    };
    let resolveWaitingRun: ((resp: Response) => void) | null = null;
    let initialRunLoaded = false;
    let phase: "running" | "waiting_pending" | "armed" = "running";
    let crashPosts = 0;

    const waitingDetail = (events: Array<{ id: number; type: string; created_at: string }>) => ({
      id: "r-race-sse",
      ticket_id: ticket.id,
      status: "waiting_approval",
      created_at: "2026-12-27T12:00:00Z",
      updated_at: "2026-12-27T12:00:01Z",
      events,
      actions: [
        {
          id: "act-race-sse",
          type: "refund",
          amount_cents: 9000,
          status: "awaiting_approval",
          created_at: "2026-12-27T12:00:00Z",
          updated_at: "2026-12-27T12:00:01Z",
        },
      ],
      pending_approval: {
        action_id: "act-race-sse",
        args_hash: "hash-race-sse",
        args: { order_id: "ord-race-sse", amount_cents: 9000 },
      },
    });

    const fetchMock = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input);
      const method = init?.method ?? "GET";
      if (url === "/auth/me") {
        return jsonResponse({ subject: "visitor:1", role: "visitor" });
      }
      if (url === "/tickets" && method === "GET") {
        return jsonResponse([ticket]);
      }
      if (url === "/ledger" && method === "GET") {
        return jsonResponse([]);
      }
      if (url === "/runs/r-race-sse" && method === "GET") {
        if (phase === "running") {
          initialRunLoaded = true;
          return jsonResponse({
            id: "r-race-sse",
            ticket_id: ticket.id,
            status: "running",
            created_at: "2026-12-27T12:00:00Z",
            updated_at: "2026-12-27T12:00:00Z",
            events: [],
            actions: [],
            pending_approval: null,
          });
        }
        if (phase === "waiting_pending") {
          return new Promise<Response>((resolve) => {
            resolveWaitingRun = resolve;
          });
        }
        return jsonResponse(
          waitingDetail([{ id: 1, type: "demo.crash_armed", created_at: "2026-12-27T12:00:02Z" }]),
        );
      }
      if (url === "/runs/r-race-sse/payments" && method === "GET") {
        return jsonResponse([]);
      }
      if (url === "/runs/r-race-sse/crash" && method === "POST") {
        crashPosts += 1;
        phase = "armed";
        return jsonResponse({ run_id: "r-race-sse", status: "waiting_approval", armed: true }, 202);
      }
      throw new Error(`Unexpected fetch: ${method} ${url}`);
    });
    vi.stubGlobal("fetch", fetchMock);

    render(<App />);
    const inbox = await screen.findByRole("navigation", { name: "Ticket inbox" });
    await user.click(await within(inbox).findByRole("button", { name: /Noise-Cancelling Headphones/ }));
    await waitFor(() => expect(MockEventSource.instances).toHaveLength(1));
    await waitFor(() => expect(initialRunLoaded).toBe(true));
    const detail = screen.getByRole("region", { name: "Ticket details" });
    await within(detail).findByText("Running");

    // SSE status flips displayedStatus to waiting_approval before refreshed GET /runs/{id} resolves.
    phase = "waiting_pending";
    act(() => {
      MockEventSource.instances[0]!.emit("status", { status: "waiting_approval" });
    });

    await waitFor(() => expect(resolveWaitingRun).not.toBeNull());
    // Must not mount a temporary standalone Arm crash demo button while runDetail is still "running".
    expect(screen.queryByRole("button", { name: "Arm crash demo" })).not.toBeInTheDocument();

    act(() => {
      resolveWaitingRun?.(jsonResponse(waitingDetail([])));
    });

    const approval = await screen.findByRole("region", { name: "Approval needed" });
    const crashBtn = within(approval).getByRole("button", { name: "Arm crash demo" });
    await user.click(crashBtn);

    const guide = screen.getByRole("region", { name: "Demo guide" });
    await waitFor(() => {
      expect(crashPosts).toBe(1);
      expect(within(guide).getAllByRole("listitem")[1]).toHaveTextContent("Done");
    });
  });
});
