import type {
  ActionDecisionResponse,
  AuthSession,
  DemoCrashResponse,
  DemoScenario,
  LedgerAction,
  PaymentRecord,
  RunDetail,
  RunStartResponse,
  Ticket,
} from "./types";

export const CSRF_HEADER_NAME = "X-SafeRun-CSRF";
export const CSRF_HEADER_VALUE = "1";

export class ApiError extends Error {
  readonly status: number;
  readonly detail: string;
  readonly retryAfter: string | null;

  constructor(status: number, detail: string, retryAfter: string | null = null) {
    super(detail);
    this.name = "ApiError";
    this.status = status;
    this.detail = detail;
    this.retryAfter = retryAfter;
  }
}

export function formatApiError(error: unknown): string {
  if (error instanceof ApiError) {
    if (error.status === 429) {
      const waitHint = error.retryAfter
        ? ` Retry after ${error.retryAfter} s.`
        : " Please wait before trying again.";
      return `${error.detail}${waitHint}`;
    }
    if (error.status === 503) {
      return `Service temporarily unavailable: ${error.detail}`;
    }
    if (error.status === 409) {
      return `Conflict — the record changed: ${error.detail}`;
    }
    return error.detail;
  }
  if (error instanceof Error) {
    return error.message;
  }
  return "Request failed. Please try again.";
}

async function extractDetail(response: Response): Promise<string> {
  const text = await response.text();
  if (!text) {
    return response.statusText || `HTTP ${response.status}`;
  }
  try {
    const parsed: unknown = JSON.parse(text);
    if (typeof parsed === "object" && parsed !== null && "detail" in parsed) {
      const detail = (parsed as { detail: unknown }).detail;
      if (typeof detail === "string" && detail.trim()) {
        return detail;
      }
      if (Array.isArray(detail) && detail.length > 0) {
        const messages = detail
          .map((item) => {
            if (typeof item === "object" && item !== null && "msg" in item) {
              const msg = (item as { msg: unknown }).msg;
              return typeof msg === "string" ? msg : "";
            }
            return "";
          })
          .filter(Boolean);
        if (messages.length > 0) {
          return messages.join("; ");
        }
      }
    }
  } catch {
    // Non-JSON response body; fall through to generic status text.
  }
  return response.statusText || `HTTP ${response.status}`;
}

async function requestJson<T>(
  path: string,
  options: {
    method: "GET" | "POST";
    body?: unknown;
  },
): Promise<T> {
  const headers: Record<string, string> = {
    Accept: "application/json",
  };
  let body: string | undefined;

  if (options.method === "POST") {
    headers[CSRF_HEADER_NAME] = CSRF_HEADER_VALUE;
    if (options.body !== undefined) {
      headers["Content-Type"] = "application/json";
      body = JSON.stringify(options.body);
    }
  }

  let response: Response;
  try {
    response = await fetch(path, {
      method: options.method,
      credentials: "same-origin",
      headers,
      body,
      cache: "no-store",
    });
  } catch {
    throw new ApiError(503, "Network error — could not reach the server.");
  }

  if (!response.ok) {
    const detail = await extractDetail(response);
    const retryAfter = response.headers.get("Retry-After");
    throw new ApiError(response.status, detail, retryAfter);
  }

  return (await response.json()) as T;
}

export function getMe(): Promise<AuthSession> {
  return requestJson<AuthSession>("/auth/me", { method: "GET" });
}

export function loginOperator(username: string, password: string): Promise<AuthSession> {
  return requestJson<AuthSession>("/auth/login", {
    method: "POST",
    body: { username, password },
  });
}

export function startDemoSession(): Promise<AuthSession> {
  return requestJson<AuthSession>("/auth/demo", { method: "POST" });
}

export function logout(): Promise<{ status: string }> {
  return requestJson<{ status: string }>("/auth/logout", { method: "POST" });
}

export function createDemoTicket(scenario: DemoScenario): Promise<{ ticket_id: string }> {
  return requestJson<{ ticket_id: string }>("/demo/tickets", {
    method: "POST",
    body: { scenario },
  });
}

export function listTickets(): Promise<Ticket[]> {
  return requestJson<Ticket[]>("/tickets", { method: "GET" });
}

export function startTicketRun(ticketId: string): Promise<RunStartResponse> {
  return requestJson<RunStartResponse>(`/tickets/${encodeURIComponent(ticketId)}/runs`, {
    method: "POST",
  });
}

export function getRunDetail(runId: string): Promise<RunDetail> {
  return requestJson<RunDetail>(`/runs/${encodeURIComponent(runId)}`, { method: "GET" });
}

export function submitActionDecision(
  actionId: string,
  argsHash: string,
  decision: "approve" | "reject",
): Promise<ActionDecisionResponse> {
  return requestJson<ActionDecisionResponse>(
    `/actions/${encodeURIComponent(actionId)}/decision`,
    {
      method: "POST",
      body: { args_hash: argsHash, decision },
    },
  );
}

export function armRunCrash(runId: string): Promise<DemoCrashResponse> {
  return requestJson<DemoCrashResponse>(`/runs/${encodeURIComponent(runId)}/crash`, {
    method: "POST",
  });
}

export function getRunPayments(runId: string): Promise<PaymentRecord[]> {
  return requestJson<PaymentRecord[]>(`/runs/${encodeURIComponent(runId)}/payments`, {
    method: "GET",
  });
}

export function listLedger(): Promise<LedgerAction[]> {
  return requestJson<LedgerAction[]>("/ledger", { method: "GET" });
}
