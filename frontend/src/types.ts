export type Role = "operator" | "visitor";

export type DemoScenario = "small_refund" | "large_refund" | "replacement";

export interface AuthSession {
  subject: string;
  role: Role;
}

export interface Ticket {
  id: string;
  customer_id: string;
  subject: string;
  body: string;
  order_ref: string | null;
  order_product_name?: string | null;
  order_price_cents?: number | null;
  order_delivered_at?: string | null;
  owner_subject: string | null;
  created_at: string;
  latest_run_id: string | null;
  latest_run_status: string | null;
}

export interface RunStartResponse {
  run_id: string;
  status: string;
}

export interface RunEvent {
  id: number;
  type: string;
  created_at: string;
}

export interface RunAction {
  id: string;
  type: string;
  amount_cents: number | null;
  status: string;
  created_at: string;
  updated_at: string;
}

export interface PendingApproval {
  action_id: string;
  args_hash: string;
  args: Record<string, unknown>;
}

export interface RunDetail {
  id: string;
  ticket_id: string;
  status: string;
  created_at: string;
  updated_at: string;
  events: RunEvent[];
  actions: RunAction[];
  pending_approval: PendingApproval | null;
}

export interface ActionDecisionResponse {
  run_id: string;
  status: string;
}

export interface DemoCrashResponse {
  run_id: string;
  status: string;
  armed: boolean;
}

export interface LedgerAction {
  id: string;
  run_id: string;
  ticket_id: string;
  type: string;
  order_id: string | null;
  amount_cents: number | null;
  is_auto: boolean;
  status: string;
  created_at: string;
  updated_at: string;
}

export interface PaymentRecord {
  type: string;
  amount_cents: number | null;
  status: string;
  created_at: string;
}

export type PaymentsState =
  | { kind: "idle" }
  | { kind: "loading" }
  | { kind: "ready"; records: PaymentRecord[] }
  | { kind: "unavailable"; message: string };
