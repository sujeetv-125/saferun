# SafeRun Specification

## 1. Purpose
A customer support AI agent that reads tickets and performs MOCK refunds,
replacements and emails, and stays safe when worker processes crash.
Portfolio project. Budget $0. Synthetic data only.

## 2. Components
- API: FastAPI
- Worker: ARQ
- PostgreSQL: the source of truth
- Redis: job delivery only; may lose jobs at any time
- Agent: LangGraph with a Postgres checkpointer
- Mock payment service: separate process with its own database. It also
  provides the mock replacement and email endpoints.
- Web: one React + Tailwind screen, updated by SSE
- LLM: fake LLM for tests; a free-tier LLM for the real demo
- Run with Docker Compose

## 3. Safety rules
All rules are enforced in code and/or database constraints, never only in prompts.

- S1 Auto limit: a refund of 5000 cents or less that passes policy is automatic.
  Above 5000 cents it needs human approval.
- S2 Price cap: never refund more than the order price, even with approval.
- S3 One per order: the same order is never refunded twice (database constraint).
- S4 Customer cap: total automatic refunds per customer are limited.
  Over the cap, approval is required. Concurrent runs cannot bypass the cap.
- S5 Save first: the proposed action is committed before it is executed.
  Retries reuse the saved arguments and idempotency key and never ask the
  LLM again.
- S6 Idempotency: the payment service returns the original result for a
  repeated key, and rejects the same key with different arguments.
- S7 Fencing: job leases carry an increasing fencing token. A stale worker
  cannot save state. This includes LangGraph checkpoint writes.
- S8 Reconciler: stuck runs are requeued from PostgreSQL if Redis loses a job.
- S9 Interrupts: no side effects before a LangGraph interrupt in the same node,
  because the node reruns on resume.
- S10 Approval: requires authentication and is bound to the exact action shown
  (action id and hash of its arguments).
- S11 Crash button: works only in demo mode, on the visitor's own run.
  Enforced on the server.

## 4. Policy defaults
- Money is stored as integer cents (USD). Never floats.
- A refund passes policy if: the order belongs to the ticket's customer, the
  order is delivered, it was delivered at most 30 days ago, and it has no
  existing refund or replacement. A failed policy check means rejection.
- Customer cap (S4): 10000 cents of automatic refunds per customer, all time.
  Pending and unknown-outcome refunds count toward the cap.
- Replacement: same policy checks. Automatic if the order price is 5000 cents
  or less, otherwise needs approval. An order gets a refund OR a replacement,
  never both.
- Email: fixed templates only, sent only to the ticket customer's stored address.
- The LLM may only propose actions. Code decides whether they are allowed.
- Ticket text is untrusted input.

## 5. Guarantees and limits
- Execution is at-least-once. Effects happen once because of idempotency keys.
- Fencing protects our database. It cannot stop a stale worker from calling
  an external service; S6 covers that case.
- A timeout means "outcome unknown", not "failed". Retry with the same key.

## 6. Build steps
1. Repo setup, Docker Compose, CI, SPEC.md and PROGRESS.md
2. Database schema, migrations and seed data
3. Mock payment service with idempotency and fault modes
4. Action ledger, job leases, fencing, worker and reconciler (no AI)
5. Crash tests that kill real worker processes at each critical point
6. LangGraph agent with a fake LLM, tools and policy gate
7. Human approval, resume, and a real free-tier LLM
8. API, authentication, SSE with reconnect, rate limits
9. React screen: tickets, timeline, approval, payment ledger, crash demo
10. Benchmarks (300 crash runs, 40 agent tickets), deployment, README

## 7. Development rules
- Work only on the current step. No extra features.
- Never delete, skip or weaken a test to make it pass.
- No secrets in Git.
- Only report benchmark numbers that were actually measured.

## Authentication
- Two roles: operator (password login) and visitor (anonymous, demo mode only).
- Operator may view and decide everything. A visitor may view and decide only runs that visitor started.
- Approval decided_by always comes from the server-side session, never from request data.
- Sessions use an HttpOnly cookie. Every state-changing request needs a CSRF header.

## Demo data and runs
- A visitor gets private synthetic customer, order and ticket copies from fixed scenarios. No free-text input.
- At most 5 demo tickets per visitor session.
- Visitors see only their own data. Anything else returns 404.
- The API starts at most one run per ticket. Starting again returns that run.
- Visitor sessions are rejected when demo mode is off.

## Live events
- Run events are streamed with SSE, read from PostgreSQL, with the same ownership rules as other reads.
- Reconnecting with Last-Event-ID must neither lose nor repeat events.

## Public demo protection
- Visitor-owned tickets always use the fake LLM. The real LLM is only for operator data.
- Login, demo session creation, writes and SSE streams are rate limited.
- Crash button: visitor's own run while it is waiting_approval. The worker process exits after the payment service accepts the refund and before the result is saved. It fires at most once per run and at most once per 60 seconds globally.

## Screen
- One React screen, served by the API from the same origin.
- It shows what the payment service recorded, only for runs the caller may view. Idempotency keys and recipients are not exposed.
