## Resilient Reasoning Orchestrator

In this implementation of **Resilient Reasoning Engine** I've focused on:

- **Clear architecture and state management**
- **Resilient execution and recovery semantics**
- **Streaming “thinking” that runs in parallel and can be replayed**


---

### How to run

- **With Docker Compose**

```bash
docker compose up --build
```

- App will be available at `http://localhost:8000`
- Health check: `GET /health`

---

### How to use the API

#### 1. Start a reasoning session

**Endpoint**

- `POST /sessions`

**Body**

```json
{ "query": "Who are the riskiest customers this month?" }
```

**Response**

```json
{
  "session_id": "<uuid>",
  "status": "PLANNING"
}
```

I use this `session_id` for all subsequent calls.

#### 2. Stream thinking + status (SSE)

**Endpoint**

- `GET /sessions/{session_id}/stream`
- Content type: `text/event-stream` (Server‑Sent Events)

This endpoint:

- Replays **historical thinking messages** from Redis with a small delay, so even late‑joining clients see a gradual stream.
- Sends a **status snapshot** containing the latest session status and any `final_answer`.
- Subscribes to a Redis Pub/Sub channel and forwards **live `thinking` and `status` events** until the session completes or fails.

Example (terminal):

```bash
curl -N "http://localhost:8000/sessions/<session_id>/stream"
```

Each `data:` line is JSON, for example:

```json
{ "type": "thinking", "message": "Deliberating analytical approach ..." }
```

```json
{
  "type": "status",
  "status": "EXECUTING",
  "current_step_index": 1,
  "total_steps": 3,
  "final_answer": "Top risky customers this month:\n- ...",
  "error": null
}
```

#### 3. Poll a snapshot instead of streaming

**Endpoint**

- `GET /sessions/{session_id}`

Returns a `SessionView`:

- `state`: current `SessionState` (status, steps, results, errors, timestamps)
- `thinking_history`: ordered list of all validated thinking messages so far

This is useful for UIs that prefer polling over SSE.

---

### Core architecture and design choices

At a high level, I separated the system into:

- **Planning & execution**: `ReasoningOrchestrator`
- **Mock LLM**: `LLMService`
- **Mock tools**: `ToolRegistry`
- **Guardrails for internal thinking**: `ThinkingValidator`
- **Persistent state + streaming bus**: `StateStore` (Redis)
- **HTTP/API surface**: FastAPI app in `main.py`

#### `LLMService` — mocked planning and thinking

- `generate_plan(query)`: returns a fixed three‑step plan:
  - `FETCH_DATA` → `CALCULATE_RISK` → `FORMAT_RESPONSE`
- `generate_thought(prompt)`: returns short, contextual “reasoning style” strings.

There are **no external LLM calls**; behaviour is deterministic/randomised in memory, which keeps the focus on orchestration.

#### `ToolRegistry` — mocked tools and failure modes

The tools simulate real systems without actually talking to them:

- All tools:
  - Sleep for a random duration (simulated latency).
  - Sometimes raise `ToolExecutionError` with:
    - `kind="timeout"` (transient failure)
    - `kind="source_unavailable"` (business failure for `FetchData`)

- Tools implemented:
  - `FetchData`
    - Generates a synthetic set of customer rows in memory.
  - `FetchBackupData`
    - Generates a different backup dataset.
  - `CalculateRisk`
    - Computes a simple risk score per customer.
  - `FormatResponse`
    - Produces a human‑readable summary of the riskiest customers.

Because of this, I can exercise retry/pivot logic, ordering, and error handling consistently.

#### `ThinkingValidator` — guardrails for internal thoughts

The “thinking” stream is meant to be internal‑facing, but I still treat it as something that needs governance:

- Detects raw SQL‑ish keywords (`SELECT`, `FROM`, `WHERE`, etc.) and replaces them with `[REDACTED_SQL]`.
- Maintains a tiny allowed schema: `payments`, `customers`, `transactions`.
- For identifier‑like tokens that look like table names but are **not** in the schema, it replaces only clearly technical identifiers (with digits/underscores) with `"a permitted dataset"`.

This keeps natural language mostly intact while ensuring internal messages do not leak raw SQL or hallucinated schema names.

#### `StateStore` — Redis‑backed state and streaming

I use Redis as the single source of truth for both session state and the thinking stream:

- **Key‑value store** for session state:
  - `session:{session_id}` → JSON‑serialised `SessionState`
- **List** for thinking history:
  - `session:{session_id}:thinking` → ordered list of thinking messages
- **Pub/Sub channel** for live updates:
  - `session:{session_id}:thinking_stream` → thinking + status events

This design lets:

- The orchestrator and thinking loop update and publish state without being tied to any particular client.
- New clients reconnect and **replay history** from Redis before subscribing to live events.

---

### Orchestration and resiliency

#### Session state machine

`SessionStatus` captures where a session is:

- `PLANNING` — orchestrator is asking `LLMService` for a plan.
- `EXECUTING` — tools are running step‑by‑step.
- `RECOVERING` — reserved for future multi‑process recovery.
- `COMPLETED` — all steps finished and a `final_answer` was produced.
- `FAILED` — a non‑recoverable error occurred.

Each `Step` (`FETCH_DATA`, `CALCULATE_RISK`, `FORMAT_RESPONSE`, `FETCH_BACKUP_DATA`) tracks:

- `outcome`: `PENDING`, `RUNNING`, `SUCCESS`, `FAILED`, …
- `result`: tool output
- `error`: error message if present

#### Execution loop (`_execute`)

For each planned step:

- Mark the step as `RUNNING`, persist state, and publish status.
- Run the appropriate tool and capture its result into a shared `tool_context`.
- On **tool success**:
  - Mark the step `SUCCESS`, store the result, persist, and publish.
- On **tool failure**:
  - If the error is a `timeout`, retry once.
  - If the error is `source_unavailable` for `FetchData`, pivot to `FetchBackupData` (see below).
  - For any other error, mark the step and session as `FAILED`, persist, and publish immediately.

This gives a simple but explicit resiliency story for tooling.

#### Pivoting to a backup data source

When primary data is unavailable, I do not simply fail. Instead:

- `_pivot_to_backup` inserts a new `FETCH_BACKUP_DATA` step **directly after** the failing `FETCH_DATA` step.
- It executes `FetchBackupData`, stores its result, and lets the rest of the plan proceed using backup rows.

This shows how the orchestrator can adapt its plan at runtime based on tool‑level signals.

---

### Parallel thinking loop and SSE streaming

One of the key requirements is that **thinking messages run in parallel and never block tool execution**.

#### Concurrency model

- `_run_full_session` is the main orchestration coroutine.
- When a session starts, it:
  - Spawns `_thinking_loop(session_id)` as an independent `asyncio` task.
  - Then runs `_plan` and `_execute` in the main task.
- The thinking loop:
  - Periodically reads the latest session state from Redis.
  - Builds a small JSON “context” object.
  - Calls `LLMService.generate_thought`, validates the output, stores it, and publishes it over Pub/Sub.
  - Sleeps for a short interval, yielding control back to the event loop.

Tools and thinking both `await` frequently, so they are naturally interleaved by `asyncio` without blocking each other. When execution finishes, the orchestrator cancels the thinking task cleanly.

#### SSE endpoint behaviour

`GET /sessions/{session_id}/stream` is implemented using FastAPI’s `StreamingResponse` with `text/event-stream`:

- On connect:
  - Load **full thinking history** from Redis and send each message as a `type: "thinking"` SSE event, with a delay between them so it looks streamed even if the session already completed.
  - Send a **status snapshot** event summarising the latest known state.
- Then:
  - Subscribe to the Redis Pub/Sub channel for this session.
  - For every new `thinking` or `status` message, forward it to the client as another SSE `data:` event.
  - Periodically check session status; when it becomes `COMPLETED` or `FAILED`, the stream ends.

This design satisfies:

- **Parallel thinking** that never blocks tool execution.
- **Replayability** for reconnecting clients.
- A clean, HTTP‑based streaming contract that a frontend can consume using `EventSource`.

---

### Architecture diagram (Mermaid)

```mermaid
flowchart TD
    Client["Client (CLI / Browser)"]

    subgraph Backend["FastAPI Backend"]
        A["POST /sessions"] -->|create| B["ReasoningOrchestrator"]
        B -->|plan| LLM["LLMService (mock)"]
        B -->|execute tools| Tools["ToolRegistry (mock)"]
        B -->|update state| Store["StateStore (Redis)"]
        B -->|publish status| Pub["Redis Pub/Sub"]

        subgraph ThinkingLoop["Thinking Loop"]
            B2["Orchestrator _thinking_loop"]
            B2 -->|read state| Store
            B2 -->|generate_thought| LLM
            B2 -->|validate| Guard["ThinkingValidator"]
            Guard -->|append_thinking| Store
            Guard -->|publish thoughts| Pub
        end

        C["GET /sessions/{id}"] --> Store
        D["GET /sessions/{id}/stream"] --> Store
        D --> Pub
    end

    Store <--> Redis[(Redis)]
    Client <-->|SSE stream| D
    Client -->|start session| A
    Client -->|poll state| C
```

---

### How I would extend this in a real system

If this moved from an assignment to a production system, the next steps I would consider are:

- Replace `LLMService` with a real provider client (OpenAI / Anthropic, etc.) behind a clear interface.
- Swap the in‑memory/random tools for real services (SQL engine, feature store, risk engine) while keeping the same orchestration surface.
- Strengthen recovery so a second process can resume an in‑flight session from Redis.
- Add authentication, multi‑tenant isolation, and more fine‑grained observability (structured logs, metrics, traces).

For the purposes of this assignment, I focused on making the control‑flow, state transitions, and resiliency story easy to explain and easy to run via `docker compose up`.
