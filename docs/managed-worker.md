# Run one session per container

Xorgate supplies a trusted JSON document when starting the container.
`orchestration_id` identifies its one Xorchestrate session. Each agent conversation
inside it has its own `session_id`. These IDs let a controller address two
conversations with the same lead independently.

Install with `uv sync --locked --extra communications` and provide libpq in the
image. Run the installed `xo worker --setup /run/xo/setup.json` with a read-only
mount, or `xo worker --setup -` with one JSON document followed by EOF. The worker
needs no operator home, companion repository or interactive setup. It accepts no
setup changes over HTTP. Treat setup as executable configuration since it selects
the runtime adapters and their commands.

## Startup example

Replace the driver command with the installed agent executable and point the hub
and topic at the deployment. Give each orchestration a distinct private topic.

```json
{
  "setup_version": 1,
  "orchestration_id": "review-42",
  "actor": "controller",
  "lead": "primary",
  "agents": [
    {
      "actor_id": "primary",
      "roles": ["lead"],
      "driver": "agent",
      "instructions": "Coordinate the review and report findings to the controller.",
      "context": {"decision": "recommend changes or accept"}
    },
    {
      "actor_id": "reader",
      "roles": ["reviewer"],
      "driver": "agent",
      "instructions": "Check regression coverage."
    }
  ],
  "relationships": [
    {"source": "reader", "target": "primary", "relationship": "reports_to"}
  ],
  "context": {"project": "checkout"},
  "instructions": "Review only. Leave the worktree unchanged.",
  "http": {"host": "127.0.0.1", "port": 8080},
  "mercure": {
    "hub": "https://hub.example.test/.well-known/mercure",
    "topic": "https://control.example.test/runs/review-42"
  },
  "runtime": {
    "version": 1,
    "store": {"adapter": "postgres"},
    "sessions": {
      "agent": {
        "adapter": "acp",
        "options": {"command": ["/usr/local/bin/agent-acp"]}
      }
    }
  }
}
```

The controller is one service actor. Roles and directed relationships support
routing. Configure runtime guardrails and agent permissions separately. Shared
and agent instructions are first-turn input. They cannot enforce permissions.
Use a private bind address reachable by the controller or a local TLS proxy.
The listener itself speaks HTTP. Inject these values as deployment secrets.

| Environment variable | Purpose |
| --- | --- |
| `XORCHESTRATE_HTTP_TOKEN` | Controller bearer token |
| `XORCHESTRATE_MERCURE_TOKEN` | Distinct publisher JWT authorized for this topic |
| `XORCHESTRATE_POSTGRES_DSN` | PostgreSQL connection with a dedicated database or schema and permission to create tables |

Use explicit `pass_env` for required agent credentials. The three deployment
secrets are excluded from implicit subprocess environment inheritance. Keep
secrets out of context and messages. Protect the database, setup mount and topic
as sensitive application data.

## Readiness and organization

Authenticate every request with `Authorization: Bearer <controller token>`.

- `GET /v1/status` returns the orchestration ID, supported versions, lifecycle
  state, readiness, operations, configured and active agent IDs, and separate
  indicators for storage, telemetry, HTTP and publication. Wait for the expected
  ID and `ready: true` before assigning work. An unavailable hub does not block
  admission. Publication reports the last attempt and starts as `unknown`.
- `capabilities` lists individual authorized names from providers that explicitly
  support local discovery. `capabilities_complete: false` signals partial
  discovery. A readiness probe never launches an external discovery process.
  Guardrails still decide individual requests.
- `GET /v1/organization` returns registered agents and roles, relationships,
  assignments and conversations. Compare this with the desired organization
  held by Xorgate. A conversation is active only when the running worker owns it.

## Monitor the worker

Use `GET /v1/status` for routine checks. `uptime_seconds` and `last_command_at`
start over on replacement. The timestamp stays null until a new mutation
succeeds. Reads, failed commands and receipt replays leave it alone. A quiet
controller can still have busy agents.

`publication_backlog.events` and `publication_backlog.telemetry` each give
`pending` and `oldest_age_seconds`. These count committed records beyond each
durable publisher cursor, including observations filtering may later skip.
An empty queue has count zero and null age. An unavailable count gives a null
stream. An unavailable timestamp gives a null age. Counting unprocessed telemetry
takes more work during a prolonged hub outage.

Use `GET /v1/diagnostics` for a fresh resource sample. It accepts the same
controller bearer token and has its own `diagnostics` guardrail action. It takes
no parameters. Each response includes `orchestration_id`, `sampled_at` in UTC
and the following objects.

| Object | Measurements and scope |
| --- | --- |
| `cgroup` | Worker’s Linux cgroup v2 and descendants. CPU time, quota and throttling, memory and swap, OOM kills, task limits, aggregate block I/O, CPU, memory and I/O pressure. |
| `process` | Worker CPU time, affinity, resident and virtual memory, faults, context switches, threads, file descriptors and I/O. Linux I/O counters can include children the worker has waited for. |
| `filesystems` | Bytes and inodes for `workspace` (worker working directory) and `tmp`. Both can refer to the same volume. |
| `network` | Network namespace totals including loopback. Bytes, packets, drops, errors and TCP/UDP sockets in use. |
| `system` | Kernel release, architecture, uptime, load, CPU, memory, swap and pressure as visible to the worker. These can describe the host. |

Use `cgroup.memory_current_bytes` and `memory_max_bytes` for the local group's
memory budget. A limit of `null` means Linux reported `max` at that level.
Parent limits may still apply. Missing readings are omitted and an unavailable
scope is `{}`. Never infer a container limit from system memory. For rates,
compare cumulative counters such as `cpu_usage_usec`, `io_read_bytes` and
`rx_bytes` across samples. Start a new baseline on replacement or counter reset.

Both probes require the state store to authorize the controller. A storage
failure can return HTTP 503 even when the worker process is alive.

Xorgate can retain samples alongside its container history. Polling writes
nothing to either worker stream, including after termination. The worker reads
fixed OS counters on demand without launching tools or exposing process
arguments, environment variables, interface names or filesystem paths.

## Work and conversation

POST bodies are
JSON objects with `Content-Type: application/json` and a 1 MiB limit. All paths
below are relative to `/v1`. Substitute the returned `work.id` for W and
`session.id` for S.

| Request | Body or response |
| --- | --- |
| POST /work | `{"request_id":"create-42","goal":"Check the change","inputs":{"revision":"42"}}` |
| POST /assignments | `{"request_id":"assign-42","work_id":"W","actor_id":"primary","role":"lead"}` |
| POST /sessions | `{"work_id":"W","request_id":"start-42"}` starts the lead. Optional `actor_id` selects another configured agent. |
| POST /sessions/S/messages | `{"message":{"text":"Focus on rollback."},"request_id":"turn-2"}` |
| POST /messages | `{"request_id":"ask-42","work_id":"W","thread_id":"review","destination":{"actor":"reader"},"body":"Review the tests."}` |
| GET /inbox | Unacknowledged messages addressed to the controller |
| GET /work/W | Work, assignments, session summaries and explicitly reported results |
| GET /events?after=0&limit=100 | Committed events ordered by `seq` |
| GET /telemetry?after=0&limit=100 | Observation metadata and supported agent text. Continue with `next_after`. |
| POST /sessions/S/stop | `{"request_id":"stop-42"}` |

An assignment records responsibility. Starting a conversation sends the work
goal, inputs, context, controller reply address, lead, team, relationships,
shared brief and the selected agent's brief.

Generate one opaque `request_id` per mutation, for example a UUID. Reuse that
ID and body after losing a response. Successful replay returns the original
receipt under current authorization, including after restart. Reuse for a
different action or payload returns 409. Use a GET for current state.
Command events and associated application telemetry include `request_id`.
Independent agent notifications can arrive later with only conversation IDs.
Session operations still accept `idempotency_key` as an alias. Unkeyed work,
assignment and routed-message calls remain accepted without replay protection.

Use direct sends for live steering. A routed message enters the recipient's
inbox. Immediate dispatch depends on the configured delivery scheduler. A driver
with application tools enabled can use `send_message` to reply to the controller.
The private stream also carries supported agent text deltas from app-server and
ACP notifications when telemetry is enabled. Other frames and backend handles
stay out of the HTTP and Mercure projections.

## Retention and restart

Run one worker against a dedicated store. With the example settings, PostgreSQL
holds work, messages, event history, protected observations and delivery cursors.
The state change and its event commit together. Telemetry uses the existing
collector separately. A custom `runtime.telemetry` overrides the default.
For local SQLite, persist the database and the telemetry directory
(`.xorchestrate/telemetry` under the working directory by default).

A background publisher sends private updates from committed records. A hub
failure leaves the affected cursor pending for retry. Deduplicate by `event_id`
because a crash after acknowledgement can repeat an update. Work events and
telemetry have independent sequences. Message bodies are included only when
visible in the controller's inbox. Use the two GET feeds for catch-up.

Reconcile HTTP and live updates by `(orchestration_id, stream, sequence)`. Use
`seq` in the application log and `sequence` in HTTP telemetry. On Mercure,
`type: telemetry` identifies the telemetry stream and `seq` is its position.
The telemetry HTTP `event_id` matches Mercure `observation_id`.

Both the outer `setup_version` and `runtime.version` default to 1. To upgrade
an older whole-document binding, present the original document once, optionally
adding `setup_version: 1`. After that, the HTTP bind address, port, hub URL and
environment secrets can change. Keep the private topic, team, instructions,
runtime and orchestration ID stable. A different setup needs its own store.

Stop the previous worker before replacement. The PostgreSQL and local SQLite
adapters reject overlapping owners. Use a direct PostgreSQL session or session
pooling. A lost database connection requires worker replacement to reacquire
ownership. A replacement recovers history and pending publication. After an
unexpected exit, `previous_exit: unconfirmed` warns that there was no final
receipt. Live children end with the container. Start a new conversation with a
fresh request ID to continue the work.

## Controlled termination

Send `POST /v1/termination` with a future deadline including the UTC offset.
The optional reason is retained with the receipt.

```json
{"request_id":"end-42","deadline":"2030-01-02T12:30:00Z","reason":"Review window closed"}
```

1. HTTP 202 acknowledges durable admission. Retrying returns the same 202
   body. New mutations receive 503. Already committed requests can still replay.
2. Poll `GET /v1/termination`. It returns 404 before a request, then 200 with
   `state: draining`. The worker finishes admitted commands, disconnects live
   conversations and drains observation producers.
3. Record the immutable `state: terminated`, `outcome: confirmed` receipt before
   removing the container. It lists work without a current acceptance, pending
   deliveries, interrupted sessions and operations, unresolved operations,
   evidence IDs and `durable_positions` for `events` and `telemetry`. Check
   `telemetry_complete` separately for capture gaps. `publication_pending` is
   true at commit because the final event itself still awaits delivery.
4. If cleanup cannot be confirmed or a replacement finds an unfinished drain,
   the state is `interrupted` with `outcome: unconfirmed`. Never infer a clean
   shutdown from a timeout or a dead container. Xorgate records a forced removal.

The listener stays up for authenticated readback. Reopening a terminated or
interrupted store preserves that state. A Mercure outage never blocks the
receipt. The publisher can catch up when the hub returns.
