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

## Work and conversation

Send `Authorization: Bearer <controller token>` on every request. POST bodies are
JSON objects with `Content-Type: application/json` and a 1 MiB limit. All paths
below are relative to `/v1`. Substitute the returned `work.id` for W and
`session.id` for S.

| Request | Body or response |
| --- | --- |
| POST /work | `{"goal":"Check the change","inputs":{"revision":"42"}}` |
| POST /assignments | `{"work_id":"W","actor_id":"primary","role":"lead"}` |
| POST /sessions | `{"work_id":"W","idempotency_key":"start-42"}` starts the lead. Optional `actor_id` selects another configured agent. |
| POST /sessions/S/messages | `{"message":{"text":"Focus on rollback."},"idempotency_key":"turn-2"}` |
| POST /messages | `{"work_id":"W","thread_id":"review","destination":{"actor":"reader"},"body":"Review the tests."}` |
| GET /inbox | Unacknowledged messages addressed to the controller |
| GET /work/W | Work, assignments, session summaries and explicitly reported results |
| GET /events?after=0&limit=100 | Committed events ordered by `seq` |
| GET /telemetry?after=0&limit=100 | Observation metadata and supported agent text. Continue with `next_after`. |
| POST /sessions/S/stop | `{"idempotency_key":"stop-42"}` |

An assignment records responsibility. Starting a conversation sends the work
goal, inputs, context, controller reply address, lead, team, relationships,
shared brief and the selected agent's brief. Reuse the same key and arguments
to retry start, direct send or stop. Replay returns the original receipt.
Read the work snapshot for subsequent changes. Creating work and posting routed
messages have no retry key.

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

Restart with the same document and store. A different orchestration ID or
changed setup is rejected. Credentials may rotate outside the document.
A replacement process recovers history and pending publication. Live child
processes do not survive container removal. Start a fresh conversation with a
new key to continue work after replacement.
