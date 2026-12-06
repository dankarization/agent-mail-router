# Mail delivery worker

See [русское описание lifecycle, границ и плана оператора](mail-integration-status-ru.md).
This is an offline-tested candidate, not an activated scheduler or deployment.

The singleton worker owns context and notification effects only after explicit,
serialized owner transfers. Claims carry unique per-attempt tokens; lost ACK and
abandoned claims are retained unknown with durable provenance and no automatic
replay. `--recover-only` performs recovery without transport. Proven unavailable
routes use the existing fallback; incomplete validation never authorizes fallback.
Gateway history reconciliation remains disabled until attempt-bound evidence and
actual history shape are independently verified.

When aux ownership is transferred, durable fair lanes separately service error
outbox, exact-UID Seen, and authorized work. Per-effect process locks coordinate
legacy entrypoints. A bounded wait for `runtime.lock` avoids synchronized minute
polls starving worker claims. Do not mix old code with new owner/lock semantics.
The disabled 60-second fixture is not an installed schedule: its intake result
still requires the existing trigger/summarizer consumer. Preserve all pending and
unknown states, and verify remote quiescence before any ownership/rollback change.
