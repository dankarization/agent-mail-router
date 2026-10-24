# Mail-only incident watchdog

This optional stdlib helper observes metadata; it does not poll IMAP or change
mail, summaries, cursor, receipts, delivery effects or scheduler definitions.
No arbitrary consumer command, LLM SDK, Gateway agent turn, paid fallback or
agent spawn is implemented. Merely enabling a schedule cannot enable inference.

## Executable cost boundary

**The installed consumer is fail-closed:** `hard_cap_unavailable`, zero model
calls/tokens and zero analyzer tool calls, on healthy checks, repeats, recovery,
incidents, timeouts and budget exhaustion alike. The current agentTurn contract
has timeout/toolsAllow but no enforceable total input+output+reasoning token cap.
Prompt limits, reported usage and post-hoc token estimates are not hard caps.
The 8000/incident, 16000/day, two/day, four read-only tools and 60s limits are
policy ceilings, **not a claim that a functioning bounded LLM analyzer exists**.
This version deliberately implements the authorized fail-closed alternative.

Admission reserves 8000 policy tokens and one decision slot for each of the
first two sustained incidents per Asia/Tbilisi calendar day, although actual
inference usage is zero. Reservation is conservative, never refunded; other
incidents get terminal `daily_budget_block`. No midnight retry of old blocked
incidents, no timeout/unknown retry and no fingerprint-based budget bypass.
`wd_days.tokens` means reserved ceiling, never billed usage. A future enabled
consumer needs a separate reviewed implementation and proof, not a config switch.
A plausible direct provider implementation would need exact provider-matched
input token counting (including hidden framing), a provider-enforced output cap
including reasoning, a fixed model without fallback, a one-request timeout and
no agent loop. No such input-counting contract is verified in this deployment;
there is no working bounded consumer to recommend as already available.

## Observation and incident identity

Run from a separate zero-model scheduler `command` payload. Supply the exact
mail job ID **and** store key; read only that row, never other jobs. This covers
mail scheduler/trigger/model/tool execution failures, disabled jobs, scheduling
errors and >max(1h,3 intervals) inactivity. It reads guarded structural JSON
fields, not payloads, errors, run summaries, mail or credentials. An old
lastRunStatus=error with newer trigger evaluation and consecutiveErrors=0 is
healthy; lastTriggerEval alone is not sufficient when errors remain nonzero.

Read-only/query_only connections project durable runtime error occurrence
counters, pending summary batches, held/pending context and notify effects and
Seen intents. Nighttime pending notify is expected, not a fault. Unreplayed
error fallback journal is detected by size/offset only. Each source projection
has a 2048-row cap and a 2s SQLite VM deadline; source uncertainty becomes
`mail_observation_unavailable`, not healthy recovery. Main invocation has a 25s
alarm. SQLite snapshots are separately consistent; sustained checks absorb
cross-database transients. Health checking is not a global outage guarantee.

First successful observation baselines historical error counters without replay.
Current unresolved structural failures are candidates on subsequent checks.
New runtime error rows/counter increases are events even if their alert was sent.
Stable lanes are scheduler, observer and the five fixed mail components. Outbox
and Seen findings share their matching runtime component lane. An open lane
incident survives all fingerprint/code/scope changes; repeats increment its
counter. A new generation requires at least 900 seconds of continuously observed
health with no intervening failure. Runtime event recovery additionally requires
independent successful mail scheduler activity newer than the observed event.
A provider receipt or sent error counter never resolves an incident. Content
failures cannot be proven healed by a successful poll, so their runtime-event
incidents stay report-only/open: no automatic content-recovery evidence adapter
is installed. Their ledger must not be deleted to force another analysis. Different
simultaneous component failures may be distinct incidents, sharing the daily cap.

A candidate becomes sustained after 300 seconds and at least a later observation.
A transient that recovers before admission uses no decision slot. Scheduling
checks every five minutes is recommended; no check has to invoke a model.
SQLite BEGIN IMMEDIATE + unique open-lane index protects concurrent admission.
Durable terminal decisions precede any delivery; process interruption does not
make an incident eligible again. The WAL ledger uses synchronous FULL and 0600.
Do not remove the ledger to reset budgets or dedup.

## Recovery and notification

**Report-only.** No applicable, pre-authorized automatic repair is safe here.
No resend, cursor reset, DB restore, receipt rewrite, blanket restart, code fix,
deploy, SMTP or model-switch action exists. Normal runtime work remains owned
by its existing helpers. This watchdog does not force a tick or scheduler run.

Each admitted incident publishes one durable error slot through the existing
lifecycle outbox, single-call Telegram adapter and transport-time quiet-hours
gate. If the originating runtime error already has an alert, reuse its exact ID
and receipt/status, including sent, unknown, inflight or rejected. No duplicate
message is created to add analysis. New error alerts themselves explicitly say
unresolved/report-only, exact hard cap unavailable, zero LLM calls and MAIN check
needed, so a normal dispatcher winning the race still conveys the outcome.
The watchdog adds a note before pending delivery when available. A genuine new
generation reusing a historical error fingerprint receives a new slot.
Notification errors are excluded from observation and cannot recurse. Lost ACK
and inflight remain held, never blindly retried; definite 429 uses existing
bounded-backoff delivery, not a model retry. No test sends are required.

A host outage prevents the process running; Gateway/scheduler outage may prevent
scheduled checks. Telegram outage prevents receipt-backed notifications. This is
mail-only low-cost monitoring when its host/scheduler/storage are operational,
not independent no-cost monitoring of those systems themselves.

## CLI and activation ownership

```sh
python3 tools/agent_mail_watchdog.py check --state-dir STATE \
  --scheduler-db SCHEDULER_DB --job-id EXACT_MAIL_JOB --store-key EXACT_STORE
python3 tools/agent_mail_watchdog.py status --state-dir STATE
```

`check` persists observation/admission and publishes to the existing error outbox,
but sends nothing without `--dispatch`. Ordinary `tick --effects` may service
that outbox. A standalone scheduled check should use `--dispatch` to work when
the summarizer cannot start. `status` never dispatches. The main entrypoint does
not accept model, consumer, fallback, shell command or budget-override arguments.

MAIN must validate and apply the private prepared zero-model command job,
read it back, preserve the existing mail job and all trigger state, and check
the first healthy run without injecting synthetic live incidents. Delivery
mode none and failureAlert false prevent scheduler announcements bypassing
quiet hours. No scheduler operation is performed by this repository.

Rollback: MAIN disables only the watchdog schedule, restores only the previous
lifecycle helper, removes/disables the watchdog executable, and retains
watchdog.sqlite3, lifecycle.sqlite3 plus watchdog_notes, error outbox and journals,
mail DB, cursor, originals, accepted summaries and receipts. Never restore an
old database. Re-enabling uses the retained ledger; no reset or baseline replay.
