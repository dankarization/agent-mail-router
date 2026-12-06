# Read-only polling contract

The existing router tick remains the sole owner of the SQLite checkpoint and
must continue to atomically ingest messages and `next_cursor`. This change adds
no scheduler, extra cursor, background daemon or production configuration.

The snapshot reads UIDVALIDITY and captures UIDNEXT before searching. An unchanged
cursor at UIDNEXT-1 causes no SEARCH or FETCH. For changed mail, a single SEARCH
covers at most 4096 numerical UIDs; at most ten messages are fetched. After all
returned UIDs in that range are fetched, the cursor can safely advance through
expunged/gap UIDs to the range end; otherwise it advances only to the last
fetched UID. `has_more` indicates either an unprocessed result or a remaining
range before the captured boundary. Arrivals after the boundary wait for a later
tick. UIDVALIDITY changes, cursor regression, malformed/out-of-window responses,
fetch failures, and timeouts fail closed without a usable next cursor. This
bounds a compliant server's matching UID count, not a malicious IMAP server's
wire response allocation inside imaplib. Sparse gaps can require multiple ticks.

## Integration for scheduler / queue owner

Call the existing router tick, no more frequently than its run can complete;
avoid overlapping invocations. Honor `has_more` for catch-up, and do not mistake
an empty snapshot or a gap-only cursor advance for absence of pending batches:
the router's `batch()` must still be checked. Only a tick with no available batch
should avoid starting summarization. The snapshot itself uses no model. Keep the
existing runtime lock and transactional `Store.ingest`; a failed snapshot must
not modify its cursor. Do not advance cursor based on a scheduler's copy of state.
The runtime's 18-second snapshot and 27-second tick budgets are compatible with
an interval of 60 seconds in principle; network, lock contention, scheduler
semantics and real mailbox latency have not been measured or changed here.

The repository source manifest and offline check runner's discovery list require
an owner-authorized update to incorporate this source change, this document and
`tests/test_agent_mail_poll.py`; those files are outside the delegated write scope.
