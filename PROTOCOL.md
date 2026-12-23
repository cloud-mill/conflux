# The Conflux protocol

This document specifies the wire protocol and the behavioral contract that
makes the engine self-healing. The reference implementation lives in
`conflux-server` (HTTP shapes) and `conflux-client` (client obligations);
`conflux-core` holds the shared types.

This is the specification: what a conforming client and server must do.

## Concepts

- **Workspace**: one replicated data set, identified server-side (for the
  HTTP layer, by the authenticated token). All records, cursors and
  generations are scoped to it.
- **Record**: `{collection, id, data, updatedAt, deleted, seq}`. `data` is
  arbitrary JSON (`null` on tombstones). `updatedAt` is an HLC stamp.
  `seq` is the server-assigned changefeed position of this version.
- **Operation**: one client mutation:
  `{opId, collection, id, kind: put|delete, data?, updatedAt, generation}`.
  `opId` is a client-generated idempotency key. An op id is interchangeable
  only with its exact payload: once an op may have been received, its
  payload must never change.
- **Changefeed seq**: a per-workspace monotone counter. Every applied write
  moves its record to a fresh seq, so the feed is *compacted*: reading rows
  with `seq > cursor` yields exactly the latest version of everything that
  changed, tombstones included. The seq keeps increasing across restores.
- **Generation**: a per-workspace counter bumped only by restores
  (wholesale replacement of the workspace). Fresh workspaces start at 1;
  generation 0 marks client work captured before first contact.
- **HLC timestamps**: `wall_ms << 10 | counter`, monotone per replica,
  ratcheted past every observed remote stamp. All u64s on the wire stay
  below 2^53 for JavaScript interoperability, which makes `2^53 - 1` the
  largest valid stamp. A larger value is not a clock reading: a server
  refuses an op that carries one, and a client that meets one anyway (on
  a record from a server that did not) stores the record but never moves
  its own clock to follow it. The clock is part of the replica's durable
  state: after a restart it resumes from the largest valid stamp the
  replica has written or seen, deletions included.

## Endpoints (reference HTTP layer)

All under a mount prefix, JSON bodies, camelCase fields,
`Authorization: Bearer <token>`.

### POST /v1/push

Request: `{clientId, generation, ops: [Operation]}`.

The whole request is fenced first: if `generation` does not match the
workspace generation, the server responds `409 {"generation": current}`
and applies **nothing** (this is what makes rebase of frozen ops safe).

Otherwise each op is answered individually, in order:

1. **Receipt replay**: if `opId` was applied before, answer
   `applied {seq}` with the original seq without re-applying.
2. **Validation**: a refused op answers `refused {reason}` and is never
   stored. An `updatedAt` above the largest valid stamp is always refused;
   everything else is the server's policy. Refusals should be
   deterministic.
3. **Merge**: the merge policy sees the record's current version and the
   op, and either produces the next version (`applied {seq}`, receipt
   recorded) or declines (`skipped {reason}`, e.g. an older LWW stamp or a
   put against a tombstone).

Response: `{generation, outcomes: [{opId, result}]}` where result is
`{kind: applied, seq}` or `{kind: skipped|refused, reason}`.

### GET /v1/changes?since=&limit=

Response: `{generation, changes: [Record], cursor, hasMore}`. Rows are the
latest versions with `seq > since`, ordered by seq. `cursor` is committed
with the rows it describes: resuming from it never skips a change.

### GET /v1/snapshot

Response: `{generation, cursor, records: [Record]}` - all live records (no
tombstones), read atomically with the cursor and generation.

### GET /v1/events

Server-sent events; each message is one JSON `RemoteEvent`:
`{"type":"changed","seq":n}` or
`{"type":"generationChanged","generation":n}`. Events are pure
invalidation signals: clients must treat a missed event as harmless,
because data only ever flows through pulls. Transports synthesize
`{"type":"connected"}` locally on every (re)connect; the server never
sends it.

### Restores

Replacing a workspace (restore from backup) is deliberately not an HTTP
endpoint; it is the `SyncCore::restore` API, to be exposed through the
host application's own admin surface. A restore replaces the rows, bumps
the generation, clears op receipts (pre-restore work must be able to
replay), keeps the seq counter rising, and emits a generation event.

## Client obligations

The engine in `conflux-client` implements these rules; alternative
clients must too.

**Capture.** A local mutation writes the record and enqueues the op in one
atomic store step, stamped with the current HLC time and generation.
Successive edits to one record may coalesce into the record's last queued
op only while that op has never been sent. Capture does not wait for the
network: a mutation made while a request is in flight is captured then,
and takes part in whatever that request's response leads to as queued
work (it is held back from a pull, rebased by an adoption, sent by the
next push).

**Freeze (exact resend).** Before a batch is pushed, its ops are marked
in-flight, persistently. In-flight ops are never coalesced or rewritten:
after a lost response, the retry resends the exact payloads so receipts
stay meaningful. The only permitted change to a frozen op is a generation
restamp, and only because a stale-generation rejection fences the whole
request before anything is applied.

**Serialized catch-up.** One task owns replica writes. A pull applies its
rows and its end cursor in one atomic step, after validating everything it
intends to apply. Rows are applied version-monotonically (`seq` must
increase per record). Remote deletions always apply, even over queued
local work: tombstones win, and skipping one while the cursor passes it
would resurrect the row forever.

**Pending wins the display.** A remote put for a record with queued local
ops does not clobber the local view (a `Resolver` may instead merge, and
then must rewrite the queued op so what the user sees is what will be
pushed). The push settles it server-side and the feed redelivers truth.

**Self-repair rule.** Whenever an op ends *acknowledged but not applied* -
`skipped`, `refused`, or `applied` with a replayed seq at or behind the
replica's cursor - the replica may be showing state the changefeed will
never correct (the authoritative row passed while local intent was
displayed). The client must then repair by pulling a snapshot. These cases
are rare, so the repair can be a full snapshot without a per-record fetch.
The obligation is durable: it is recorded before the op that caused it
leaves the outbox, and cleared only when a snapshot has been adopted, so
that a restart in between does not forget it.

**Generation adoption.** On any generation mismatch (pull body, push 409,
or a generation event) the client pulls a snapshot and, inside one atomic
adoption:

1. never adopts a generation lower than its own, or an equal-generation
   snapshot whose cursor is behind the replica (stale responses);
2. archives, into the local recovery log, the restored rows that queued
   foreign-generation work will overlay (the replay must never destroy the
   only copy of what it replaces);
3. restamps queued ops whose `generation` differs onto the adopted one -
   gated per op, never on a meta transition, because the push 409 path may
   adopt the number before the snapshot lands;
4. replaces the record cache with the snapshot, then overlays still-queued
   local ops so committed edits never visually vanish;
5. flushes immediately, so the replay reaches the server without waiting.

Work stamped generation 0 (captured before first server contact) rebases
silently; it is a first boot, not a restore.

**Outages.** Any transport failure means offline, never data loss: the
queue holds, the app keeps working, and the engine retries with capped
exponential backoff. A retry is a full attempt, including the pull when
there is nothing to push, so an idle replica finds its way back too. A
transport `connected` event short-circuits the wait so recovery is
immediate. Rejected credentials are retried at the slowest rate from the
start.

**Progress.** A push that succeeds must shorten the queue. If the response
settles none of the ops that were sent, or the client cannot record what it
settled, the client treats the attempt as an outage and backs off; it does
not resend at once.

## Invariants (summary)

1. Captured work is never lost silently: it is applied, or archived in the
   recovery log with its full payload.
2. An op id is only ever associated with one payload; retries are
   byte-identical; application is exactly-once per workspace generation.
3. The pull cursor never checkpoints past a change that was not applied
   (rows and cursor commit together; monotonic, atomic).
4. Generations only increase; adopting one is a single atomic transition.
5. Tombstones win within a generation (under the default policies).
6. Convergence: replicas that stop editing and can reach the server reach
   identical record sets, whatever the interleaving of outages, restores,
   refusals and concurrent edits.
