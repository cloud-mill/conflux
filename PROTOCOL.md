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
   stored. An `updatedAt` above the largest valid stamp is always refused,
   and so is a payload that nests arrays and objects more than 100 levels
   deep (a bound every JSON parser on the way can be relied on to read);
   everything else is the server's policy. Refusals should be
   deterministic.
3. **Merge**: the merge policy sees the record's current version and the
   op, and either produces the next version (`applied {seq}`, receipt
   recorded) or declines (`skipped {reason}`, e.g. an older LWW stamp or a
   put against a tombstone).

Response: `{generation, outcomes: [{opId, result}]}` where result is
`{kind: applied, seq}` or `{kind: skipped|refused, reason}`.

A refused or skipped op does not stop the ops after it, and a later op in
the same push is merged against what the earlier ones made of its record.
Whether the applied ops of one push are stored together or one by one is
the server's choice, and a client cannot tell: if the server fails
part-way the request fails as a whole, the client sends it again
unchanged, and receipts answer for every op that had been stored. (The
reference server decides all the ops of a push and then hands them to its
store in one call, which a durable store commits once.)

A server may limit the size of a request body. A request over the limit is
answered `413` and applies nothing, not even the ops that would have
fitted. The limit must leave room for the largest single op that validation
admits: an op cannot be split, so one that fits no request can never be
delivered. (The reference router accepts bodies of up to 2 MiB; its default
validator admits payloads of up to 512 KiB.)

### GET /v1/changes?since=&limit=

Response: `{generation, changes: [Record], cursor, hasMore}`. Rows are the
latest versions with `seq > since`, ordered by seq. `cursor` is committed
with the rows it describes: resuming from it never skips a change.

`limit` is the most rows the client will take, not a promise of that many.
A server may end a page sooner (the reference server ends one at about
1 MiB of records), as long as it sets `hasMore` and returns at least one
row whenever one exists. A client pages until `hasMore` is false.

### GET /v1/snapshot?after=

One page of the workspace's live records (no tombstones). Response:
`{generation, cursor, records: [Record], hasMore, next}`. The records are
the live ones among the changefeed rows with `seq > after`, in seq order,
as many as the server cares to send at once (the reference server stops at
about 1 MiB, and sends at least one record if there is one to send, however
large). `next` is where the following page starts, and `hasMore` says
whether the changefeed went on past it. A page may be empty and still have
`hasMore` set: that stretch of the feed held only deletions.

The pages are not read at one moment, and need not be. The first page
(`after=0`) carries, as `cursor`, the position the workspace stood at
before the server read any record for it. To read a snapshot, a client:

1. asks for the page after 0 and keeps its `cursor` (the base) and its
   `generation`;
2. while the last page had `hasMore` set and its `next` is below the base,
   asks for the page after `next`, keeping the latest version (by seq) of
   each record;
3. unless the first page was the only one, reads `/v1/changes` from the
   base until `hasMore` is false and applies it on top, tombstones
   included. The cursor it ends on is the snapshot's cursor.

Every record read in step 2 is at least as new as it was at the base, so
whatever step 2 misses or gets too early, step 3 corrects: the result is
the workspace as it was at the end of step 3. A client may also stop step
3 early and resume pulling later from the cursor it reached; nothing it
holds is then older than that cursor says. A page or a pull that reports
another generation than the first page means the workspace was replaced on
the way, and the client starts again from step 1. A server never fills one
page from two generations.

A client does not have to hold what it reads in memory. Nothing in steps 2
and 3 arrives older than a version that arrived before it, so writing each
answer to disk as it comes, a later version over an earlier one and a
tombstone as a removal, gives the same result. The reference client does
that with any snapshot of more than one page, and replaces its record
cache only when step 3 is done.

A first page with `hasMore` false is the whole workspace, exact as of its
`cursor`, and there is nothing more to do.

Without `after` the response is `{generation, cursor, records: [Record]}`:
all live records, read atomically with the cursor and generation, in one
response as large as the workspace. This is the form the endpoint had
before paging, and the two are compatible in both directions. A server
that does not know `after` ignores it and answers in this form, which a
paging client reads as a first page with `hasMore` false. A client that
does not send `after` gets this form from any server.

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

**Bounded pushes.** A push carries ops from the head of the queue, in queue
order and with none passed over: as many as fit the client's bounds on the
number of ops and on the size of the request. The size bound must not
exceed what the server accepts in one request body (nor what a proxy on
the way accepts), or a backlog of large records would form a request that
is turned away every time it is sent. A `413` is an outage like any other
failed request: the client does not drop, split or reorder work because of
it. Ops frozen by an earlier attempt may travel in a different grouping
than they first did, since receipts are per op; their payloads still may
not change.

**Undeliverable ops.** An op that no request can carry must not hold the
queue. That is an op which alone exceeds the client's size bound, or whose
payload nests deeper than validation allows. Sending it would get the
whole request turned away each time, and everything queued behind it would
wait for ever. The client treats such an op as `refused` without sending
it: the op leaves the queue, its payload is kept where the user can get it
back, and the self-repair rule below applies. A client should turn down a
payload that nests too deep when it is written, before it is queued.

**Field-level writes.** A client may offer a write that changes some fields
of a record and keeps the rest. It is captured as a put of the resulting
payload, formed from the record as the replica holds it at the moment of
capture, in the same task that owns replica writes. It never creates a
record: against one that is absent or deleted locally it does nothing.
Nothing about it reaches the wire. It matters most where payloads carry
per-field clocks for a field-merging server (the reference implementation
keeps them in a reserved `_f` member of the payload). There a client stamps
a put by comparing it with the record it holds at capture, so a write
formed this way restamps only the fields it changed, while a put of a copy
read earlier restamps every field that has changed since and so reverts
other replicas' edits. A field the write leaves as it was keeps its clock,
and never takes the stamp of the write: a write must not claim a field it
did not change, or edits two replicas make to different fields would undo
one another.

A version that carries no clocks at all is a whole-record write, so every
field of it, and the absence of every field it lacks, is as old as the
version's `updatedAt`. Both sides read it that way. A client that leaves a
field of such a version untouched stamps it with that `updatedAt`. A
field-merging server that has clocks on one side of a merge only compares
the other side by its `updatedAt`, field by field. This is what lets a
collection take up field clocks while versions, and replicas, from before
are still around: a put without clocks wins the fields it is newer for
and no others, and a stale copy of a field never beats a newer write of
it. (Two versions without clocks are merged by the whole-record policy.)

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
