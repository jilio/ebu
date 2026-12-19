# Event Persistence Guide

Complete guide to event persistence, storage, and replay in ebu.

## Table of Contents

- [Overview](#overview)
- [Quick Start](#quick-start)
- [Event Stores](#event-stores)
- [Available Storage Backends](#available-storage-backends)
- [Replay Patterns](#replay-patterns)
- [Retention and Compaction](#retention-and-compaction)
- [Resumable Subscriptions](#resumable-subscriptions)
- [Custom Stores](#custom-stores)
- [Best Practices](#best-practices)

## Overview

ebu includes built-in support for event persistence, enabling:

- **Event Sourcing** - Store all state changes as events
- **Audit Logging** - Keep an immutable log of all actions
- **Message Recovery** - Resume processing after crashes
- **Event Replay** - Rebuild state or reprocess events
- **Debugging** - Analyze event flow in production
- **Integration** - Share events between services via storage

## Quick Start

### Basic Persistence

```go
import (
    "context"
    "fmt"

    eventbus "github.com/jilio/ebu"
)

type UserCreatedEvent struct {
    UserID   string
    Username string
    Email    string
}

func main() {
    // Create a persistent event bus with in-memory store
    store := eventbus.NewMemoryStore()
    bus := eventbus.New(eventbus.WithStore(store))

    // Use the bus normally - persistence is transparently handled
    eventbus.Publish(bus, UserCreatedEvent{
        UserID:   "123",
        Username: "john_doe",
        Email:    "john@example.com",
    })

    // All events are automatically persisted!
}
```

### Checking if Persistence is Enabled

```go
if bus.IsPersistent() {
    fmt.Println("Events are being persisted")
}

// Get the underlying store
store := bus.GetStore()
```

## Event Stores

### MemoryStore

Built-in in-memory store for development and testing:

```go
store := eventbus.NewMemoryStore()
bus := eventbus.New(eventbus.WithStore(store))

// Events are stored in memory
// Note: All data is lost when the process exits
```

`MemoryStore` owns its event envelopes: it copies mutable `Data` and `Metadata`
on append and returns fresh copies from both `Read` and `ReadStream`. Reusing an
input event or modifying a read result cannot rewrite its stored history.

**When to use:**
- Development and testing
- Short-lived processes
- Non-critical event buffering

**NOT for:**
- Production persistence
- Long-term storage
- Critical data

### StoredEvent Structure

Events are stored with an envelope:

```go
type StoredEvent struct {
    Offset    Offset            // Opaque position in the stream
    ID        string            // ULID assigned per publish (dedup/idempotency key)
    Origin    string            // ID of the bus instance that published it
    Type      string            // Event type name (e.g., "main.UserCreatedEvent")
    Data      json.RawMessage   // JSON-encoded event data
    Metadata  map[string]string // Publisher-supplied metadata (see ContextWithMetadata)
    Timestamp time.Time         // When the event was stored
}

// Special offset constants
const (
    OffsetOldest Offset = ""   // Beginning of stream
    OffsetNewest Offset = "$"  // Current end of stream
)
```

The envelope makes at-least-once delivery workable in practice:

- **`ID`** is a ULID minted once per publish, *before* the first `Append`
  attempt — a store that retries a failed append writes the same ID, so
  consumers can deduplicate on it. Handlers of live events can read it with
  `EventIDFromContext(ctx)`; context-aware resumable handlers get the same ID
  through `SubscribeContextWithReplay`.
- **`Origin`** is the publishing bus instance's unique ID (`bus.OriginID()`),
  letting consumers of a shared log tell their own events apart from a
  peer process's.
- **`Metadata`** carries correlation/causation IDs or any other tags:
  attach with `ContextWithMetadata(ctx, map[string]string{...})` at publish,
  read back via `StoredEvent.Metadata` or `MetadataFromContext(ctx)` in
  live and context-aware replay handlers.

All three fields are optional on the wire (`omitempty`, nullable columns), so
streams written by earlier ebu versions or external producers read back with
empty envelope fields.

`OffsetNewest` is a query sentinel, not a durable offset. Every `EventStore`
must resolve it efficiently at call time: `Read` returns no historical events
and returns the current concrete tail as `nextOffset` (or `OffsetOldest` for an
empty stream), without scanning or returning the stream's history. Persist that
concrete `nextOffset`, never the symbolic `"$"`. `ReadStream` likewise yields
no events and terminates; live following belongs to `EventStoreTailer`.

## Available Storage Backends

ebu provides several storage backends:

| Backend | Package | Description |
|---------|---------|-------------|
| MemoryStore | `github.com/jilio/ebu` | In-memory store for development/testing |
| SQLite | `github.com/jilio/ebu/stores/sqlite` | Local persistent storage with WAL mode |
| Durable-Streams | `github.com/jilio/ebu/stores/durablestream` | Remote HTTP-based storage |

### SQLite Store

Production-ready local storage with excellent performance:

```go
import (
    eventbus "github.com/jilio/ebu"
    "github.com/jilio/ebu/stores/sqlite"
)

// Create SQLite store with WAL mode and optimizations
store, err := sqlite.New("./events.db",
    sqlite.WithBusyTimeout(5 * time.Second),
    sqlite.WithStreamBatchSize(1000), // For efficient streaming
)
if err != nil {
    log.Fatal(err)
}
defer store.Close()

// Use with event bus
bus := eventbus.New(eventbus.WithStore(store))
```

SQLite store features:
- WAL mode for better concurrency
- Selectable durability with `WithSynchronous`
- Prepared statements for performance
- Memory-efficient streaming with `ReadStream`
- Automatic schema migrations
- Optional logging and metrics hooks

`ReadStream` uses batched reads, with a default batch size of 1000. Set
`WithStreamBatchSize(n)` to choose a positive batch size; zero and negative values
select the default. Each batch opens a new query, so iteration may observe
concurrent appends and is not a point-in-time snapshot. Breaking out of the range
loop closes the current rows; cancellation and query/iteration failures are
returned through the iterator. Ordinary `Read(ctx, from, 0)` still reads without
a result limit.

#### Durability

Writable file-backed stores run in WAL mode with SQLite's `synchronous=NORMAL`
by default. Commits are atomic and never reordered, and a crashed process loses
nothing it acknowledged; but a power loss or operating-system crash can roll
back the most recent acknowledged commits (`Append`, `SaveOffset`,
`SaveSnapshot`, `TruncateBefore`), because the write-ahead log is synced only
at checkpoints. When an acknowledged write must survive power loss, opt in to
syncing every commit:

```go
store, err := sqlite.New("./events.db",
    sqlite.WithSynchronous(sqlite.SynchronousFull),
)
```

`SynchronousFull` adds one sync to every commit, which bounds the commit rate
on most disks; write in fewer, larger commits when throughput matters. The
guarantee holds only if the storage stack honors sync requests (on macOS,
`fsync` does not flush the drive's cache). The setting applies to every pooled
connection. `OpenReadOnly` stores never write and ignore it; `New` rejects
undeclared modes.

#### Indexed projections

`store.OpenProjection` maintains caller-owned tables (with real SQL indexes)
from any event log: each batch of events is applied in the same transaction
that advances the projection's checkpoint, so every event is applied exactly
once across crashes, the tables are the snapshot, and compaction never rewrites
payloads. Query them through `p.DB()`. See [Indexed Projections](PROJECTIONS.md).

Use `sqlite.OpenReadOnly(path, options...)` to read an existing store without
creating a database, migrating its schema, or changing its journal mode. The
stored schema version must be supported; an uninitialized or incompatible
database is rejected. `WithAutoMigrate(true)` is an error with this constructor.
`Append`, `SaveOffset`, `SaveSnapshot`, and `TruncateBefore` return
`sqlite.ErrReadOnly`. `New` continues to enable WAL and automatic migrations
by default.

Both constructors accept literal filenames, not SQLite URIs: characters such
as `%`, `?`, and `#` are escaped rather than interpreted as options. NUL bytes
are rejected. `New` also accepts the special path `:memory:` for an isolated,
pooled in-memory store; `OpenReadOnly` requires an existing file.

For file-backed stores, every pooled connection uses the same read-side
settings: a 64 MB page cache, memory-backed temporary storage, and up to
256 MB of memory-mapped reads. Both constructors honor `WithBusyTimeout`
(five seconds by default). Read-only connections additionally enforce
`query_only` and do not use the writer's synchronous or immediate-transaction
settings.

Read-only stores use SQLite `mode=ro`, so later commits from a concurrent WAL
writer remain visible. They do not use `immutable=1` and do not provide a fixed
snapshot. SQLite may create or update WAL shared-memory sidecars when directory
permissions allow it. Schema validation happens at open; corruption encountered
in event pages is reported by reads, without an automatic integrity scan or
repair. Applications requiring an entirely immutable filesystem copy must
arrange that separately.

### Durable-Streams Store

Remote storage using the [Durable Streams](https://electric-sql.com/blog/2025/12/09/announcing-durable-streams) protocol - an HTTP-based persistent stream primitive for reliable, resumable, real-time data streaming developed by [Electric](https://electric-sql.com).

This implementation uses the official Go client from the protocol monorepo, [durable-streams/packages/client-go](https://github.com/durable-streams/durable-streams/tree/main/packages/client-go):

```go
import (
    eventbus "github.com/jilio/ebu"
    "github.com/jilio/ebu/stores/durablestream"
)

// Connect to durable-streams server
store, err := durablestream.New(
    "http://localhost:4437/v1/stream",  // server base URL
    "events",                            // stream name
    durablestream.WithTimeout(30 * time.Second),
)
if err != nil {
    log.Fatal(err)
}

// Use with event bus
bus := eventbus.New(eventbus.WithStore(store))

// Events are persisted to the remote server
eventbus.Publish(bus, UserCreatedEvent{UserID: "123"})
```

Durable-streams features:
- HTTP-based protocol for distributed systems
- Official protocol client (zero dependencies)
- Compatible with any durable-streams server implementation
- Configurable timeouts and HTTP client
- Server-assigned opaque offsets
- Projection snapshots (`EventStoreSnapshotter`) on a companion stream
- Opt-in idempotent, fenced producer (`WithProducer`)

Snapshots live on a reserved companion stream (`<stream>.snap` — the
constructor rejects stream paths with that suffix): each `SaveSnapshot`
appends one record atomically, and `LoadSnapshot` returns the newest record
for the id (last-write-wins), so a cold-starting follower can
`LoadSnapshotFrom` + `FollowFrom(offset)` instead of replaying the whole
history. The store does **not** implement `EventStoreTruncator`: the Durable
Streams protocol has no client-initiated trim — retention is the server's
policy. The main stream may be head-trimmed once snapshots cover the trimmed
prefix; the companion stream must **not** be head-trimmed (no earliest-offset
discovery in the protocol — `LoadSnapshot` fails loudly on a trimmed head),
though expiring it whole is safe and reads as "no snapshot". See the package
documentation for details.

#### Idempotent, fenced producers

By default every `Append` is an independent POST and a retry whose first
attempt was committed (but whose response was lost) stores the event twice;
consumers deduplicate on `Event.ID`. `WithProducer` switches the store to the
protocol's idempotent producer (Producer-Id / Producer-Epoch / Producer-Seq):

```go
store, err := durablestream.New(baseURL, "orders",
    durablestream.WithProducer("orders-writer", epoch),
)
```

- **Retries are written once.** Retries reuse the append's sequence number, so
  the server recognizes a retry of a committed attempt and does not write it
  again. Such a deduplicated append reports no offset; `Append` recovers the
  exact offset after the event by reading from the store's previous
  acknowledged offset and finding the event by its ID. If another writer's
  events follow it in the same read chunk, no offset both covers the event and
  skips nothing later, so `Append` returns `ErrProducerIndeterminate` although
  the event is stored (as it does if that read fails); consumers still
  deduplicate on `Event.ID`.
- **Ownership comes only from an acknowledged sequence 0.** A store whose
  first acknowledged append in its epoch is a later number (because an
  earlier append's outcome was lost) cannot tell whether the epoch's first
  numbers were its own. That append succeeds, but afterwards the store stops
  with a sticky `ErrProducerIndeterminate` (open a new `Store` with a newer
  epoch) or, with auto-claim, claims a fresh epoch.
- **A duplicate is success only when it is provably this event's.** That
  requires an earlier attempt of the event that may have landed, a store that
  owns its epoch, and a sequence number no earlier request of the store
  carried. A duplicate with no possibly landed attempt is another writer's
  event (`ErrProducerConflict`, or a claim with auto-claim); any other
  duplicate is `ErrProducerIndeterminate`, never success. When the exact
  offset is recovered by reading, an event ID that occurs more than once makes
  the appended copy ambiguous (indeterminate), and the read stops at the tail
  captured beforehand, so a busy stream cannot keep it running; a read that
  ends before that tail proves nothing (indeterminate). The read is linear in
  what was appended since the store's previous acknowledgement and runs while
  the store's appends wait.
- **Stale writers are fenced.** Once the server has accepted an append with a
  higher epoch for the same producer ID, appends from an older epoch fail with
  `durablestream.ErrProducerFenced` (`*ProducerFencedError` carries both
  epochs) and nothing is written. Fencing is permanent for that `Store`.
- **Every live instance needs its own, newer epoch.** Pass one that is strictly
  greater than any earlier instance's (a lease generation, a durable counter),
  or add `WithProducerAutoClaim()` to claim the next free epoch from the server
  at the first append: the newest instance then wins. Claiming happens only
  before the store's first accepted append, so two live instances cannot keep
  taking the producer from each other. `ProducerEpoch` reports the epoch in use.
  Reusing an old epoch is reported as `ErrProducerConflict` (or
  `ErrProducerIndeterminate`) instead of the event being discarded as a
  duplicate.
- **Appends are serialized per store**, because sequence numbers must reach the
  server in order: one append is in flight at a time, retries and backoff
  included, which bounds a store's append rate by the server round trip. A
  queued `Append` gives up when its context ends. When an
  `Append` gives up, its sequence number may or may not have been committed;
  the next append learns which from the server (a 409 naming the expected
  number, or a 400 while a new epoch is not yet established) and renumbers its
  event, so a failed first append never wedges the store.
- **An event is never re-sent under another number or epoch while an earlier
  attempt of it may still arrive.** A timed-out request can reach the server
  later; had the event been renumbered meanwhile, the late request would store
  it a second time. Such an `Append` returns `ErrProducerIndeterminate`
  instead, and the next append renumbers normally.
- **A conflict before ownership is permanent.** A store that finds its epoch in
  use before its first accepted append never takes that epoch over: without
  auto-claim every later `Append` returns the same `ErrProducerConflict`; with
  auto-claim the next `Append` claims a fresh epoch.
- **Abandoned requests are the limit of exactly-once.** A request abandoned by
  an earlier `Append` can still arrive after the next append took its number;
  the server then keeps whichever arrived first and drops the other as a
  duplicate (the later append fails rather than reporting success). And
  because an `Append` error is indeterminate, a caller that retries an event
  whose timed-out attempt did land writes it twice. Exactly-once holds for
  acknowledged appends; consumers still deduplicate on `Event.ID`.

Exactly-once within an epoch depends on the server committing producer state
atomically with the data (the protocol's atomicity requirement). Snapshots on
the companion stream are not fenced. Plain stores send no producer headers and
behave as before.

## Replay Patterns

### Basic Replay

Replay all events from a specific offset:

```go
ctx := context.Background()

err := bus.Replay(ctx, eventbus.OffsetOldest, func(event *eventbus.StoredEvent) error {
    fmt.Printf("Offset %s: %s at %v\n",
        event.Offset, event.Type, event.Timestamp)

    // Process the event
    return nil
})

if err != nil {
    log.Fatal(err)
}
```

### Type-Safe Replay

Use `EventType` helper for type-safe event handling:

```go
import (
    "encoding/json"
    eventbus "github.com/jilio/ebu"
)

bus.Replay(ctx, eventbus.OffsetOldest, func(event *eventbus.StoredEvent) error {
    switch event.Type {
    case eventbus.EventType(UserCreatedEvent{}):
        var user UserCreatedEvent
        if err := json.Unmarshal(event.Data, &user); err != nil {
            return err
        }
        // Process user event
        fmt.Printf("User created: %s\n", user.Username)

    case eventbus.EventType(OrderCreatedEvent{}):
        var order OrderCreatedEvent
        if err := json.Unmarshal(event.Data, &order); err != nil {
            return err
        }
        // Process order event
        fmt.Printf("Order created: %s\n", order.OrderID)
    }

    return nil
})
```

For any event written to durable storage, implement `TypeNamer` with an
immutable, globally unique name. The default reflection name includes only
the declared package name, not its full import path, so it may change during a
refactor or collide with an unrelated package. A persistent bus rejects
conflicting Go types across append attempts, subscriptions, and typed upcast
endpoints. An `Append` error can be ambiguous—a remote store may commit before
its acknowledgement is lost—so the bus retains that type's wire-name claim
once the call is attempted. The same Go type can retry, but a colliding type is
rejected for the bus's lifetime. This is per bus; producers in other processes
must still coordinate globally unique names.

### Replay with Upcasting

Automatically transform old event versions during replay:

```go
// Old V1 events are automatically upcasted to V2
bus.ReplayWithUpcast(ctx, eventbus.OffsetOldest, func(event *eventbus.StoredEvent) error {
    // event.Type and event.Data are transformed. ID, Origin, Metadata,
    // Offset, and Timestamp are preserved from the original envelope.
    if event.Type == eventbus.EventType(UserCreatedV2{}) {
        var user UserCreatedV2
        json.Unmarshal(event.Data, &user)
        // Process as V2, even if originally V1!
    }
    return nil
})
```

For raw, string-keyed migrations registered with `RegisterUpcastFunc` or
`WithUpcast`, the callback must return exactly the `toType` declared at
registration. The registry owns the chain topology; returning a different or
empty type fails replay with `*UpcastContractError` instead of silently
rewriting the chain or delivering the original schema:

```go
err := eventbus.RegisterUpcastFunc(bus, "user.created.v1", "user.created.v2",
    func(data json.RawMessage) (json.RawMessage, string, error) {
        migrated, err := migrateUserCreated(data)
        return migrated, "user.created.v2", err // Must match the declared toType.
    })
if err != nil {
    log.Fatal(err)
}

err = bus.ReplayWithUpcast(ctx, eventbus.OffsetOldest, replayHandler)
var contractErr *eventbus.UpcastContractError
if errors.As(err, &contractErr) {
    log.Printf("invalid upcast %s -> %s: returned %s",
        contractErr.FromType, contractErr.DeclaredType, contractErr.ReturnedType)
}
```

Typed `RegisterUpcast` derives both endpoints and the returned type from its Go
signature, so this runtime contract check is specific to raw callbacks.

### Replay from Specific Offset

Replay events starting from a specific offset:

```go
// Read events to find a starting point
events, nextOffset, _ := store.Read(ctx, eventbus.OffsetOldest, 100)

// Continue reading from where we left off
bus.Replay(ctx, nextOffset, func(event *eventbus.StoredEvent) error {
    // Process events after the first 100
    return nil
})
```

## Retention and Compaction

Stores implementing `eventbus.EventStoreTrimmer` (`MemoryStore` and the SQLite
store) bound a log with a `RetentionPolicy`. Offsets of retained events never
change and removed offsets are never reused, so checkpoints, subscriptions and
replication positions stay valid:

```go
result, err := store.Trim(ctx, eventbus.RetentionPolicy{
    OlderThan:       time.Now().Add(-retention), // age
    MaxEvents:       1_000_000,                  // total count
    MaxBytes:        10 << 30,                   // total size of event Data
    PartitionKey:    "stream",                   // an event Metadata key
    MaxPerPartition: 10_000,                     // count per partition
})
```

Every rule is optional; a zero policy removes nothing and reports the current
boundary. Run `Trim` periodically — it is a maintenance operation, not a
per-append hook. ebu has no default policy: retention is always the caller's
choice.

| Rule | Removes | A reader behind the removed events |
|------|---------|------------------------------------|
| `Through` | every event at or before an offset | gets `ErrOffsetTrimmed` |
| `OlderThan` | the oldest events, in log order, with a `Timestamp` before the cutoff; stops at the first event that is not older, so clock skew never punches holes | gets `ErrOffsetTrimmed` |
| `MaxEvents` | all but the newest N events | gets `ErrOffsetTrimmed` |
| `MaxBytes` | all but the newest events whose `Data` payloads total at most N bytes; stops at the first event that does not fit, so an event larger than N is removed even when it is the newest | gets `ErrOffsetTrimmed` |
| `MaxPerPartition` | all but the newest N events of each `Metadata[PartitionKey]` value (events without the key form one partition) | is not told: like key-based log compaction, it observes only what remains |

The first four rules remove a *prefix*; the store records the newest event they
removed (`TrimResult.TrimmedThrough`). `Read`, `ReadStream` (and with Durable
Streams, `Tail`) from an older concrete offset then fail with a clear gap
signal instead of silently skipping events:

```go
events, next, err := store.Read(ctx, checkpoint, 100)
var trimmed *eventbus.OffsetTrimmedError
if errors.As(err, &trimmed) { // errors.Is(err, eventbus.ErrOffsetTrimmed)
    // Events after checkpoint are gone. Rebuild from a snapshot, or
    // acknowledge the gap and continue from trimmed.ResumeFrom.
}
```

Reading from `OffsetOldest` is never an error; it starts at the oldest retained
event. Once `Trim` has removed every event, `OffsetNewest` resolves to the trim
boundary, so a checkpoint saved then still detects later gaps. A store that has
never held an event resolves `OffsetNewest` to `OffsetOldest` (the `EventStore`
contract), and a checkpoint equal to `OffsetOldest` is never reported as a gap.
The SQLite store persists such a checkpoint as the concrete position zero, which
is checked; with other stores, take the checkpoint after the first event when a
reader must detect trimming from the very start. The condition is
permanent for that offset, so consumers that retry reads (`Follow`, `Mirror`,
resumable subscriptions) report it on every attempt until the checkpoint is
moved. Retention never consults subscriptions or snapshots: bound `Through` by
the checkpoints that must stay readable.

Releases before retention existed (v0.20.1 and earlier) do not know the
boundary: when they read a trimmed SQLite store from an offset behind the
trimmed prefix, they silently skip the removed events. Upgrade every reader of a
store before trimming it.

Attach the partition key when publishing:

```go
ctx = eventbus.ContextWithMetadata(ctx, map[string]string{"stream": streamID})
eventbus.PublishContext(bus, ctx, event)
```

`MaxBytes` counts an event's size as the length in bytes of its `Data`
payload, exactly as appended. The type, ID, origin, metadata, timestamp and the
store's own per-event overhead are not counted, so the store's footprint
exceeds the limit by that overhead; combine it with `MaxEvents` to bound both.

In SQLite, `Through` is an indexed lookup, `OlderThan` scans only the events
it removes (plus one), `MaxEvents` steps over the N newest events, `MaxBytes`
reads the size of only the events it removes (plus one), and
`MaxPerPartition` scans the retained log once. `MaxBytes` keeps the total
payload size in an `ebu_data_bytes` table that triggers update on every
insert, delete and payload update, so it never sums the log. The first
`MaxBytes` trim on a database creates that table and its triggers and sums the
existing payloads once, reading their lengths from SQLite's record headers
without loading the payloads; databases that never trim by size are unchanged.
Once installed, every append also updates that one-row total, and earlier
releases that append to the same file keep it current through the triggers. A `Trim` runs in one write
transaction and delays appends to the same file while it runs, so a first
`OlderThan` pass over a large backlog, or a partition pass over a large log,
belongs in a quiet period (or can be split by trimming `Through` stepwise).
A zero policy is a query that takes no write lock. Freed pages are reused by
later appends. The retention boundary is kept in a table created by the first
`Trim` that removes or could remove events, so databases that never trim are
unchanged, and the schema version stays readable by earlier releases.

`EventStoreTruncator.TruncateBefore` keeps its earlier, silent semantics and
records no boundary; `Trim(ctx, RetentionPolicy{Through: offset})` is the
gap-signaling equivalent. Durable Streams has no client-initiated trim — its
retention is server policy — but a read below the server's retained head is
reported as `ErrOffsetTrimmed` (with `ResumeFrom` = `OffsetOldest`).

### Snapshot and compact a materializer

A `state.Materializer` can snapshot its collections and drop the log prefix the
snapshot covers in one call. Offsets after the snapshot ID are checkpoints of
other readers of the same log; the log is trimmed only through the oldest of
them and the snapshot:

```go
result, err := mat.Compact(ctx, store, "users", followerCheckpoint)
// result.Snapshot: the snapshot's offset; result.Through: trimmed through.

// Cold start: snapshot + tail.
from, err := mat.LoadSnapshotFrom(ctx, store, "users")
err = mat.Replay(ctx, bus, from)
```

`Compact` saves the snapshot before removing anything and uses `Trim` when the
store supports it (so readers left behind get `ErrOffsetTrimmed`), else
`TruncateBefore`.

## Resumable Subscriptions

Subscribe with automatic offset tracking and at-least-once delivery:

```go
type EmailNotification struct {
    To      string
    Subject string
    Body    string
}

func main() {
    store := eventbus.NewMemoryStore()
    bus := eventbus.New(eventbus.WithStore(store))

    // Subscribe with offset tracking and the persisted event envelope.
    err := eventbus.SubscribeContextWithReplay(ctx, bus, "email-sender",
        func(deliveryCtx context.Context, event EmailNotification) {
            eventID, _ := eventbus.EventIDFromContext(deliveryCtx)
            sendEmailOnce(eventID, event.To, event.Subject, event.Body)
            // Offset is automatically saved after successful handling
        })

    if err != nil {
        log.Fatal(err)
    }

    // After restart, the subscription resumes from its last checkpoint.
    // A crash between the side effect and checkpoint can redeliver one or
    // more events, so the handler must be idempotent.
}
```

### How Resumable Subscriptions Work

1. **First Run**: Subscription starts from `OffsetOldest`, replays all historical events
2. **Normal Operation**: New events are handled as they're published
3. **After Crash**: On restart, resumes from last successfully processed offset
4. **Offset Tracking**: Offset is saved after each successful event handling

Resumable subscriptions consume `EventStore` toward a concrete, bounded tail
barrier in their live phase too, using finite requested batch targets. A store
may exceed a target only when it must return an indivisible chunk to preserve a
safe resume token. When such a chunk crosses the captured barrier without
exposing that exact token, `EventStoreOffsetComparer` lets the coordinator stop
at the chunk's actual resume token. The handler may receive that one indivisible
chunk's concurrent post-barrier events, but the drain will not chase later
chunks. The handler receives a fresh decode of the persisted JSON plus its
stored envelope—not pointer identity, unexported/`json:"-"` fields, or other
transient properties of the object passed to `Publish`. An append failure that
leaves no durable record therefore produces no resumable delivery. An `Append`
error may instead follow a successful remote commit; that record can still be
delivered now or during a later replay. Use ordinary `Subscribe` when the exact
in-memory, best-effort callback contract is required.

In default delivery mode, every persisted publish wakes active resumable
coordinators across concrete handler shards. This is necessary when a stored V1
event upcasts into a V2 subscription (and when a publish context was cancelled
after a store accepted the record): the coordinator scans the durable envelope
rather than relying on the publisher's original Go type. `WithLogDelivery`
keeps this wake behind `Follow`, preserving its log-only delivery boundary.

The coordinator will not let a newer offset pass a blocked or panicking older
event. Concurrent and same-type reentrant publishes are coalesced to avoid
deadlock, so under contention a publisher may return before this particular
resumable handler drains its event; `bus.Wait()` and `Shutdown` wait for the
scheduled drain. Setup completes its fixed initial tail synchronously. When a
local signal is already pending at handoff, the tracked background drain
performs the second catch-up pass, so continuous local publishing cannot starve
`SubscribeWithReplay` from returning; call `bus.Wait()` when that concurrent
catch-up must be complete before the next operation. A live drain failure keeps
its wake-up pending and retries with capped exponential backoff; clearing the
subscription cancels any delayed retry.

`Async()` and `Once()` are rejected for resumable subscriptions: safe durable
checkpointing requires synchronous handler completion, and one-time delivery
has no coherent restart behavior. `LoadOffset` errors abort subscription setup
instead of being mistaken for a new subscription. Handler panics are recovered,
reported through the configured panic/observability hooks, and abort replay
without advancing the failing event's offset.

Subscription IDs must be non-empty. After setup succeeds, an ID remains
reserved for the `EventBus`'s lifetime; create a new bus to restart it. Failed
setup releases the reservation so the same ID can be retried on that bus. The
same bus also rejects an overlapping durable `Follow` owner; `Follow` releases
its active reservation when the call returns. The bus cannot coordinate another
process, so use one process per ID unless the store adds an external lease.

### Multiple Subscriptions

Different subscriptions track offsets independently:

```go
// Email sender tracks its own offset
eventbus.SubscribeWithReplay(ctx, bus, "email-sender", emailHandler)

// Analytics tracker tracks separately
eventbus.SubscribeWithReplay(ctx, bus, "analytics", analyticsHandler)

// If email-sender crashes, it resumes from its last offset
// Analytics continues unaffected
```

## Custom Stores

### EventStore Interface

Implement this interface for custom storage backends. Persist the whole
envelope — `ID`, `Origin`, and `Metadata` alongside `Type`/`Data`/`Timestamp`
— and copy it back onto the `StoredEvent`s you return, or consumers lose
their deduplication and correlation keys (the bundled stores all do this;
the Postgres example below predates the envelope and stores only the core
fields):

```go
// EventStore is the core interface (2 methods)
type EventStore interface {
    // Append stores an event and returns a store-issued resume token.
    // Tokens need not be numeric or unique per event; a chunk may share one.
    // An error can be ambiguous: the remote commit may already exist.
    // Use Event.ID as the idempotency key for internal retries.
    Append(ctx context.Context, event *Event) (Offset, error)

    // Read returns events starting after the given offset
    // Use OffsetOldest to read from the beginning. OffsetNewest must
    // efficiently return no events and the current concrete tail.
    // A positive limit is a requested batch target; a store may exceed it
    // only to keep an indivisible resume-token unit intact. Zero means no limit.
    Read(ctx context.Context, from Offset, limit int) ([]*StoredEvent, Offset, error)
}

// SubscriptionStore is optional, for tracking subscription offsets
type SubscriptionStore interface {
    SaveOffset(ctx context.Context, subscriptionID string, offset Offset) error
    LoadOffset(ctx context.Context, subscriptionID string) (Offset, error)
}

// SubscriptionStoreLookup is optional but required when a durable Follow
// combines a custom checkpoint store with a first-run FollowFrom value other
// than OffsetOldest. OffsetOldest is itself a valid saved token, so LoadOffset
// alone cannot distinguish it from an absent checkpoint.
type SubscriptionStoreLookup interface {
    LookupOffset(ctx context.Context, subscriptionID string) (offset Offset, found bool, err error)
}

// EventStoreStreamer is optional, for memory-efficient streaming
type EventStoreStreamer interface {
    ReadStream(ctx context.Context, from Offset) iter.Seq2[*StoredEvent, error]
}

// EventStoreOffsetComparer is required only when one indivisible Read unit
// can cross a concrete tail without exposing that exact token in its result.
type EventStoreOffsetComparer interface {
    // Compare concrete, same-store tokens: negative, zero, or positive.
    // OffsetOldest is valid; OffsetNewest must return an error.
    CompareOffsets(left, right Offset) (int, error)
}
```

The interface uses opaque string offsets instead of integer positions, allowing
for remote storage backends with non-sequential identifiers. A custom store must
still implement the `OffsetNewest` sentinel contract above; resumable
subscriptions use that concrete tail as a bounded replay handoff. Do not compare
opaque tokens inside the bus or generic application code. When a store's
smallest resume-safe unit can cross the handoff without returning its exact
token, implement `EventStoreOffsetComparer` with that store protocol's ordering
rule. The coordinator will finish that one crossing unit and stop at its actual
resume token. Stores whose reads always expose the exact captured token do not
need the optional interface.

Every `StoredEvent.Offset` returned by `Read` or yielded by `Tail` must also be
safe to checkpoint immediately after that event. Resuming from it may redeliver
an already completed event or chunk, but must never skip a later event. If a
protocol exposes only chunk boundaries, give non-last members the read-from
(chunk-start) token and only the last member the chunk-end token. Do not attach
the chunk-end token to every member: a crash after the first handler would then
skip the unfinished suffix.

### PostgreSQL Example

```go
import (
    "context"
    "database/sql"
    "fmt"
    "strconv"

    eventbus "github.com/jilio/ebu"
    _ "github.com/lib/pq"
)

type PostgresStore struct {
    db *sql.DB
}

func NewPostgresStore(connectionString string) (*PostgresStore, error) {
    db, err := sql.Open("postgres", connectionString)
    if err != nil {
        return nil, err
    }

    // Create tables
    _, err = db.Exec(`
        CREATE TABLE IF NOT EXISTS events (
            position BIGSERIAL PRIMARY KEY,
            type TEXT NOT NULL,
            data JSONB NOT NULL,
            timestamp TIMESTAMP NOT NULL
        );

        CREATE TABLE IF NOT EXISTS subscriptions (
            subscription_id TEXT PRIMARY KEY,
            position BIGINT NOT NULL
        );
    `)
    if err != nil {
        return nil, err
    }

    return &PostgresStore{db: db}, nil
}

func (p *PostgresStore) Append(ctx context.Context, event *eventbus.Event) (eventbus.Offset, error) {
    var position int64
    err := p.db.QueryRowContext(ctx, `
        INSERT INTO events (type, data, timestamp)
        VALUES ($1, $2, $3)
        RETURNING position
    `, event.Type, event.Data, event.Timestamp).Scan(&position)

    if err != nil {
        return "", err
    }
    return eventbus.Offset(strconv.FormatInt(position, 10)), nil
}

func (p *PostgresStore) tailOffset(ctx context.Context) (eventbus.Offset, error) {
    var position int64
    err := p.db.QueryRowContext(ctx,
        "SELECT COALESCE(MAX(position), 0) FROM events").Scan(&position)
    if err != nil {
        return eventbus.OffsetOldest, err
    }
    if position == 0 {
        return eventbus.OffsetOldest, nil
    }
    return eventbus.Offset(strconv.FormatInt(position, 10)), nil
}

func (p *PostgresStore) Read(ctx context.Context, from eventbus.Offset, limit int) ([]*eventbus.StoredEvent, eventbus.Offset, error) {
    if from == eventbus.OffsetNewest {
        tail, err := p.tailOffset(ctx)
        return nil, tail, err
    }

    var fromPos int64
    if from != eventbus.OffsetOldest {
        parsed, err := strconv.ParseInt(string(from), 10, 64)
        if err != nil {
            return nil, from, fmt.Errorf("parse event offset %q: %w", from, err)
        }
        fromPos = parsed
    }

    var query string
    var args []interface{}

    if limit <= 0 {
        query = "SELECT position, type, data, timestamp FROM events WHERE position > $1 ORDER BY position"
        args = []interface{}{fromPos}
    } else {
        query = "SELECT position, type, data, timestamp FROM events WHERE position > $1 ORDER BY position LIMIT $2"
        args = []interface{}{fromPos, limit}
    }

    rows, err := p.db.QueryContext(ctx, query, args...)
    if err != nil {
        return nil, from, err
    }
    defer rows.Close()

    var events []*eventbus.StoredEvent
    var lastOffset eventbus.Offset = from

    for rows.Next() {
        var position int64
        event := &eventbus.StoredEvent{}
        if err := rows.Scan(&position, &event.Type, &event.Data, &event.Timestamp); err != nil {
            return nil, from, err
        }
        event.Offset = eventbus.Offset(strconv.FormatInt(position, 10))
        events = append(events, event)
        lastOffset = event.Offset
    }

    return events, lastOffset, rows.Err()
}

func (p *PostgresStore) SaveOffset(ctx context.Context, subscriptionID string, offset eventbus.Offset) error {
    if offset == eventbus.OffsetNewest {
        tail, err := p.tailOffset(ctx)
        if err != nil {
            return err
        }
        offset = tail
    }

    var position int64
    if offset != eventbus.OffsetOldest {
        parsed, err := strconv.ParseInt(string(offset), 10, 64)
        if err != nil {
            return fmt.Errorf("parse subscription offset %q: %w", offset, err)
        }
        position = parsed
    }
    _, err := p.db.ExecContext(ctx, `
        INSERT INTO subscriptions (subscription_id, position)
        VALUES ($1, $2)
        ON CONFLICT (subscription_id) DO UPDATE SET position = $2
    `, subscriptionID, position)

    return err
}

func (p *PostgresStore) LoadOffset(ctx context.Context, subscriptionID string) (eventbus.Offset, error) {
    var position int64
    err := p.db.QueryRowContext(ctx,
        "SELECT position FROM subscriptions WHERE subscription_id = $1",
        subscriptionID).Scan(&position)

    if err == sql.ErrNoRows {
        return eventbus.OffsetOldest, nil
    }
    if err != nil {
        return eventbus.OffsetOldest, err
    }

    return eventbus.Offset(strconv.FormatInt(position, 10)), nil
}

// Usage
func main() {
    store, err := NewPostgresStore("postgres://user:pass@localhost/eventstore")
    if err != nil {
        log.Fatal(err)
    }

    bus := eventbus.New(eventbus.WithStore(store))
    // Events are now persisted to PostgreSQL!
}
```

### SQLite Example

For SQLite storage, use the official `stores/sqlite` package:

```go
import (
    eventbus "github.com/jilio/ebu"
    "github.com/jilio/ebu/stores/sqlite"
)

func main() {
    // Create SQLite store with default options
    store, err := sqlite.New("./events.db")
    if err != nil {
        log.Fatal(err)
    }
    defer store.Close()

    // Or with custom options
    store, err := sqlite.New("./events.db",
        sqlite.WithBusyTimeout(10 * time.Second),
        sqlite.WithAutoMigrate(true),
        sqlite.WithStreamBatchSize(1000),
        sqlite.WithLogger(myLogger),
        sqlite.WithMetricsHook(myMetrics),
    )
    if err != nil {
        log.Fatal(err)
    }
    defer store.Close()

    bus := eventbus.New(eventbus.WithStore(store))
    // Events are now persisted to SQLite!
}
```

The SQLite store includes:
- Automatic schema migrations
- WAL mode for better concurrency
- Prepared statements for performance
- Memory-efficient streaming via `ReadStream`
- Configurable batch sizes for large datasets

## Persistence Configuration

### Error Handling

Set a custom error handler for persistence failures:

```go
bus := eventbus.New(
    eventbus.WithStore(store),
    eventbus.WithPersistenceErrorHandler(func(event any, eventType reflect.Type, err error) {
        log.Printf("Failed to persist %v: %v", eventType, err)
        // Send to error tracking service, retry queue, etc.
    }),
)

// Can also be set at runtime
bus.SetPersistenceErrorHandler(func(event any, eventType reflect.Type, err error) {
    metrics.Increment("persistence.errors")
})
```

### Persistence Timeout

Set a timeout for store operations:

```go
bus := eventbus.New(
    eventbus.WithStore(store),
    eventbus.WithPersistenceTimeout(5 * time.Second),
)
```

## Best Practices

### 1. Handle Persistence Errors

```go
bus.SetPersistenceErrorHandler(func(event any, eventType reflect.Type, err error) {
    // Log the error
    log.Printf("Persistence error for %v: %v", eventType, err)

    // Send to dead letter queue
    dlq.Send(event, err)

    // Alert monitoring
    alerts.Send("Event persistence failed", err)
})
```

### 2. Use Resumable Subscriptions

For critical event processing:

```go
// BAD - events missed after crash
eventbus.Subscribe(bus, criticalHandler)

// GOOD - resumes after crash
eventbus.SubscribeWithReplay(ctx, bus, "critical-processor", criticalHandler)
```

### 3. Implement Proper Indexing

For database stores, create indexes on frequently queried fields:

```sql
-- PostgreSQL
CREATE INDEX idx_events_position ON events(position);
CREATE INDEX idx_events_type ON events(type);
CREATE INDEX idx_events_timestamp ON events(timestamp);
```

### 4. Consider Event Retention

Bundled stores support `Trim` with a `RetentionPolicy` (see
[Retention and Compaction](#retention-and-compaction)). A custom store can
implement `EventStoreTrimmer`, or archive and clean up old events itself:

```go
// Archive events older than 90 days
func archiveOldEvents(store *PostgresStore) error {
    cutoff := time.Now().AddDate(0, 0, -90)
    _, err := store.db.Exec(`
        INSERT INTO events_archive SELECT * FROM events WHERE timestamp < $1;
        DELETE FROM events WHERE timestamp < $1;
    `, cutoff)
    return err
}
```

### 5. Test Recovery Scenarios

```go
func TestSubscriptionResumption(t *testing.T) {
    store := eventbus.NewMemoryStore()
    bus := eventbus.New(eventbus.WithStore(store))

    // Publish some events
    for i := 0; i < 10; i++ {
        eventbus.Publish(bus, TestEvent{ID: i})
    }

    // Subscribe and process 5 events
    count := 0
    err := eventbus.SubscribeWithReplay(ctx, bus, "test",
        func(event TestEvent) {
            count++
            if count == 5 {
                panic("simulate crash")
            }
        })
    if err == nil {
        t.Fatal("expected recovered handler panic")
    }

    // Resume subscription. The event whose handler panicked was not
    // checkpointed, so it is delivered again (at-least-once).
    err = eventbus.SubscribeWithReplay(ctx, bus, "test",
        func(event TestEvent) {
            // Process the remaining history idempotently.
        })
    if err != nil {
        t.Fatal(err)
    }
}
```

## Use Cases

### Event Sourcing

```go
type AccountOpened struct{ AccountID, CustomerID string }
type MoneyDeposited struct{ AccountID string; Amount float64 }
type MoneyWithdrawn struct{ AccountID string; Amount float64 }

// Rebuild account state from events
func rebuildAccount(bus *eventbus.EventBus, accountID string) (*Account, error) {
    account := &Account{ID: accountID}

    err := bus.Replay(ctx, eventbus.OffsetOldest, func(event *eventbus.StoredEvent) error {
        switch event.Type {
        case eventbus.EventType(MoneyDeposited{}):
            var e MoneyDeposited
            json.Unmarshal(event.Data, &e)
            if e.AccountID == accountID {
                account.Balance += e.Amount
            }
        case eventbus.EventType(MoneyWithdrawn{}):
            var e MoneyWithdrawn
            json.Unmarshal(event.Data, &e)
            if e.AccountID == accountID {
                account.Balance -= e.Amount
            }
        }
        return nil
    })

    return account, err
}
```

### Audit Trail

```go
// All events are automatically stored for audit purposes
bus := eventbus.New(eventbus.WithStore(postgresStore))

// Query audit trail
events, _, _ := postgresStore.Read(ctx, eventbus.OffsetOldest, 0)
for _, event := range events {
    fmt.Printf("%v: %s - %s\n", event.Timestamp, event.Type, event.Data)
}
```

### Event Replay for Testing

```go
// Capture production events
productionStore := NewPostgresStore(prodConnection)

// Replay in test environment
testBus := eventbus.New()
events, _, _ := productionStore.Read(ctx, eventbus.OffsetOldest, 0)

// Replay events to test new handler logic
testBus.Replay(ctx, eventbus.OffsetOldest, func(event *eventbus.StoredEvent) error {
    // Test new behavior against real events
    return nil
})
```

## Replication acknowledgement and durability

`Replicator` can wait until a local append's entire prefix has been acknowledged
by another EventStore and checkpointed. This supports an asynchronous default and
per-operation confirmed writes without changing the local write format. Its
positions are source offsets scoped by relationship ID and log generation.

A successful destination Append carries that store's guarantees: MemoryStore is
not durable, SQLite's default WAL `synchronous=NORMAL` is not a
destination-power-loss guarantee for the latest commit (use
`sqlite.WithSynchronous(sqlite.SynchronousFull)`), and a remote
acknowledgement depends on server storage configuration. Use a destination
outside the source worker's failure domain and configure its acknowledgement
policy explicitly. Replication cannot strengthen an acknowledgement returned
too early by a backend.

A Durable Streams source should enable `WithStrictDecoding()` for loss-sensitive
copying: malformed envelopes then return indexed Read/Tail errors rather than
being skipped. Default decoding behavior is unchanged. See
[Confirmed Replication](REPLICATION.md) for the API, checkpoint compatibility,
timeouts, generations, retention, duplicate handling and recovery requirements.

## Shutdown and store lifetime

`bus.Shutdown(ctx)` stops new bus operations, cancels active followers, and waits
for accepted publishes, replay, subscription setup, handlers and deferred replay
work before closing the event store. Calls begun after shutdown return
`eventbus.ErrClosed`; the void publish helpers discard that error. A timeout ends
only the caller's wait: the bus stays closed to new work and continues draining
and closing in the background. Repeated calls wait for the same result.

Cancellation of `Follow` is not a log catch-up barrier. In log-delivery mode an
accepted append may still need delivery after restart; retain durable checkpoints
for that recovery. Stop publishers before shutdown, including producers that
publish from handlers.

Raw store operations (`GetStore`, snapshotting, truncation, standalone `Mirror`)
and other users of a shared store are outside bus lifecycle tracking. Stop and
join those users before shutting down its owning bus. A separate
`WithSubscriptionStore` is not closed by the bus. See the
[shutdown contract](../README.md#graceful-shutdown) for timeout and callback rules.

## Summary

Event persistence in ebu provides:

- ✅ Simple API - Just add `WithStore(store)` option
- ✅ Multiple backends - MemoryStore, SQLite, Durable-Streams, or custom
- ✅ Remote storage - Native support for distributed event storage
- ✅ Flexible - Implement `EventStore` interface for any backend
- ✅ Reliable - Resumable subscriptions provide at-least-once delivery
- ✅ Powerful - Full replay and event sourcing support
- ✅ Production-ready - Error handling, timeouts, and monitoring

For more examples, see [EXAMPLES.md](EXAMPLES.md).
