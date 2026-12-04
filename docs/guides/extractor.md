# Extractors — Poll External Sources Into Kafka

An `Extractor` is the [same two-yield contract](getting-started.md#the-two-yield-contract)
as a [`Transformer`](transformer.md), driven from the other end. A transformer consumes an input
topic and reacts to each record; an extractor has no input topic — it polls an
external source on a timer and turns what it finds into Kafka records. Its only
Kafka input is its `config_topics`: one config record per thing to poll (a
tenant, an endpoint, a device), and `poll(config, state)` runs once per config
record per cycle.

A typical extractor polls a RESTful API: one config record per tenant or
endpoint, a paginated `GET` each cycle, a cursor (page token or high-water
timestamp) kept in `State` so the next cycle resumes where the last one stopped,
and one Kafka record emitted per item. The same shape fits any *pull* source — a
database queried on a schedule, an object store or file drop scanned for new
objects, a paged export endpoint. For *push* sources that arrive on their own
schedule rather than a timer, see the [MQTT Extractor](mqtt.md).

!!! note "Exactly-Once, Page by Page"

    An extractor's `poll()` runs inside **per-page Kafka transactions**: every
    `State` yield is a commit boundary that makes the page's messages and its
    cursor durable atomically. A crash or ownership handover replays only the
    uncommitted page — whose messages were aborted and are invisible under
    `read_committed` — so for a re-readable source, delivery is exactly-once
    from cursor to Kafka, the way Kafka Connect's KIP-618 source connectors
    work. What stays at-least-once is the world outside Kafka: the external
    read itself is re-executed for a replayed page. Three rules follow: yield
    a page's messages **first** and the `State` that accounts for them
    **last** — the `State` yield is what closes the page, and a cursor
    committed ahead of its messages skips past them for good if the process
    crashes between the two transactions; yield your cursor once per page —
    and at least every 10 minutes, since one transaction may not outlive the
    transaction timeout; and make sure every downstream consumer reads
    `read_committed`, or it will see aborted pages.
    See [Exactly-once delivery](../concepts/exactly-once.md) for the task
    model this borrows from.

Everything else you already know from [Getting Started](getting-started.md) — the
installation, the `yield Message` / `yield State` contract, and the single
`Flechtwerk.of(...).run()` call — carries over unchanged. This guide covers only
what is different about the extractor end.

## Prerequisites

The same [prerequisites as Getting Started](getting-started.md#prerequisites),
with these differences:

- **At least one config topic, created before startup and compacted.** It is the
  extractor's only Kafka input — each surviving record drives one poll target.
  Flechtwerk existence-checks config topics at startup and fails fast if one is
  missing (its assign-based reader would never discover a topic created later).
  Keep the topic compacted and small; it is read in full into memory on every
  boot. See [Config topics](../concepts/config-topics.md).
- **No input topics.** Partitioned input topics belong to transformers; an
  extractor never declares them.
- **Output topics** follow the same auto-creation caveat as Getting Started, and
  Flechtwerk still creates the compacted changelog topic for you if your
  extractor keeps state.

## A Minimal Extractor

The example below polls once per config record, advances a per-key cursor, and
emits one record per cycle. Build it by decorating a `poll` function with
`@extractor(...)` — no subclass needed.

```python
from collections.abc import AsyncIterator
from datetime import datetime, timezone

from flechtwerk import Config, Event, extractor, Message, State
from flechtwerk.attribute import Attribute, DATETIME, INT, STR

CYCLE = Attribute("cycle", INT)
"""Resume cursor — stands in for whatever your source pages by."""
NAME = Attribute("name", STR)
"""Carried on the config record; names the thing this poll target extracts."""
POLLED_AT = Attribute("polled_at", DATETIME)

@extractor(config_topics=["my-config"])
async def poll(config: Config, state: State) -> AsyncIterator[Message | State]:
    cycle = (state.get(CYCLE) or 0) + 1               # your API call goes here
    yield Message(
        key=config[NAME],
        topic="my-extract",
        value=Event({CYCLE: cycle, POLLED_AT: datetime.now(timezone.utc)}),
    )
    yield State({CYCLE: cycle})
```

`poll` receives the `Config` record that selects this poll target and the `State`
persisted for it last time. The real work — the API call, the pagination — goes
where the comment is; everything around it is the framework contract.

!!! note "Config Selects, State Resumes"

    `config` is the *what* (which tenant, endpoint, or device to poll) and comes
    from your config topic; `state` is the *where you left off* and is persisted
    by the framework. Add a poll target by writing a record to the config topic —
    any producer will do, Kafka UI included — and remove one by tombstoning its
    key.

## Wrapping the Source Payload

The example above builds its `Event` from a **typed literal** —
`Event({CYCLE: cycle, ...})`, a `dict` keyed by `Attribute` handles, for values
*you* construct. But what an extractor gets back from a real source is **raw
JSON**: a `dict[str, Any]` with string keys you didn't choose. To bring that
across the JSON boundary into a typed record, use the `wrap` classmethod — the
wire-format entry point inherited by `Event`, `State`, and `Config`:

```python
raw = await your_api_call(config, state)   # dict[str, Any] straight from the source
event = Event.wrap(raw)                    # verbatim, JSON-boundary-checked
```

`Event.wrap(raw)` stores each value under its original wire key after running it
through the same JSON-native check every write goes through, so the record is safe
to serialize and to read back through `Attribute` handles whose names match the
JSON keys. It is the exact entry point the framework itself uses to decode every
inbound record (`parse_message` → `Event.wrap`), which also means a record whose
value is not a JSON object never reaches your code — see [Invalid
messages](../concepts/invalid-messages.md).

Two constructor paths, picked by the shape of your input:

- **`Event({ATTR: value, ...})`** — a typed literal keyed by `Attribute`s, for values you build (synthetic or computed fields).
- **`Event.wrap(raw)`** — raw JSON you received, keyed by strings.

To keep the payload as-is *and* stamp on your own fields, wrap then spread:

```python
event = Event({**Event.wrap(raw), POLLED_AT: datetime.now(timezone.utc)})
```

This "wrap the source verbatim, add ingestion metadata" shape is the backbone of
the raw-then-refined pattern in [Best Practices](best-practices.md). See also
[Typed attributes & records](../concepts/typed-attributes.md) for the `wrap` vs.
typed-literal distinction in full.

## State Is a Resume Cursor Here — but State Is Shape-Agnostic

State behaves exactly as it does for a transformer: `yield State(...)` persists it
for the current key, a falsy `State` tombstones the key, and a stage that never
yields `State` is stateless and never opens a state database. Statefulness is
orthogonal to a stage's shape — it is the same mechanism on both ends, and either
shape can use it or skip it. Most transformers are stateless; many extractors are
not, because a poll loop usually needs to remember progress.

What differs is the *idiom*. An extractor typically uses state as a **resume
cursor** — "which page, offset, or timestamp did I reach?" — so the next cycle
continues instead of re-importing from the start. In the example, `CYCLE` stands
in for whatever your source pages by: a page token, a high-water timestamp, an
opaque continuation handle. A fire-and-forget extractor that re-scans everything
each cycle simply never yields `State`.

Not yielding `State` never loses messages: everything yielded after the last
commit boundary — or by a poll that yields no `State` at all — commits as one
**trailing page** when the generator completes. What such a poll gives up is
the cursor and the pagination: the next cycle re-enters with the same state,
and the whole invocation stands or falls as a single transaction, which must
still fit the 10-minute transaction timeout.

## Running It

An `Extractor` runs with the same single `Flechtwerk.of(...).run()` call as any
stage — see [Getting Started → Running a Stage](getting-started.md#running-a-stage)
for the shared knobs. The one extractor-specific knob is `poll_interval` (a
positive `timedelta`): the interval between polls, and — for a push source like
the [MQTT Extractor](mqtt.md) — the idle wait that the arrival wakeup cuts short.
Startup fails fast if it is missing. Pass the decorated `poll` as the `stage`:

```python
await Flechtwerk.of(
    application_id="my-extractor",
    bootstrap_servers="localhost:9092",
    client_id="my-extractor-0",
    poll_interval=timedelta(minutes=1),  # required for extractors
    stage=poll,                          # the decorated poll above
).run()
```

## Polling a Source Less Often Than You Check

A cycle loop always starts with a poll. The runner keeps no memory of when it
last polled, so `poll_interval` counts from the moment the loop started. A
process start polls every owned config at once, and so does every token
assignment in a [scaled-out](#scaling-out) stage. A rolling deploy therefore
polls again immediately, and a crash-looping pod polls at its back-off pace: in
Kubernetes that is every 5 minutes at most, no matter how long `poll_interval`
is. For a cheap source this is harmless. For an expensive or rate-limited one
polled every few hours or once a day, each restart costs a full extra round of
calls.

Your `State` does remember. It is restored from the changelog before the first
poll of every assignment, so keep the time of the last completed poll in it.
`poll` can then check whether the source is due before calling it:

```python
from collections.abc import AsyncIterator
from datetime import datetime, timedelta, timezone

from flechtwerk import Config, Event, extractor, Message, State
from flechtwerk.attribute import Attribute, DATETIME, STR

CURSOR = Attribute("cursor", STR)
NAME = Attribute("name", STR)
POLLED_AT = Attribute("polled_at", DATETIME)
"""When the last COMPLETED poll started."""
EVERY = timedelta(hours=6)

@extractor(config_topics=["my-config"])
async def poll(config: Config, state: State) -> AsyncIterator[Message | State]:
    now = datetime.now(timezone.utc)
    if (last := state.get(POLLED_AT)) is not None and now < last + EVERY:
        return                                    # not due: no source call, no transaction
    async for items, cursor in fetch_pages(config, state.get(CURSOR)):  # your API call
        for item in items:
            yield Message(key=config[NAME], topic="my-extract", value=Event.wrap(item))
        state = State({**state, CURSOR: cursor})
        yield state                               # page boundary, still the old stamp
    yield State({**state, POLLED_AT: now})        # completed: stamp it
```

`poll_interval` now only sets how often the runner checks, and so how late a
due poll may start. Set it to the delay you can accept (a few minutes, say).
`EVERY` is how often the source is actually polled. The check is cheap: a
config that is not due costs one state read, and since the runner begins
transactions lazily, it also costs no Kafka round-trips.

The check survives every way the process can lose track of time:

- **Restarts and handovers** find the stamp in the restored state and wait for
  the rest of the interval.
- **Downtime past the due time** is made up exactly once: the first cycle after
  startup polls the overdue config, and then the interval runs again.
- **A crashed or cancelled poll** never committed its stamp, so the next run
  polls again. That is the [let-it-crash](../concepts/index.md) recovery working
  as intended, paced by the orchestrator's back-off.
- **An interrupted backfill** resumes as soon as its config is polled again.
  The stamp only goes into the final `State` yield, so intermediate pages keep
  the old one, and the next owner sees a poll that is still due and continues
  from the committed cursor.

Each completed poll writes one changelog record, because the stamp always
changes. Compaction keeps only the latest, so this is negligible at intervals
long enough to need the check. If your cursor already is a timestamp, such as
"fetched through day D", it can serve as the stamp, and `poll` returns early
when the next window has not closed yet.

!!! tip "Per-config intervals and calendar schedules"

    The interval is yours, so it can come from the config record. Store it as
    an `INT` number of seconds on the `Config` if different poll targets need
    different cadences. For a calendar schedule ("after the upstream's nightly
    export at 06:00"), keep a cron expression on the config and check it with
    a library such as [croniter](https://pypi.org/project/croniter/): the
    config is due when the next run after `POLLED_AT` is not in the future.
    Unlike a scheduler that only knows the current time, this catches up a
    run missed during downtime instead of skipping it.

Why not in the framework? Whether a source is due depends on its history, and
only your `State` survives a restart. A schedule kept in the runner, whether an
interval or a cron expression, would have to choose between polling again after
every restart and silently skipping runs missed while the process was down. It
would also delay the resumption of an interrupted backfill until the next
scheduled run. [MQTT extractors](mqtt.md) do not need any of this: they are
push-driven and stateless, and an extra cycle only drains an empty buffer.

## Scaling Out

An extractor scales by replica count alone — there is no mode to configure.
Every instance of one `application_id` joins a consumer group on the config
topics and leases their partitions as ownership **tokens**: an instance polls
only the configs whose *state key* hashes onto a token it currently holds. One
replica — the common deployment — holds every token and owns everything;
replicas up to the config topics' partition count split the configs between
them; further replicas become hot standbys that take over on failure.

Ownership is computed consumer-side, so where config records physically land
stays irrelevant — writing config via Kafka UI (which defaults everything to
one partition) keeps working. On a rebalance the leaving owner cancels its
in-flight cycle — aborting its open page — and wipes its local store *before*
the group re-forms; the new owner fences it (`InitProducerId` on the static
per-token transactional ID), restores from the changelog, and continues each
cursor exactly where the last committed page left it. `self.configs` still
holds the **global** config store on every instance — scale-out only narrows
which configs `poll` is invoked for.

Two things to know when sizing a deployment:

- The config topics of one extractor must share one partition count (validated
  at startup): that count is the token space, so it caps the useful replica
  count. `poll_cycle_seconds` approaching your `poll_interval` — or CPU-bound
  decoding saturating the one core an event loop can use — is the signal to
  add replicas.
- Delivery is **transactional**: each held token owns a producer whose static
  transactional ID fences any previous owner, so even a zombie's in-flight
  page is aborted before the new owner restores — cursors never regress, and
  handovers neither lose nor duplicate records (see the exactly-once note
  above).

!!! note "The state key is unconstrained here — but it must be stable"

    Because ownership is computed *from* the state key rather than from where
    the record landed, an extractor's `extract_state_key` carries none of the
    co-partitioning constraint a transformer's does. It may read whatever it
    likes out of the config value, and no choice of key can split one entry
    across two owners — the [refine-never-coarsen
    rule](best-practices.md#look-up-by-the-key-you-partition-by) that governs a
    transformer override simply does not apply.

    What the key must be is **stable**. The same string is the state namespace
    *and* the ownership hash, so changing it for a live config does not rename
    the entry: it moves that config to a different token, starts a fresh cursor
    there, and leaves the old entry orphaned in the changelog. That is why the
    default is the message key — it survives a credential rotation that
    rewrites the entire config body.

**MQTT extractors are exempt from all of this** — and scale differently.
They join no consumer group and negotiate no handover: an MQTT broker
divides their work, and the guidance is to run **one replica** and do the
scaling downstream in transformers, because MQTT has no rebalancing to lean
on. See [Replicas and Scaling](mqtt.md#replicas-and-scaling).
See [the architecture notes](../concepts/architecture.md#extractor) for the
full model.

## Next Steps

- **[MQTT Extractors](mqtt.md)** — a push-driven extractor: instead of polling on a
  timer, messages arrive over MQTT and wake the poll loop, ACKed to the MQTT broker
  only once a batch is durable in Kafka.
- **[Best Practices](best-practices.md)** — pair this extractor with a transformer
  so you can reprocess and adapt to schema changes without re-ingesting.
- **[Transformers](transformer.md)** — the same contract on the consuming end, with
  exactly-once delivery.
- **[Config topics](../concepts/config-topics.md)** — how the config topic that
  drives your poll targets is read into a shared, eventually-consistent lookup
  table (Kafka Streams' GlobalKTable).
- **[Invalid messages](../concepts/invalid-messages.md)** — what happens when a
  config record's key or value will not decode, and how to override the
  crash-by-default policy.
- **[Typed attributes & records](../concepts/typed-attributes.md)** — the `Attribute`
  library that keeps the JSON boundary honest.
