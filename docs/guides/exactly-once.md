---
sidebar_position: 6
description: "Publish several records as one Kafka transaction, run transactions under a worker pool, and make a consume-transform-produce handler exactly-once."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Transactions and exactly-once

This guide publishes several records as one [Kafka transaction](../components/transactions/index.md), runs transactions under a worker pool, and makes a consume-transform-produce handler exactly-once.

A Kafka transaction makes a set of records visible together.
A reader at `read_committed` isolation, librdkafka's default, sees all of them once the transaction commits and none of them after an abort.
In RustStream a transaction is a property of the publish policy at the mount site, and the handler names only the capability it uses.

## All or nothing from one handler

`ship` turns a paid order into one shipment line per item.
An order with an empty line is dropped, and none of its lines may reach the warehouse.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust title="src/main.rs" reference="examples/guide/exactly_once.rs#fanout"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust title="src/main.rs" reference="examples/manual/guide/exactly_once.rs#fanout"
```

</TabItem>
</Tabs>

The handler takes its slot as `Out<impl TransactionalPublisher, Shipments>`: it names the core's [`TransactionalPublisher`](api:ruststream::TransactionalPublisher) capability and nothing of Kafka.
Records published between [`begin_transaction`](api:ruststream::TransactionalPublisher::begin_transaction) and [`commit`](api:ruststream::TransactionalPublisher::commit) become visible together.
[`abort`](api:ruststream::TransactionalPublisher::abort) discards them, so the first line of the order with an empty line never reaches a reader.
Outside an open transaction the slot publishes like a plain one.
It [refuses the record instead](../components/transactions/index.md#after-a-failure) after a failed begin, on a dead producer, while a commit is flushing, and while a commit or an abort is unanswered.
A second `begin_transaction` while one is open reports [`KafkaError::TransactionBusy`](api:ruststream_rdkafka::KafkaError::TransactionBusy), and a `commit` or `abort` with nothing open reports [`KafkaError::NoTransaction`](api:ruststream_rdkafka::KafkaError::NoTransaction).

The transaction covers the published lines and not the consumed order.
[`Commit::Tracked`](../components/settlement/tracked.md) commits the order's offset after the handler acks it.
A crash between the two delivers the order again and ships its lines a second time.
The [exactly-once pipeline](../components/transactions/exactly-once/index.md) below closes that gap.

## Transactions under a worker pool

One Kafka producer runs one transaction at a time, so the handlers of a worker pool cannot share one transactional publisher.
`invoice` runs four lanes and gives each source partition a transaction of its own.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust title="src/main.rs" reference="examples/guide/exactly_once.rs#lanes"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust title="src/main.rs" reference="examples/manual/guide/exactly_once.rs#lanes"
```

</TabItem>
</Tabs>

`workers(4, by_key)` keys the lanes by partition, so one partition is handled in order on one lane.
The slot is [`PartitionLanes`](api:ruststream_rdkafka::PartitionLanes): [`for_partition`](api:ruststream_rdkafka::PartitionLanes::for_partition) returns the transactional publisher of the delivery's partition, created on its first use.
Lanes that handle different partitions run their transactions at the same time.
The transactional ids follow the topic's partitions, not the number of workers, so changing `workers(n)` changes no id.

This scheme needs the default [lane key](../components/subscriptions/lane-key.md).
[`LaneKey::RecordKey`](api:ruststream_rdkafka::LaneKey::RecordKey) spreads one partition across several lanes, which would then share one partition's publisher and collide on its single transaction.

## The exactly-once pipeline

`enrich` reads a placed order and answers with the totals the warehouse plans with.
Each answer is published exactly once, even when the service crashes and the order is read again.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust title="src/main.rs" reference="examples/guide/exactly_once.rs#eos"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust title="src/main.rs" reference="examples/manual/guide/exactly_once.rs#eos"
```

</TabItem>
</Tabs>

The handler only returns its reply; it holds no transaction code.
[`Commit::Transactional("enrichment-1")`](api:ruststream_rdkafka::Commit::Transactional) stops the subscription from committing offsets on its own.
The pipeline of the same id commits them instead, inside the transaction that carries the replies.
So the consumed position and the published records move together: either both commit, or neither does.

## The mount site

The mount site names the policy behind each slot and reply.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust title="src/main.rs" reference="examples/guide/exactly_once.rs#service"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust title="src/main.rs" reference="examples/manual/guide/exactly_once.rs#service"
```

</TabItem>
</Tabs>

[`transactional_id`](api:ruststream_rdkafka::KafkaPublish::transactional_id) turns the plain policy into a transactional one.
One transactional id belongs to one live producer: a second producer that starts with the same id fences the first.
The first then goes on under a derived id, `enrichment-1.r1`, so a shared id does not keep two instances from both writing.
Give every running instance of the service its own id, for example from the pod's ordinal.

[`per_partition`](../components/transactions/per-partition.md) makes the id a base: the publishers of `invoice` take the ids `invoicing-1-p0`, `invoicing-1-p1` and so on.

[`EosPublish::new("enrichment-1")`](api:ruststream_rdkafka::KafkaEosPublish::new) is the pipeline, and its id is the one the subscription's commit mode names.
Naming one id in several places of the service, on several slots or replies, shares one pipeline: one producer and one window.
Give every such place the same settings, or the start refuses them.
[`EosReplies`](../components/transactions/exactly-once/eos-replies.md) carries each delivery's source position onto its reply, which is how the pipeline pairs the two.
Write it on every reply mount, and name the same id on the mount and in the subscription's commit mode.
Where either is missing the reply is not published, and [the input can be lost](../components/transactions/exactly-once/eos-replies.md).
A `TestApp` test that checks the reply catches this at once.

## The commit window

The pipeline collects replies into a window and commits it every [`commit_interval`](api:ruststream_rdkafka::KafkaEosPublish::commit_interval), 100 ms unless set.
At the end of a window it waits for every delivery that published into it to settle, adds their positions and the group's metadata to the transaction, and commits.
So a reply becomes visible at least one commit interval after the handler returned it.

A failed publish, a failed commit or a delivery that does not settle in time aborts the window.
The work of a window has nine tenths of the transaction's time, 54 seconds by default.
A commit that was sent and not yet answered has not failed: the window waits for the answer before it does anything else.
The consumers then seek back to the last committed offsets, and the whole window is handled again in a fresh transaction.
The committed output still holds each reply once.

A publish can also fail before it gets into a window, when the window cannot be opened or the commit before it has no answer.
Its record is then read again once no window is open, even though its handler has settled it.
While windows do not open, the next try comes no sooner than a second later.
A handler that gives up a publish, under a timeout of its own or in `select!`, answers `retry()` if it still wants the result.

A process killed before it asked for its commit leaves the transaction to the cluster: the replies stay invisible, the offsets do not move, and the orders are read again.
At shutdown a handler may wait behind an unanswered commit for up to the transaction's time, which [`shutdown_timeout`](api:ruststream::runtime::RustStream::shutdown_timeout) shortens.
Kubernetes kills a pod 30 seconds after `SIGTERM` by default, and under this pipeline nothing is lost or doubled by that.

A `retry()` from a handler brings its record back at once.
A record that has already published into the window takes the whole window with it: the window aborts and is handled again.

The pipeline limits what its handlers can return and how they read:

- The position never passes a record that is still being retried, so a window that holds later records of its partition waits for it. The wait ends shortly before the transaction's time is over, after 54 seconds by default, and then the window replays. [`transaction_timeout`](api:ruststream_rdkafka::KafkaEosPublish::transaction_timeout) sets the time.
- [`retry_after`](../components/settlement/retries.md#under-exactly-once) publishes a copy outside the transaction, so a result published before it is produced twice. Where that must not happen, answer `retry()`, which brings the record itself back.
- `max_attempts(..)` with a [dead letter](../components/settlement/dead-letters.md#under-exactly-once) bounds a record that keeps failing. Its result is still committed once, and the dead letter leaves outside the transaction: a process killed at that moment can lose it or send it twice. [Attempts](../components/transactions/exactly-once/index.md#attempts) says what counts.
- [`KafkaPartitions`](../components/subscriptions/kafka-partitions.md) does not combine with `Commit::Transactional`, and such a subscription fails to start: the pipeline commits through the consumer group, and a reader of fixed partitions takes no part in one.
