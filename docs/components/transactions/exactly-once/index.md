---
title: Exactly once
description: "KafkaEosPublish commits consumed offsets inside the producer's transaction, so positions move atomically with the records published."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Exactly once

[`KafkaEosPublish`](api:ruststream_rdkafka::KafkaEosPublish) commits consumed offsets inside the producer's transaction, so positions move atomically with the records published.

It is the consume-transform-produce shape of Kafka (KIP-447), named `EosPublish` in the prelude.
[`KafkaEosPublish::new`](api:ruststream_rdkafka::KafkaEosPublish::new) takes the pipeline id, which is also the producer's [transactional id](../index.md).
Each source subscription names the same id in [`Commit::Transactional`](api:ruststream_rdkafka::Commit::Transactional): its consumer stops committing on its own, and the pipeline commits its offsets.
The id needs a publisher that names it: without one the offsets are not committed, and the records are read again after a restart.
One pipeline serves every lane of a `workers(n, by_key)` pool: publishes join the open transaction concurrently, and only the commit is exclusive.
Naming one id in several places of a service, on several handlers, slots or replies, shares one pipeline: one producer and one window.
Every such place gives the same commit interval, transaction timeout and queue timeout, or the start refuses them with `KafkaError::InvalidOptions`.
[Choosing the kind of transaction](../index.md#choosing-the-kind-of-transaction) compares it with a transaction per partition.

The pipeline works in windows.
Every [`commit_interval`](api:ruststream_rdkafka::KafkaEosPublish::commit_interval) (100 ms by default) it waits until the window's deliveries have settled, adds their positions and the group's metadata to the transaction, and commits.
A record becomes visible at that commit, so end-to-end latency is at least the interval.
A failed publish, a failed commit or a participant that does not settle in time aborts the window.
The work of a window has nine tenths of the transaction's time, 54 seconds by default, counted from the window's opening.
If a handler is still running then, the window is aborted, and the log names its subscription and delivery.
A `commit_interval` that is not shorter than that could never commit, so the start refuses it with `KafkaError::InvalidOptions`.
A commit that was sent and not yet answered has not failed: the window waits for the answer before it does anything else.
The offsets a window commits carry a short mark in their metadata, `rs1:{instance}:{window}`, by which the pipeline finds out whether a commit whose answer was lost went through; the offsets alone cannot tell after a replay.
The consumers then seek back to the last committed offsets, and the whole window is delivered and published again in a fresh transaction, so the output topic never holds a duplicate.
A handler still running when its window aborts can no longer publish: its delivery is on its way again.

A `retry()` brings its delivery back at once.
If the delivery had published into the open window, the window aborts and is delivered again whole.
If it had published nothing, it comes back alone, and a window that holds later records of its partition waits for it, for up to nine tenths of [`transaction_timeout`](api:ruststream_rdkafka::KafkaEosPublish::transaction_timeout).
`retry_after` publishes a copy outside the transaction, so a result published before it is produced twice; [Retries](../../settlement/retries.md#under-exactly-once) has its limits.
The calls about the window's transaction may wait 60 seconds by default, and [`transaction_timeout(Duration::from_secs(10))`](api:ruststream_rdkafka::KafkaEosPublish::transaction_timeout) also makes the coordinator abort that transaction after 10 seconds.
The window's commit runs on the runtime the broker connected on, so a handler on a dedicated thread may open a window.

## Attempts

Mount with [`max_attempts(n)`](api:ruststream::runtime::RouterWith::max_attempts) and [`dead_letter(topic)`](../../settlement/dead-letters.md#under-exactly-once) to bound a record that keeps failing.
The record's result is still committed exactly once.
These answers count as an attempt:

- `retry()`, the handler's own, or one that answers a publish which failed;
- `ack()` after the delivery's own publish failed, which is how a [reply](./eos-replies.md#a-reply-the-cluster-never-takes) is settled;
- [`retry_after`](../../settlement/retries.md#under-exactly-once), whose copy carries the number.

A publish refused only because another record's failure aborted the window counts for nothing, and neither does one that no transaction took.

The cluster may refuse a whole producer batch for one record, a record too large for its topic for example.
Where publishes of several deliveries were in flight, that refusal is nobody's attempt, and the pipeline then publishes for one delivery, or one batch, at a time until those records commit.
So the guilty record is refused once more than `max_attempts(n)` says, and its handler may run more often still.
A `drop()` after such a shared refusal is not final: the record comes back once more, alone, and a `drop()` there is final.
The window after a refusal may be aborted too, and its records delivered again.
Set the producer's [`message.max.bytes`](../../broker/config.md) at least 100 bytes below the topic's `max.message.bytes`.
The client then refuses a large record itself, and the records beside it are not touched.
A handler that drops its publish future in every window keeps a bad record of the same windows from reaching its cap.
The count is kept by the service, so a restart starts it over.

`drop()` after the delivery's own publish failed gives the record up: it is not delivered again.
With several workers and no key lanes it may still run up to once per worker.

## An outage

While no transaction opens, the log names the pipeline and the cause at error level, again once a minute and at once when the cause changes.
It says at info level when one opens again.
These lines come from the tries to open a window, so a subscription with nothing to handle is silent.
No record spends an attempt on an outage, and it comes back until a window opens.

A `retry()` on a record's last attempt still sends it to the dead letter, though the record is not at fault.
With `max_attempts(1)`, or with a dead letter and no cap, that is every `retry()`.
If the cluster does not take the dead letter either, the record is lost, with an error in the log.

## Shutdown and a killed process

A handler whose publish waits behind an unanswered commit keeps shutdown waiting, for up to the transaction's time.
[`shutdown_timeout`](api:ruststream::runtime::RustStream::shutdown_timeout) shortens the wait.
An orchestrator may kill the service before it ends: Kubernetes does so 30 seconds after `SIGTERM` by default.
Under this pipeline nothing is lost or doubled by that.

A process killed before it asked for its commit leaves the transaction open.
Its records never become visible and its offsets do not move, so the input is read again.
The restarted service ends that transaction before it waits for its offsets.
One left under a derived id holds the start until the cluster ends it, and [startup](../../broker/startup.md) says how long the subscription waits.

## Where it applies

The transactional commit needs consumer group membership.
So `Commit::Transactional` is a [`KafkaTopic`](../../subscriptions/kafka-topic.md) or [`KafkaTopics`](../../subscriptions/kafka-topics.md) mode; [`KafkaPartitions`](../../subscriptions/kafka-partitions.md), which joins no group, works with `Commit::Auto` and `Commit::Tracked`.
A replying handler reaches the window through [`EosReplies`](./eos-replies.md), and a handler that publishes through a slot with the [`source`](./eos-pipeline.md) step.
A reply needs the transform, and its subscription has to commit by the id its mount publishes through; where either is missing there is no reply, and [the input can be lost](./eos-replies.md).
A `TestApp` test that checks the reply catches this at once.

## Example

An order is priced, and the priced order commits together with the offset of the order it answers.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="examples/kafka_eos.rs#handler"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="examples/manual/kafka_eos.rs#handler"
```

</TabItem>
</Tabs>

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="examples/kafka_eos.rs#app"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="examples/manual/kafka_eos.rs#app"
```

</TabItem>
</Tabs>
