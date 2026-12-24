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
One pipeline serves every lane of a `workers(n, by_key)` pool: publishes join the open transaction concurrently, and only the commit is exclusive.

The pipeline works in windows.
Every [`commit_interval`](api:ruststream_rdkafka::KafkaEosPublish::commit_interval) (100 ms by default) it waits until the window's deliveries have settled, adds their positions and the group's metadata to the transaction, and commits.
A record becomes visible at that commit, so end-to-end latency is at least the interval.
A failed publish, a failed commit or a participant that does not settle in time aborts the window.
A commit that was sent and not yet answered has not failed: the window waits for the answer before it does anything else.
The offsets a window commits carry a short mark in their metadata, `rs1:{instance}:{window}`, by which the pipeline finds out whether a commit whose answer was lost went through; the offsets alone cannot tell after a replay.
The consumers then seek back to the last committed offsets, and the whole window is delivered and published again in a fresh transaction, so the output topic never holds a duplicate.
A handler still running when its window aborts can no longer publish: its delivery is on its way again.

A `retry()` brings its delivery back at once.
If the delivery had published into the open window, the window aborts and is delivered again whole.
If it had published nothing, it comes back alone, and a window that holds later records of its partition waits for it, for up to nine tenths of [`transaction_timeout`](api:ruststream_rdkafka::KafkaEosPublish::transaction_timeout).
The `retry_after` copy does not apply to the pipeline's replies: a delayed copy would separate the record from its offset.
The calls about the window's transaction may wait 60 seconds by default, and [`transaction_timeout(Duration::from_secs(10))`](api:ruststream_rdkafka::KafkaEosPublish::transaction_timeout) also makes the coordinator abort that transaction after 10 seconds.
The window's commit runs on the runtime the broker connected on, so a handler on a dedicated thread may open a window.

The transactional commit needs consumer group membership.
So `Commit::Transactional` is a [`KafkaTopic`](../../subscriptions/kafka-topic.md) or [`KafkaTopics`](../../subscriptions/kafka-topics.md) mode; [`KafkaPartitions`](../../subscriptions/kafka-partitions.md), which joins no group, works with `Commit::Auto` and `Commit::Tracked`.
A replying handler reaches the window through [`EosReplies`](./eos-replies.md), and a handler that publishes through a slot with the [`source`](./eos-pipeline.md) step.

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
