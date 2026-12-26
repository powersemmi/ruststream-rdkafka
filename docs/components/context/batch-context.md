---
sidebar_position: 1
title: KafkaBatchContext
description: "A batch handler's context carries the subscription's seek handle and the position of the batch's first delivery."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# KafkaBatchContext

A [batch handler's](../subscriptions/batches.md) context, [`KafkaBatchContext`](api:ruststream_rdkafka::context::KafkaBatchContext), carries the subscription's [seek handle](../positions/seek.md) and the position of the batch's first delivery; each record's own coordinates travel with the elements.

A batch spans many records, so it has no single topic, partition or offset to read.
The subscription builds the context once per batch, and it holds what every record of the batch shares: the [`SeekHandle`](api:ruststream_rdkafka::context::keys::SeekHandle) key, the same key a [`KafkaContext`](./index.md) carries.
A batch body that needs the position alone takes it as the parameter `Ctx(position): Ctx<BatchPosition>`, with the [`BatchPosition`](api:ruststream_rdkafka::context::keys::BatchPosition) key; this is the recommended form.
A handler that also takes the seek handle names the whole `ctx: &mut Context<'_, KafkaBatchContext>` and reads the handle with `ctx.context(SeekHandle)`: `Ctx<SeekHandle>` belongs to a single delivery.
A seek from a batch body takes effect once the whole batch has settled, so the next batch opens at the new position.
A per-record key such as `Partition` or `Offset` is a compile error in a batch body, because the batch context does not carry it.
An [exactly-once](../transactions/exactly-once/eos-pipeline.md) publish from a batch body through an `Out` slot names that position in `.source(position)` and stands for the whole batch; the `Ctx<Position>` parameter is for a single delivery. A position built by hand is refused in a batched subscription.
A batch registration has no per-record topic for [ToSourceTopic](../settlement/to-source-topic.md) either, so it names a fixed retry topic.

## Example

A job that carries `resume_at` moves its partition past a run of jobs known to fail.
The batch seeks for every job that names a place; of two that name one partition, the later wins.
A target inside the batch brings the jobs from there on again, although this batch has handled them.
The target lies past the job that carries it: an earlier one would read that job again, and it would seek again.
A batch may hold several partitions, so each target names one.
That partition may be held by another member: the refused seek is logged and the batch is acknowledged, since the skip is only a hint.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="examples/kafka_context_batch.rs#batch"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="examples/manual/kafka_context_batch.rs#batch"
```

</TabItem>
</Tabs>
