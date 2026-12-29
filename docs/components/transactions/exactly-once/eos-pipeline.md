---
sidebar_position: 2
title: EosPipeline
description: "The source step of a publish pairs a record from a slot with the delivery it comes from, so both commit in one window."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# EosPipeline

The [`source`](api:ruststream_rdkafka::EosPublishSteps::source) step of a publish pairs a record from a slot with the delivery it comes from, so both commit in one window.

[`EosPipeline`](api:ruststream_rdkafka::EosPipeline) is the live form of [`EosPublish`](./index.md), so a slot bound to that policy holds one.
A handler reaches the step through a slot bounded on the pipeline's per-record settings, [`EosOptions`](api:ruststream_rdkafka::EosOptions): `Out<impl Publisher<Options = EosOptions>, Slot>`, with this crate's prelude imported.
The delivery is named by its [`RecordPosition`](api:ruststream_rdkafka::RecordPosition), read with [`Ctx<Position>`](api:ruststream_rdkafka::context::keys::Position), the same key a [seek](../../positions/seek.md) aims with.
`lines.message(&line).source(position).publish()` adds the record to the window and pairs it with that offset.
A handler's publish that names no source fails with [`KafkaError::InvalidOptions`](api:ruststream_rdkafka::KafkaError::InvalidOptions), and nothing leaves outside the window.
The [dead letter](../../settlement/dead-letters.md#under-exactly-once) and the [`retry_after`](../../settlement/retries.md#under-exactly-once) copy of a delivery leave outside the window.
The [`partition`](api:ruststream_rdkafka::EosPublishSteps::partition) step pins the record, as on [any Kafka publish](../../publishing/partition.md).
A handler publishes as many records as it needs, then acks: the settled delivery is what lets the window commit.
A failed publish poisons the window, which aborts and is delivered again, so the handler answers it with `retry()`.
`drop()` gives the record up instead: it is not delivered again.
An `ack()` to a failed publish brings the record back with the window, and counts as an [attempt](./index.md#attempts).
The slot works as any other: its codec encodes the record, its transforms run, and a test reads the settings back with `tb.out::<Slot>().with_options(..)`.
[`id`](api:ruststream_rdkafka::EosPipeline::id) returns the pipeline id.

## Example

A cart is split into one record per item, and every record commits with the cart's offset.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="examples/kafka_eos_pipeline.rs#handler"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="examples/manual/kafka_eos_pipeline.rs#handler"
```

</TabItem>
</Tabs>

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="examples/kafka_eos_pipeline.rs#app"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="examples/manual/kafka_eos_pipeline.rs#app"
```

</TabItem>
</Tabs>
