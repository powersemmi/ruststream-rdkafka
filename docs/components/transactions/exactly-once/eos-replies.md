---
sidebar_position: 1
title: EosReplies
description: "EosReplies joins every reply to the pipeline's open window, paired with its delivery's consumed offset."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# EosReplies

[`EosReplies`](api:ruststream_rdkafka::EosReplies) joins every reply to the [pipeline's open window](./index.md), paired with its delivery's consumed offset.

It is a publish transform for the reply position, written after the policy: `.out_reply(EosPublish::new(id)).transform(EosReplies)`, or `.batch_transform(EosReplies)` for the replies of a batch.
A `Commit::Transactional` subscription marks each delivery with its source coordinates.
The transform writes them into the reply's per-record settings, [`EosOptions`](api:ruststream_rdkafka::EosOptions), as the [`source`](./eos-pipeline.md) step does for a slot, and the pipeline pairs the reply with that offset.
The handler only returns its value: it names no publisher and no offset.
Write both: the transform on the mount, and `Commit::Transactional` with the pipeline's id on the subscription.
A delivery is acknowledged although its reply was not published, so where one of the two is missing there is no reply, and the input can be lost:

- Without the transform, the publish fails with [`KafkaError::InvalidOptions`](api:ruststream_rdkafka::KafkaError::InvalidOptions), and the first such failure for a destination is logged as an error.
  The replies of a batch take `.batch_transform(EosReplies)`; `for_batch(EosReplies)` builds, but names no source.
- A subscription in another commit mode fails the same way, and the error names the commit mode.

Which subscription such a reply came from is unknown to the pipeline, so from that failure until the service restarts no pipeline of the `KafkaBroker` commits without a publish.
The offsets of records that publish nothing wait for a window of their pipeline that publishes, which carries them, or for the restart, which delivers them again.
None of those records is lost.

The two ids have to agree as well.
A reply from a subscription whose `Commit::Transactional` names another pipeline id is refused at its first record.
That delivery is held: the subscription's committed offset does not pass it, and nothing behind it in its partition is published.
The other partitions and subscriptions go on committing.
The log names the subscription and both ids; once the service publishes through the right pipeline, a restart delivers every held record again.
Holding has two limits:

- A pipeline of another connection, that is of another `KafkaBroker`, cannot hold the delivery: the publish is refused and the input can be lost.
- `retry_after` and `max_attempts` publish a copy of the record, and the copy is refused again.

A [`TestApp`](api:ruststream::testing::TestApp) test that checks the reply catches all of this at once.

A handler that settles without a reply, a drop or an `Err(outcome)`, publishes nothing, and its offset still commits with the window.

## A reply the cluster never takes

A reply the cluster refuses, one too large for example, is read again with its record.
Mount with [`max_attempts(n)`](api:ruststream::runtime::RouterWith::max_attempts) to bound it, and name a [`dead_letter(topic)`](../../settlement/dead-letters.md#under-exactly-once) to keep the record.
At the last attempt the broker sends the record to the dead letter itself.
The transforms and publish layers of `.out_retry(..)` do not see this copy, metrics do not count it, and the handler's `.error` does not hear of it.
With no dead letter declared, the record is dropped with an error in the log.

## Example

A payment is booked on a pool of four lanes; a payment of zero is dropped.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="examples/kafka_eos_replies.rs#handler"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="examples/manual/kafka_eos_replies.rs#handler"
```

</TabItem>
</Tabs>

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="examples/kafka_eos_replies.rs#app"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="examples/manual/kafka_eos_replies.rs#app"
```

</TabItem>
</Tabs>

## Replies of a batch

A batch body's replies take the batch's position and commit with every record of the batch.
The body takes `_: Ctx<BatchPosition>`, the [`BatchPosition`](api:ruststream_rdkafka::context::keys::BatchPosition) key, so the batch's position is there for the replies.
A body that also takes the seek handle names the whole `ctx: &mut Context<'_, KafkaBatchContext>` instead.
The manual form writes the [`KafkaBatchContext`](api:ruststream_rdkafka::context::KafkaBatchContext) type in its signature.
A batch of replies is answered as one: at the cap all its records go to the dead letter, or are dropped where none is declared.
Publish through [`Out`](./eos-pipeline.md) to answer for each record.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="examples/kafka_eos_batch_replies.rs#batch"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="examples/manual/kafka_eos_batch_replies.rs#batch"
```

</TabItem>
</Tabs>
