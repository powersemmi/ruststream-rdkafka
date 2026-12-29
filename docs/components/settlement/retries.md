---
sidebar_position: 3
title: Retries
description: "retry_after asks for a later delivery: the runtime republishes a copy to the subscription with its delivery count in a header."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Retries

[`retry_after(delay)`](api:ruststream::runtime::HandlerOutcome::retry_after) asks for a later delivery: the runtime republishes a copy to the subscription with its delivery count in a header.

Kafka holds no record back and counts no deliveries, so the runtime does both.
It settles the delivery, waits out the delay and publishes a copy of the record, payload and headers, to the topic the subscription reads.
The copy carries [`RETRY_COUNT_HEADER`](api:ruststream::runtime::RETRY_COUNT_HEADER) incremented, and the handler reads it like any other header.
The copy waits in the service's memory, so it is at-most-once over the delay: a process that exits before the timer fires loses it.
[`max_attempts(n)`](api:ruststream::runtime::RouterWith::max_attempts) caps the deliveries of one record at the mount site, the first one included.
Under a cap every retry, an immediate one too, travels as such a copy, because the count lives in the header; [exactly-once](#under-exactly-once) is the exception.
The delivery that reaches the cap goes to the [dead-letter topic](./dead-letters.md).
The original is settled first, so a copy, or a dead letter, that the cluster does not take is logged and lost.
The copies leave through the [`Retry`](api:ruststream::runtime::Retry) slot, which [`out_retry`](api:ruststream::runtime::RouterWith::out_retry) replaces.
A subscription over several topics names where its copies go, as [ToSourceTopic](./to-source-topic.md) shows.

## Under exactly-once

In a [`Commit::Transactional`](../transactions/exactly-once/index.md) subscription, `retry()` brings the record itself back, under a cap too.
The service counts the [attempts](../transactions/exactly-once/index.md#attempts), and the handler reads the number in the same header.
A restart starts the count over.
Use `retry()` where the result must be produced once.

`retry_after` still publishes a copy, outside the transaction, and publishes it once.
A result published before it is produced again by the copy.
A process that exits during the delay loses the record.

## Example

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="examples/kafka_retries.rs#retry_after"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="examples/manual/kafka_retries.rs#retry_after"
```

</TabItem>
</Tabs>
