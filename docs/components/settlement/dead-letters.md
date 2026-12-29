---
sidebar_position: 4
title: Dead letters
description: "dead_letter names the topic a delivery that reached its cap is republished to, payload and headers as they arrived."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Dead letters

[`dead_letter(topic)`](api:ruststream::runtime::RouterWith::dead_letter) names the topic a delivery that reached its cap is republished to, payload and headers as they arrived.

It follows [`max_attempts(n)`](api:ruststream::runtime::RouterWith::max_attempts) at the mount site.
When a [retry](./retries.md) would make the delivery the `n`-th one, the runtime settles it and publishes it to the dead-letter topic instead.
The record keeps its payload, its headers and its record key.
[`RETRY_COUNT_HEADER`](api:ruststream::runtime::RETRY_COUNT_HEADER) on it says how many times it was delivered.
A cap without a dead-letter topic rejects the spent delivery, which settles its offset, and a warning names the subscription.
The dead-letter topic is the service's own infrastructure, an ordinary topic: a subscription of the same service, or of another one, reads it.

## Under exactly-once

A dead letter of a [`Commit::Transactional`](../transactions/exactly-once/index.md) subscription leaves outside the transaction.
The offset of the record can be committed while the dead letter is still on its way, so a process killed in between loses the record.
A second dead letter is possible after a seek, a rebalance that moves the partition, or a restart that comes before that offset is committed.
A handler that published a result and then answers `retry()` at the cap gets both, the result and the dead letter.
Nothing has to be added to the mount for this.

The cluster gets up to three tries, and one where the refusal is final, a topic that does not exist for example.
A try after a refusal that a whole batch can get goes out on its own, and the letters of that topic wait for it.
A bad record the service itself publishes to the dead-letter topic can still take a letter with it, which the three tries are there for.
A dead letter the cluster never takes is lost, with an error in the log.

Workers wait for dead letters for at most half of the subscription's `max.poll.interval.ms`, 150 seconds at the default, a whole batch together.
The handler's own time comes out of the same interval, so raise it where a handler works on one record for longer than half of it.
When the wait runs out, the client goes on with the try it has, for up to `message.timeout.ms`.
The runtime is told of an error then, so `.error` may run for a letter that still arrives.
The log names the dead-letter topic and says that the client goes on with the letter; how it ends is logged too.

With `.out_retry(..)` bound to a transactional publisher that has a transaction open, the dead letter and the `retry_after` copy join that transaction instead.
The crate warns once; bind `Publish::default()`, or leave the slot unbound.

## Example

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="examples/kafka_retries.rs#declaration"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="examples/manual/kafka_retries.rs#declaration"
```

</TabItem>
</Tabs>

The dead-letter topic is read by an ordinary subscription:

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="examples/kafka_retries.rs#dead_letter"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="examples/manual/kafka_retries.rs#dead_letter"
```

</TabItem>
</Tabs>
