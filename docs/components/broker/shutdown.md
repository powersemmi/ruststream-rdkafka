---
sidebar_position: 4
title: Shutdown
description: "Shutdown flushes in-flight publishes within flush_timeout, and a publisher used afterwards reports KafkaError::Closed."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Shutdown

Shutdown flushes in-flight publishes within [`flush_timeout`](api:ruststream_rdkafka::KafkaBroker::flush_timeout), and a publisher used afterwards reports [`KafkaError::Closed`](api:ruststream_rdkafka::KafkaError::Closed).

librdkafka sends records in the background, so a publish the cluster has not yet confirmed may still sit in the producer's queue.
At shutdown the broker closes the connection first and then flushes that queue.
Before it closes the connection, it waits up to two seconds for the [exactly-once](../transactions/exactly-once/index.md) subscriptions to commit what they settled last.
What is not committed by then is read again after the restart.
A warning names the pipeline and the topic of each subscription whose last commit was not seen through.
A worker that is sending a [dead letter](../settlement/dead-letters.md#under-exactly-once) of an exactly-once subscription holds the shutdown until the cluster answers, for at most half of `max.poll.interval.ms` (150 seconds at the default).
[`shutdown_timeout`](api:ruststream::runtime::RustStream::shutdown_timeout) shortens that.
A dead letter still unanswered after the flush is logged as an error: its record is lost unless the request already made delivers it.
The flush waits up to `flush_timeout`, 30 seconds by default.
Records still queued after it fail the shutdown with [`KafkaError::Publish`](api:ruststream_rdkafka::KafkaError::Publish).
A service that never published has no producer and nothing to flush.

A publisher taken before the shutdown keeps pointing at the closed connection.
A publish through it, or a commit or an abort of its transaction, returns `KafkaError::Closed` with the topic or the transactional id, and never succeeds against the dead connection.
A tool that drives the broker by hand receives a [`ClosedKafkaBroker`](api:ruststream_rdkafka::ClosedKafkaBroker) from the shutdown; its [`unflushed_records`](api:ruststream_rdkafka::ClosedKafkaBroker::unflushed_records) is the number of records librdkafka still held.

## Example

The flush gets ten seconds, and the shipments the handler replied with reach the cluster before the service exits.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="examples/kafka_broker_shutdown.rs#broker"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="examples/manual/kafka_broker_shutdown.rs#broker"
```

</TabItem>
</Tabs>
