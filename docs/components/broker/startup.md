---
sidebar_position: 3
title: Startup
description: "Startup probes the cluster within connect_timeout and waits up to assignment_timeout for each group to assign its partitions."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Startup

Startup probes the cluster within [`connect_timeout`](api:ruststream_rdkafka::KafkaBroker::connect_timeout) and waits up to [`assignment_timeout`](api:ruststream_rdkafka::KafkaBroker::assignment_timeout) for each group to assign its partitions.

The connect fetches the cluster's metadata.
A cluster that does not answer within `connect_timeout`, 30 seconds by default, fails startup with [`KafkaError::Connect`](api:ruststream_rdkafka::KafkaError::Connect).
The connect also checks the producer's properties, and opens no producer: the first publish opens it, so a service that only consumes runs none.

A subscription through a consumer group is open once the group has assigned this member its partitions and the offset each one starts from is known.
From that moment everything published to the topic reaches it.
Startup waits for each group up to `assignment_timeout`, 60 seconds by default, and then fails with [`KafkaError::Subscribe`](api:ruststream_rdkafka::KafkaError::Subscribe), naming the subscription and its group.
A new group waits the coordinator's `group.initial.rebalance.delay.ms`, three seconds by default.
A group that still holds a member which left without a word waits until that member's `session.timeout.ms` expires, 45 seconds by default.
A subscription that names its partitions with [`KafkaPartitions`](../subscriptions/kafka-partitions.md) joins no group and does not wait for one.

An exactly-once subscription may have to wait longer.
A process killed inside a transaction can leave it holding the group's committed offsets until the cluster ends it.
A subscription ends what was left under its pipeline's id, and waits for what was left under a derived one.
With no `assignment_timeout` set, a [`Commit::Transactional`](../transactions/exactly-once/index.md) subscription whose offsets go unanswered waits for the transaction's time and 15 seconds more, and at least 60 seconds.
The time is the `transaction.timeout.ms` of the broker's producer configuration, one minute by default, so the wait is 75 seconds.
An `assignment_timeout` you set is kept as it is.
A start that runs out of time fails with an error that names two ways out: raise `assignment_timeout` above the transaction's time, or start again once the transaction has ended.
Set it yourself also when the pipeline's `transaction_timeout` is longer than the broker's, or the cluster looks for expired transactions less often than every 10 seconds.

While a partition's leader moves, the cluster does not say where the partition starts: a fresh topic is still electing its leaders, or a broker is restarting.
Opening a subscription of either kind asks again until the leader answers, within the same `assignment_timeout`.

A subscription to a topic the cluster does not have yet opens without partitions.
When the topic appears, the group reads it from where [`auto.offset.reset`](../subscriptions/start-offset.md) puts it, the end of the log by default, so the record that created the topic is not read.

## Example

The probe gives up after five seconds, and each group gets twenty seconds to assign its partitions.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="examples/kafka_broker_startup.rs#broker"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="examples/manual/kafka_broker_startup.rs#broker"
```

</TabItem>
</Tabs>
