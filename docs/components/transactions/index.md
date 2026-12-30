---
title: Transactions
description: "transactional_id makes the publish policy transactional: publishes between begin and commit become visible together, or not at all."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Transactions

[`transactional_id`](api:ruststream_rdkafka::KafkaPublish::transactional_id) makes the publish policy transactional: publishes between begin and commit become visible together, or not at all.

The policy it returns is [`KafkaTransactionalPublish`](api:ruststream_rdkafka::KafkaTransactionalPublish), named `TransactionalPublish` in the prelude.
It pairs into a [`KafkaTransactionalPublisher`](api:ruststream_rdkafka::KafkaTransactionalPublisher), which carries the core's [`TransactionalPublisher`](api:ruststream::TransactionalPublisher) capability.
A handler bounds its slot `Out<impl TransactionalPublisher, Marker>` and calls `begin_transaction`, then `commit` or `abort`.
The producer is created and its transactions initialized at startup, when the policy pairs, so a misconfigured id fails the start.
Readers at Kafka's default `read_committed` isolation see the records of a transaction at its commit; an abort discards them on the broker.
Outside an open transaction the publisher sends like a plain one, with the exceptions [after a failure](#after-a-failure).

The transactional id is the fencing unit: initializing a producer with an id fences the previous producer that held it.
So the id is stable and unique per running instance, for example one per replica.
A shared id does not keep two instances from both writing, because the fenced publisher goes on under a derived id.
During a rolling restart the new instance takes the id over, even if it then fails to start: a transactional publisher as it starts, an exactly-once pipeline when its subscription opens.
The running instance goes on under `<id>.r1`.
A transaction may take as long as the producer's `transaction.timeout.ms`, 60 seconds by default, and each call about it may wait that long.
The work of a transaction has to be over after nine tenths of that time, or it is aborted while the coordinator still holds it.
[`transaction_timeout`](api:ruststream_rdkafka::KafkaTransactionalPublish::transaction_timeout) sets that property: with `transaction_timeout(Duration::from_secs(10))` the calls wait 10 seconds, and the coordinator aborts a transaction open longer than that.
The client refuses the start when a `message.timeout.ms` or `socket.timeout.ms` you set is above it.
[`queue_timeout`](api:ruststream_rdkafka::KafkaTransactionalPublish::queue_timeout) bounds the wait for space in librdkafka's local queue.

One producer runs one transaction at a time.
A second `begin_transaction` while one is open returns [`KafkaError::TransactionBusy`](api:ruststream_rdkafka::KafkaError::TransactionBusy), and a `commit` or `abort` with nothing open returns [`KafkaError::NoTransaction`](api:ruststream_rdkafka::KafkaError::NoTransaction).
So the handlers of a `workers(n)` pool do not share one transactional publisher; [`per_partition`](./per-partition.md) gives each source partition a publisher of its own.
The [test harness](../testing/index.md) records what the handler sent through the slot, committed or not, while the topic shows only what was committed.

## After a failure

A failed `commit` closes the transaction.
The handler answers `retry()`, and the redelivered order is published in a new transaction.

[`KafkaError::TransactionOutcomeUnknown`](api:ruststream_rdkafka::KafkaError::TransactionOutcomeUnknown) is different: the commit was sent and not answered in time, so its records may or may not become visible.
A service that answers `retry()` here may publish its output twice.
The next `begin_transaction` settles the old commit first, and when that commit went through, the redelivery publishes the records again.
A service that must not repeat them calls `commit` again, which resumes the same commit.

A producer is dead once another instance has taken its id, or its transaction has run past its time.
Nothing of that transaction is sent again.
The next `begin_transaction` creates a producer under `<id>.r1`, then `.r2`, and logs one warning.
A replacement that fails answers after a second, so a handler that answers `retry()` tries about once a second.

A record published into a transaction never leaves outside it.
After a failed `begin_transaction`, while the producer is dead, while a commit is still flushing its records, and while an abort is unanswered, a publish returns [`KafkaError::NoTransaction`](api:ruststream_rdkafka::KafkaError::NoTransaction) with the record.
While a commit is unanswered it returns `TransactionOutcomeUnknown`.
Once a failed commit has been aborted, the publisher publishes like a plain one again, so a handler begins a new transaction before it publishes more.

After the cluster refused a record of a transaction, the next transaction of this publisher that writes to the same partition may fail too, though nothing is wrong with it.
Its publish and its commit both return an error, so nothing is lost in silence.
The service repeats it like any failed transaction, and the one after works.
To keep the size of a record from causing this, set the producer's [`message.max.bytes`](../broker/config.md) at least 100 bytes below the topic's `max.message.bytes`.

A plain transactional publisher does not commit the input its service reads, so that service is at-least-once.

## Choosing the kind of transaction

| Property | [exactly-once pipeline](./exactly-once/index.md) | [`per_partition()`](./per-partition.md) |
|---|---|---|
| transaction | one for all partitions and workers | one per partition |
| input offsets | committed inside it | committed apart; the service is at-least-once |
| a failure | ends everybody's window, which is delivered again | stays in its partition |

The pipeline is what Kafka calls exactly-once v2 ([KIP-447](https://cwiki.apache.org/confluence/display/KAFKA/KIP-447%3A+Producer+scalability+for+exactly+once+semantics)): the consumer group's metadata protects its offsets.
Kafka's earlier form, v1, gave each input partition a producer and a transactional id of its own.

## Example

An order ships one record per item, in one transaction.
An item without a name aborts the transaction, which discards the shipments already sent.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="examples/kafka_transactions.rs#handler"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="examples/manual/kafka_transactions.rs#handler"
```

</TabItem>
</Tabs>

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="examples/kafka_transactions.rs#app"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="examples/manual/kafka_transactions.rs#app"
```

</TabItem>
</Tabs>

## Access control

With ACLs the service needs `Write` and `Describe` on its transactional id as a prefix, which covers the derived ids:

```bash
kafka-acls.sh --bootstrap-server <host> --add --allow-principal User:<service> --operation Write --operation Describe --transactional-id <id> --resource-pattern-type prefixed
```

A prefix is matched as text, so the prefix `enrich-1` also covers `enrich-10`.
