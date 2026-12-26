//! A delivery handed back with `retry()` must not stop the consumer from polling Kafka, against a
//! real cluster.
//!
//! A consumer that is not polled for `max.poll.interval.ms` leaves its group, and its partitions
//! go to another member while this one still handles their records. Every test is a no-op unless
//! `KAFKA_TEST_URL` points at a cluster (see `just test-brokers`).

#![cfg(feature = "testing")]

use std::collections::{HashMap, HashSet};
use std::convert::Infallible;
use std::future::Future;
use std::process;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use rdkafka::consumer::{BaseConsumer, Consumer as _};
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::util::Timeout;
use rdkafka::{ClientConfig, Message as _, Offset, TopicPartitionList};
use ruststream::runtime::{
    App, AppInfo, Ctx, HandlerOutcome, Out, RustStream, SubscriberSettings as _,
};
use ruststream::{OutSlot, Outgoing, Publisher, Seeker as _, nonzero, subscriber};
use ruststream_rdkafka::context::keys::{Position, SeekHandle};
use ruststream_rdkafka::context::{KafkaBatchContext, KafkaContext};
use ruststream_rdkafka::{
    Commit, EosOptions, EosPublishSteps as _, KafkaBroker, KafkaEosPublish, KafkaPosition,
    KafkaTopic, StartOffset,
};
#[cfg(feature = "schema-registry")]
use ruststream_rdkafka::{SchemaRegistry, SchemaType};
use serde::{Deserialize, Serialize};
use tokio::sync::{Notify, oneshot};
use tokio::task;
use tokio::time::{Instant, sleep};

use crate::live;
use crate::live_eos_replies::{global_log, seek_backs};

/// `max.poll.interval.ms` of every member here; the session timeout is the same, the lowest a
/// cluster accepts by default.
const MAX_POLL: Duration = Duration::from_secs(6);
/// How long past the interval a member is watched: librdkafka notices the overrun within a second
/// and the group rebalances on the next heartbeat.
const MARGIN: Duration = Duration::from_secs(6);
/// How long a group may take to form and hand over the first record.
const JOINS_WITHIN: Duration = Duration::from_secs(30);
/// How often the group is described while it is watched.
const PROBE: Duration = Duration::from_millis(250);

#[derive(Debug, Serialize, Deserialize, Outgoing)]
struct Order {
    id: u64,
}

/// The output of the exactly-once pipeline, which the handler declares and never publishes to.
#[derive(OutSlot)]
#[publishes(Order)]
struct Forwarded;

/// What a subscription's handler saw, shared with the test watching it.
#[derive(Debug, Clone)]
struct Probe {
    calls: Arc<AtomicU64>,
    stop: Arc<AtomicBool>,
}

impl Probe {
    fn new() -> Self {
        Self {
            calls: Arc::default(),
            stop: Arc::default(),
        }
    }

    fn hit(&self) {
        self.calls.fetch_add(1, Ordering::SeqCst);
    }

    fn calls(&self) -> u64 {
        self.calls.load(Ordering::SeqCst)
    }

    fn stop(&self) {
        self.stop.store(true, Ordering::SeqCst);
    }

    /// `retry()` until the test is done watching, so the service can stop.
    async fn retry_until_stopped(&self) -> HandlerOutcome {
        self.hit();
        // The retry loop never waits for anything, so it gives the other tasks a turn itself.
        task::yield_now().await;
        if self.stop.load(Ordering::SeqCst) {
            HandlerOutcome::ack()
        } else {
            HandlerOutcome::retry()
        }
    }
}

#[subscriber(KafkaTopic)]
async fn always_retry(
    _order: &Order,
    ctx: &mut Context<'_, KafkaContext, Probe>,
) -> HandlerOutcome {
    ctx.state().retry_until_stopped().await
}

#[subscriber(KafkaTopic)]
async fn retry_batch(
    _orders: &[Order],
    ctx: &mut Context<'_, KafkaBatchContext, Probe>,
) -> HandlerOutcome {
    ctx.state().retry_until_stopped().await
}

#[subscriber(KafkaTopic)]
async fn take(_order: &Order, ctx: &mut Context<'_, KafkaContext, Probe>) -> HandlerOutcome {
    ctx.state().hit();
    HandlerOutcome::ack()
}

/// Per-run unique names, so a rerun never reads another run's records.
fn unique(base: &str) -> String {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    format!(
        "rkp-{base}-{}-{}",
        process::id(),
        COUNTER.fetch_add(1, Ordering::Relaxed)
    )
}

/// A member whose poll interval is short enough to overrun inside a test.
fn source(topic: &str, group: &str, client: &str, commit: Commit) -> KafkaTopic {
    KafkaTopic::new(topic)
        .group(group)
        .start(StartOffset::Earliest)
        .commit(commit)
        .config("client.id", client)
        .config("session.timeout.ms", MAX_POLL.as_millis().to_string())
        .config("max.poll.interval.ms", MAX_POLL.as_millis().to_string())
        .config("heartbeat.interval.ms", "500")
}

/// A one-partition topic holding `records` orders.
async fn seeded(url: &str, base: &str, records: u64) -> String {
    let topic = unique(base);
    live::create_topic(url, &topic, 1).await;
    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", url)
        .create()
        .expect("producer");
    for id in 0..records {
        let payload = serde_json::to_vec(&Order { id }).expect("encode");
        producer
            .send(
                FutureRecord::<(), [u8]>::to(&topic).payload(&payload),
                Timeout::After(JOINS_WITHIN),
            )
            .await
            .expect("the cluster accepts the record");
    }
    topic
}

/// The members of `group`, each as its client id and whether it is assigned a partition.
async fn members(url: &str, group: &str) -> Vec<(String, bool)> {
    let (url, group) = (url.to_owned(), group.to_owned());
    task::spawn_blocking(move || {
        let probe: BaseConsumer = ClientConfig::new()
            .set("bootstrap.servers", &url)
            .create()
            .expect("probe");
        let list = probe
            .fetch_group_list(Some(&group), Duration::from_secs(10))
            .expect("group list");
        list.groups().first().map_or_else(Vec::new, |found| {
            found
                .members()
                .iter()
                .map(|member| {
                    // A consumer protocol assignment is a version, the number of topics, then
                    // the topics.
                    let holds = member
                        .assignment()
                        .and_then(|bytes| bytes.get(2..6))
                        .is_some_and(|topics| topics != [0; 4]);
                    (member.client_id().to_owned(), holds)
                })
                .collect()
        })
    })
    .await
    .expect("probe task")
}

/// Waits until `done` holds or `deadline` passes, and says whether it held.
async fn until(deadline: Duration, mut done: impl FnMut() -> bool) -> bool {
    let deadline = Instant::now() + deadline;
    while !done() {
        if Instant::now() >= deadline {
            return false;
        }
        sleep(Duration::from_millis(20)).await;
    }
    true
}

/// Runs `app` while `watch` observes it, then stops the service.
// A test drives the app on its own task; the app's cold path carries no Send.
#[allow(clippy::future_not_send)]
async fn watched<A: App, Seen>(app: A, probe: &Probe, watch: impl Future<Output = Seen>) -> Seen {
    let (done, stopped) = oneshot::channel::<()>();
    let service = App::run_until(app, async move {
        let _ = stopped.await;
    });
    let watching = async {
        let seen = watch.await;
        probe.stop();
        let _ = done.send(());
        seen
    };
    let (ran, seen) = tokio::join!(service, watching);
    ran.expect("the service runs");
    seen
}

/// What a watched group looked like once the interval had passed.
#[derive(Debug)]
struct Watched {
    /// How long after the first delivery the group lost the member, if it did.
    left_after: Option<Duration>,
    members: Vec<(String, bool)>,
    calls: u64,
    /// The handler calls of the first five seconds, per second.
    calls_per_second: u64,
    /// The handler calls of the last second watched.
    calls_in_last_second: u64,
}

/// Watches the one member of `group` from its first delivery until the interval has passed.
async fn watch_member(url: &str, group: &str, probe: &Probe) -> Watched {
    assert!(
        until(JOINS_WITHIN, || probe.calls() > 0).await,
        "the record was never delivered"
    );
    let first = Instant::now();
    let mut left_after = None;
    let mut per_second = None;
    let mut marks = Vec::new();
    while first.elapsed() < MAX_POLL + MARGIN {
        if per_second.is_none() && first.elapsed() >= Duration::from_secs(5) {
            per_second = Some(probe.calls() / 5);
        }
        marks.push((Instant::now(), probe.calls()));
        if left_after.is_none() && members(url, group).await.is_empty() {
            left_after = Some(first.elapsed());
        }
        sleep(PROBE).await;
    }
    let calls = probe.calls();
    let a_second_ago = marks
        .iter()
        .rev()
        .find(|(at, _)| at.elapsed() >= Duration::from_secs(1))
        .map_or(0, |(_, calls)| *calls);
    Watched {
        left_after,
        members: members(url, group).await,
        calls,
        calls_per_second: per_second.unwrap_or_default(),
        calls_in_last_second: calls - a_second_ago,
    }
}

/// Asserts that the member retried records are delivered to is still in its group.
fn assert_still_a_member(seen: &Watched) {
    assert!(
        seen.calls_in_last_second > 0,
        "the handler stopped being called: {seen:?}",
    );
    assert!(
        seen.left_after.is_none() && seen.members == [("holder".to_owned(), true)],
        "a member whose handler keeps answering retry() must stay in its group and keep its \
         partition past max.poll.interval.ms (called {} times, {} per second): {seen:?}",
        seen.calls,
        seen.calls_per_second,
    );
}

/// One member under `commit`, mounted by `$mount`, whose handler never stops answering `retry()`.
macro_rules! a_member_that_keeps_retrying_stays {
    (
        $(#[$doc:meta])*
        $name:ident, records: $records:expr,
        |$b:ident, $source:ident, $id:ident| $commit:expr, $mount:expr
    ) => {
        $(#[$doc])*
        #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
        async fn $name() {
            let Some(url) = live::url("KAFKA_TEST_URL") else {
                return;
            };
            let topic = seeded(&url, "one", $records).await;
            let group = unique("one-group");
            let $id = unique("one-pipeline");
            let $source = source(&topic, &group, "holder", $commit);
            let probe = Probe::new();
            let state = probe.clone();
            let app = RustStream::new(AppInfo::new("holder", "0.0.0"))
                .on_startup(async move |()| Ok::<_, Infallible>(state))
                .with_broker(KafkaBroker::new([url.clone()]), |$b| $mount);
            let seen = watched(app, &probe, watch_member(&url, &group, &probe)).await;
            assert_still_a_member(&seen);
        }
    };
}

a_member_that_keeps_retrying_stays!(
    /// Native batches: the handed-back records fill the batch, so collecting it takes nothing
    /// from Kafka.
    a_member_that_keeps_retrying_a_full_batch_stays_in_its_group,
    records: 4,
    |b, source, _id| Commit::Tracked, b.include(retry_batch.map_source(|_| source).batch(nonzero!(4)))
);

/// The first instance takes the record alone, then the second joins. The group assigns by member
/// id, which starts with the client id, so the one partition stays with `holder` through the
/// rebalance for as long as `holder` is a member: the record reaches `second` only if `holder` was
/// put out of the group.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_retried_record_is_not_given_to_a_second_instance() {
    Box::pin(a_retried_record_stays_with_its_member(None)).await;
}

/// The same while librdkafka has statistics to report: each report is an event ahead of the
/// rebalance in the consumer's queue, and one poll of the queue serves one event.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_rebalance_behind_statistics_does_not_put_a_retrying_member_out() {
    Box::pin(a_retried_record_stays_with_its_member(Some(
        Duration::from_millis(100),
    )))
    .await;
}

// A test drives the app on its own task; the app's cold path carries no Send.
#[allow(clippy::future_not_send)]
async fn a_retried_record_stays_with_its_member(statistics: Option<Duration>) {
    let Some(url) = live::url("KAFKA_TEST_URL") else {
        return;
    };
    global_log();
    // A backlog behind the retried record, so the consumer holds a full prefetch at every poll.
    let topic = seeded(&url, "two", 1_000).await;
    let group = unique("two-group");
    let mut holding = source(&topic, &group, "holder", Commit::Tracked);
    if let Some(every) = statistics {
        holding = holding.config("statistics.interval.ms", every.as_millis().to_string());
    }
    let joining = source(&topic, &group, "second", Commit::Tracked);
    let (held, taken) = (Probe::new(), Probe::new());
    let (held_state, taken_state) = (held.clone(), taken.clone());
    let holder = RustStream::new(AppInfo::new("holder", "0.0.0"))
        .on_startup(async move |()| Ok::<_, Infallible>(held_state))
        .with_broker(KafkaBroker::new([url.clone()]), |b| {
            b.include(always_retry.map_source(|_| holding))
        });
    let second = RustStream::new(AppInfo::new("second", "0.0.0"))
        .on_startup(async move |()| Ok::<_, Infallible>(taken_state))
        .with_broker(KafkaBroker::new([url.clone()]), |b| {
            b.include(take.map_source(|_| joining))
        });
    let watch = async {
        assert!(
            until(JOINS_WITHIN, || held.calls() > 0).await,
            "the first instance never got the record"
        );
        watched(second, &taken, async {
            let got_it = until(MAX_POLL + MARGIN, || taken.calls() > 0).await;
            let before = held.calls();
            sleep(Duration::from_secs(2)).await;
            (got_it, held.calls() - before, members(&url, &group).await)
        })
        .await
    };
    let (second_got_it, first_calls_afterwards, members) =
        Box::pin(watched(holder, &held, watch)).await;
    assert!(
        !second_got_it,
        "the second instance got the record while the first still handles it: the first was \
         called {first_calls_afterwards} more times in the two seconds after, members {members:?}",
    );
    // The partitions are paused for each poll, so none takes a record it has to seek back to:
    // such a seek would undo one a handler made in between.
    assert_eq!(seek_backs(&topic), [""; 0]);
}

/// How long a record is retried where the test needs one poll or more inside the loop: the poll
/// is owed every third of the interval.
const RETRIED_FOR: Duration = Duration::from_secs(3);

/// One handler call.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct Call {
    partition: i32,
    offset: i64,
}

/// What a scripted handler saw, and how long it has been retrying.
#[derive(Debug, Clone, Default)]
struct Script {
    calls: Arc<Mutex<Vec<Call>>>,
    retrying_since: Arc<Mutex<HashMap<Call, Instant>>>,
    /// The records whose retries have been acted on, so a replay is not scripted twice.
    done: Arc<Mutex<HashSet<Call>>>,
    output: String,
}

impl Script {
    /// Records the call and says how long its record has been retried, `None` once its script
    /// has run out.
    fn hit(&self, call: Call) -> Option<Duration> {
        self.calls.lock().expect("calls").push(call);
        if self.done.lock().expect("done").contains(&call) {
            return None;
        }
        let since = *self
            .retrying_since
            .lock()
            .expect("since")
            .entry(call)
            .or_insert_with(Instant::now);
        Some(since.elapsed())
    }

    fn finish(&self, call: Call) {
        self.done.lock().expect("done").insert(call);
    }

    /// The calls in order, a run of one record's retries counted once.
    fn runs(&self) -> Vec<Call> {
        let mut calls = self.calls.lock().expect("calls").clone();
        calls.dedup();
        calls
    }
}

async fn retried() -> HandlerOutcome {
    task::yield_now().await;
    HandlerOutcome::retry()
}

/// Retries the first record it gets and the hundredth, each for a while, and takes the rest.
#[subscriber(KafkaTopic)]
async fn retry_two(
    _order: &Order,
    ctx: &mut Context<'_, KafkaContext, Script>,
    Ctx(position): Ctx<Position>,
) -> HandlerOutcome {
    let call = Call {
        partition: position.partition(),
        offset: position.offset(),
    };
    let script = ctx.state().clone();
    let Some(elapsed) = script.hit(call) else {
        return HandlerOutcome::ack();
    };
    let delivered = script.retrying_since.lock().expect("since").len();
    if (delivered == 1 || delivered == 100) && elapsed < RETRIED_FOR {
        return retried().await;
    }
    script.finish(call);
    HandlerOutcome::ack()
}

/// Retries offset 0 and then seeks to 5, retries 5 and then seeks back to 2, both while the
/// record it holds has been retried long enough to be polled for.
#[subscriber(KafkaTopic)]
async fn retry_then_seek(
    _order: &Order,
    ctx: &mut Context<'_, KafkaContext, Script>,
    Ctx(position): Ctx<Position>,
    Ctx(seeker): Ctx<SeekHandle>,
) -> HandlerOutcome {
    let call = Call {
        partition: position.partition(),
        offset: position.offset(),
    };
    let target = match call.offset {
        0 => Some(5),
        5 => Some(2),
        _ => None,
    };
    let script = ctx.state().clone();
    let (Some(target), Some(elapsed)) = (target, script.hit(call)) else {
        return HandlerOutcome::ack();
    };
    if elapsed >= RETRIED_FOR {
        script.finish(call);
        seeker
            .seek(KafkaPosition::offset(0, target))
            .await
            .expect("seek");
    }
    retried().await
}

/// The exactly-once pipeline: the first record is retried past the poll interval, then publishes
/// and is retried, which aborts its window, then is retried again on the replay.
#[subscriber(KafkaTopic)]
async fn retry_abort_retry(
    order: &Order,
    ctx: &mut Context<'_, KafkaContext, Script>,
    Ctx(position): Ctx<Position>,
    Out(forwarded): Out<impl Publisher<Options = EosOptions>, Forwarded>,
) -> HandlerOutcome {
    let call = Call {
        partition: position.partition(),
        offset: position.offset(),
    };
    let script = ctx.state().clone();
    let elapsed = script.hit(call);
    if order.id == 0
        && let Some(elapsed) = elapsed
        && elapsed < MAX_POLL + MARGIN
    {
        return retried().await;
    }
    let sent = forwarded
        .message(&Order { id: order.id })
        .to(script.output.as_str())
        .source(position)
        .publish()
        .await;
    if sent.is_err() {
        return retried().await;
    }
    if order.id == 0 && elapsed.is_some() {
        // Published into the window, so this retry aborts it and the record is read again.
        script.finish(call);
        return retried().await;
    }
    HandlerOutcome::ack()
}

/// A topic of `partitions` partitions holding `records` orders, dealt out in turn.
async fn spread(url: &str, base: &str, partitions: i32, records: u64) -> String {
    let topic = unique(base);
    live::create_topic(url, &topic, partitions).await;
    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", url)
        .create()
        .expect("producer");
    for id in 0..records {
        let payload = serde_json::to_vec(&Order { id }).expect("encode");
        let partition = i32::try_from(id % u64::from(partitions.unsigned_abs())).expect("small");
        producer
            .send(
                FutureRecord::<(), [u8]>::to(&topic)
                    .partition(partition)
                    .payload(&payload),
                Timeout::After(JOINS_WITHIN),
            )
            .await
            .expect("the cluster accepts the record");
    }
    topic
}

/// Every record of two partitions is delivered once and in order around two long retries, which
/// each had the consumer polled: nothing the poll discarded is lost, and nothing gets ahead of
/// the record retried.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_records_around_a_long_retry_are_delivered_once_and_in_order() {
    let Some(url) = live::url("KAFKA_TEST_URL") else {
        return;
    };
    let topic = spread(&url, "count", 2, 400).await;
    let source = source(&topic, &unique("count-group"), "holder", Commit::Tracked);
    let script = Script::default();
    let state = script.clone();
    let app = RustStream::new(AppInfo::new("holder", "0.0.0"))
        .on_startup(async move |()| Ok::<_, Infallible>(state))
        .with_broker(KafkaBroker::new([url.clone()]), |b| {
            b.include(retry_two.map_source(|_| source))
        });
    let probe = Probe::new();
    let all = async {
        let done = until(JOINS_WITHIN, || {
            script.done.lock().expect("done").len() == 400
        })
        .await;
        // Long enough for a repeated record to show.
        sleep(Duration::from_secs(1)).await;
        done
    };
    let done = watched(app, &probe, all).await;
    let runs = script.runs();
    assert!(done, "not every record was handled: {} runs", runs.len());
    for partition in 0..2 {
        let offsets: Vec<i64> = runs
            .iter()
            .filter(|call| call.partition == partition)
            .map(|call| call.offset)
            .collect();
        assert_eq!(
            offsets,
            (0..200).collect::<Vec<_>>(),
            "partition {partition}"
        );
    }
    let calls = script.calls.lock().expect("calls").len();
    assert!(
        calls > 400 + 2,
        "the two records were retried: {calls} calls"
    );
}

/// A seek made while a record has been retried long enough to be polled for lands where it was
/// told: the pause and resume of the poll do not undo it, and the retried record is released.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_seek_out_of_a_long_retry_lands_where_it_was_told() {
    let Some(url) = live::url("KAFKA_TEST_URL") else {
        return;
    };
    let topic = seeded(&url, "seek", 10).await;
    let source = source(&topic, &unique("seek-group"), "holder", Commit::Tracked);
    let script = Script::default();
    let state = script.clone();
    let app = RustStream::new(AppInfo::new("holder", "0.0.0"))
        .on_startup(async move |()| Ok::<_, Infallible>(state))
        .with_broker(KafkaBroker::new([url.clone()]), |b| {
            b.include(retry_then_seek.map_source(|_| source))
        });
    let probe = Probe::new();
    let all = async {
        until(JOINS_WITHIN, || {
            script.runs().last().is_some_and(|call| call.offset == 9)
                && script.done.lock().expect("done").len() == 2
        })
        .await;
        sleep(Duration::from_secs(1)).await;
    };
    watched(app, &probe, all).await;
    let offsets: Vec<i64> = script.runs().iter().map(|call| call.offset).collect();
    assert_eq!(offsets, [0, 5, 2, 3, 4, 5, 6, 7, 8, 9]);
}

/// The values of every committed record of `topic`.
async fn committed(url: &str, topic: &str) -> Vec<u64> {
    let (url, topic) = (url.to_owned(), topic.to_owned());
    task::spawn_blocking(move || {
        let reader: BaseConsumer = ClientConfig::new()
            .set("bootstrap.servers", &url)
            .set("group.id", unique("committed"))
            .set("isolation.level", "read_committed")
            .create()
            .expect("reader");
        let mut list = TopicPartitionList::new();
        list.add_partition_offset(&topic, 0, Offset::Beginning)
            .expect("offset");
        reader.assign(&list).expect("assign");
        let mut ids = Vec::new();
        while let Some(message) = reader.poll(Duration::from_secs(3)) {
            let message = message.expect("the output is readable");
            let Order { id } =
                serde_json::from_slice(message.payload().expect("a payload")).expect("decodes");
            ids.push(id);
        }
        ids
    })
    .await
    .expect("reader task")
}

/// Under `Commit::Transactional` a record retried with nothing published keeps the member in its
/// group past the interval; its window aborting inside the loop takes the partition back, and
/// every output is still committed once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_exactly_once_member_keeps_its_group_through_a_long_retry_and_a_rewind() {
    let Some(url) = live::url("KAFKA_TEST_URL") else {
        return;
    };
    let topic = seeded(&url, "eos", 5).await;
    let output = unique("eos-out");
    live::create_topic(&url, &output, 1).await;
    let group = unique("eos-group");
    let pipeline = unique("eos-pipeline");
    let source = source(
        &topic,
        &group,
        "holder",
        Commit::Transactional(pipeline.clone()),
    );
    let script = Script {
        output: output.clone(),
        ..Script::default()
    };
    let state = script.clone();
    let app = RustStream::new(AppInfo::new("holder", "0.0.0"))
        .on_startup(async move |()| Ok::<_, Infallible>(state))
        .with_broker(KafkaBroker::new([url.clone()]), |b| {
            b.include(retry_abort_retry.map_source(|_| source))
                .out(Forwarded, KafkaEosPublish::new(pipeline))
                .build()
        });
    let probe = Probe::new();
    let watch = async {
        assert!(
            until(JOINS_WITHIN, || !script
                .calls
                .lock()
                .expect("calls")
                .is_empty())
            .await,
            "the record was never delivered"
        );
        let first = Instant::now();
        let mut left = None;
        while first.elapsed() < MAX_POLL + MARGIN {
            if left.is_none() && members(&url, &group).await.is_empty() {
                left = Some(first.elapsed());
            }
            sleep(PROBE).await;
        }
        assert!(
            until(JOINS_WITHIN, || {
                script.runs().last().is_some_and(|call| call.offset == 4)
            })
            .await,
            "the records behind the retried one were never handled: {:?}",
            script.runs()
        );
        (left, committed(&url, &output).await)
    };
    let (left, mut ids) = watched(app, &probe, watch).await;
    assert_eq!(left, None, "the member left its group");
    ids.sort_unstable();
    assert_eq!(
        ids,
        [0, 1, 2, 3, 4],
        "every output is committed exactly once"
    );
}

/// Retries the first record of partition 0 it gets, until the test stops it, and takes the rest.
#[subscriber(KafkaTopic)]
async fn retry_on_partition_zero(
    _order: &Order,
    ctx: &mut Context<'_, KafkaContext, (Script, Probe)>,
    Ctx(position): Ctx<Position>,
) -> HandlerOutcome {
    let (script, probe) = ctx.state().clone();
    if position.partition() != 0 {
        return HandlerOutcome::ack();
    }
    script.hit(Call {
        partition: 0,
        offset: position.offset(),
    });
    probe.retry_until_stopped().await
}

#[subscriber(KafkaTopic)]
async fn log_calls(
    _order: &Order,
    ctx: &mut Context<'_, KafkaContext, Script>,
    Ctx(position): Ctx<Position>,
) -> HandlerOutcome {
    ctx.state().hit(Call {
        partition: position.partition(),
        offset: position.offset(),
    });
    HandlerOutcome::ack()
}

/// A second member that takes the partition while its record is being retried, with a backlog of
/// eight partitions fetched: the holder's next poll sees the revoke behind that backlog, releases
/// the delivery and is not called with it again, and the second member alone handles it. The
/// second member's id sorts first, so partition 0 moves to it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_partition_revoked_during_a_retry_releases_the_retried_delivery() {
    let Some(url) = live::url("KAFKA_TEST_URL") else {
        return;
    };
    let topic = spread(&url, "revoke", 8, 400).await;
    let group = unique("revoke-group");
    let (holding, joining) = (
        source(&topic, &group, "holder", Commit::Tracked),
        source(&topic, &group, "a-second", Commit::Tracked),
    );
    let retried_record = Call {
        partition: 0,
        offset: 0,
    };
    let (held, held_probe, taken) = (Script::default(), Probe::new(), Script::default());
    let (held_state, taken_state) = ((held.clone(), held_probe.clone()), taken.clone());
    let holder = RustStream::new(AppInfo::new("holder", "0.0.0"))
        .on_startup(async move |()| Ok::<_, Infallible>(held_state))
        .with_broker(KafkaBroker::new([url.clone()]), |b| {
            b.include(retry_on_partition_zero.map_source(|_| holding))
        });
    let second = RustStream::new(AppInfo::new("a-second", "0.0.0"))
        .on_startup(async move |()| Ok::<_, Infallible>(taken_state))
        .with_broker(KafkaBroker::new([url.clone()]), |b| {
            b.include(log_calls.map_source(|_| joining))
        });
    let holder_calls = || held.calls.lock().expect("calls").len();
    let watch = async {
        assert!(
            until(JOINS_WITHIN, || holder_calls() > 0).await,
            "the first instance never got the record"
        );
        let stopped = Probe::new();
        watched(second, &stopped, async {
            // Timed from the moment the rebalance is asked for: the second instance's start is
            // not part of it.
            let asked_by = Instant::now() + JOINS_WITHIN;
            while members(&url, &group).await.len() < 2 {
                assert!(
                    Instant::now() < asked_by,
                    "the second member never joined the group"
                );
                sleep(PROBE).await;
            }
            let joined = Instant::now();
            let got_it = until(JOINS_WITHIN, || taken.runs().contains(&retried_record)).await;
            let after = joined.elapsed();
            let before = holder_calls();
            sleep(Duration::from_secs(1)).await;
            (
                got_it,
                after,
                holder_calls() - before,
                members(&url, &group).await,
            )
        })
        .await
    };
    let (got_it, after, held_after, members) = Box::pin(watched(holder, &held_probe, watch)).await;
    assert!(got_it, "the second member never got the record");
    assert!(
        after < MAX_POLL,
        "the rebalance waited {after:?} for the holder's poll"
    );
    assert_eq!(held_after, 0, "the holder was called again: {members:?}");
    assert_eq!(
        members.len(),
        2,
        "both members stay in the group: {members:?}"
    );
}

/// The handler's runs: each call is retried after that long, and the call past them takes the
/// record. The first run is longer than a poll period, so a poll follows it. Each of the others is
/// shorter than a period, and together they are longer than the interval.
const RUNS: [Duration; 6] = [
    Duration::from_millis(2_500),
    Duration::from_millis(1_900),
    Duration::from_millis(1_800),
    Duration::from_millis(1_900),
    Duration::from_millis(1_800),
    Duration::from_millis(1_900),
];

#[subscriber(KafkaTopic)]
async fn retry_slowly(
    _order: &Order,
    ctx: &mut Context<'_, KafkaContext, Probe>,
) -> HandlerOutcome {
    let probe = ctx.state().clone();
    let run = usize::try_from(probe.calls()).expect("a few calls");
    probe.hit();
    let Some(&takes) = RUNS.get(run) else {
        return HandlerOutcome::ack();
    };
    // The work of one run, not a wait for anything.
    sleep(takes).await;
    HandlerOutcome::retry()
}

/// Runs of different lengths, each shorter than the interval: a poll is owed by the time since
/// the last one, not since the last look that asked. The second record is the one read ahead, so
/// the retried one is polled for only when a poll is due.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn runs_of_different_lengths_leave_no_interval_without_a_poll() {
    let Some(url) = live::url("KAFKA_TEST_URL") else {
        return;
    };
    let topic = seeded(&url, "uneven", 2).await;
    let group = unique("uneven-group");
    let source = source(&topic, &group, "holder", Commit::Tracked);
    let probe = Probe::new();
    let state = probe.clone();
    let app = RustStream::new(AppInfo::new("holder", "0.0.0"))
        .on_startup(async move |()| Ok::<_, Infallible>(state))
        .with_broker(KafkaBroker::new([url.clone()]), |b| {
            b.include(retry_slowly.map_source(|_| source))
        });
    let watch = async {
        assert!(
            until(JOINS_WITHIN, || probe.calls() > 0).await,
            "the record was never delivered"
        );
        let first = Instant::now();
        let mut left = None;
        while first.elapsed() < RUNS.iter().sum::<Duration>() + Duration::from_secs(2) {
            if left.is_none() && members(&url, &group).await.is_empty() {
                left = Some(first.elapsed());
            }
            sleep(PROBE).await;
        }
        (left, probe.calls())
    };
    let (left, calls) = watched(app, &probe, watch).await;
    assert_eq!(left, None, "the member left its group");
    assert_eq!(
        calls,
        RUNS.len() as u64 + 2,
        "the first record was retried after each run, then it and the second were taken"
    );
}

/// Produces one order to `partition` of `topic`.
async fn produce(url: &str, topic: &str, partition: i32, id: u64) {
    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", url)
        .create()
        .expect("producer");
    let payload = serde_json::to_vec(&Order { id }).expect("encode");
    producer
        .send(
            FutureRecord::<(), [u8]>::to(topic)
                .partition(partition)
                .payload(&payload),
            Timeout::After(JOINS_WITHIN),
        )
        .await
        .expect("the cluster accepts the record");
}

/// Retries what partition 1 holds until the test stops it, and takes the rest.
#[subscriber(KafkaTopic)]
async fn retry_on_partition_one(
    _order: &Order,
    ctx: &mut Context<'_, KafkaContext, (Script, Probe)>,
    Ctx(position): Ctx<Position>,
) -> HandlerOutcome {
    let (script, probe) = ctx.state().clone();
    script.hit(Call {
        partition: position.partition(),
        offset: position.offset(),
    });
    if position.partition() == 1 && position.offset() == 0 {
        return probe.retry_until_stopped().await;
    }
    HandlerOutcome::ack()
}

/// How often `script` saw `call`.
fn seen(script: &Script, call: Call) -> usize {
    let calls = script.calls.lock().expect("calls");
    calls.iter().filter(|&&made| made == call).count()
}

/// A member joins while the holder retries a record of partition 1 and has read ahead the only
/// record of partition 0. The second member's id decides which partition moves to it. Either way
/// the record read ahead is handled once, by the member that owns its partition, and afterwards
/// neither partition is left paused.
// A test drives the app on its own task; the app's cold path carries no Send.
#[allow(clippy::future_not_send)]
async fn a_record_read_ahead_across_a_rebalance(second_id: &'static str) {
    let Some(url) = live::url("KAFKA_TEST_URL") else {
        return;
    };
    let topic = unique("ahead");
    live::create_topic(&url, &topic, 2).await;
    produce(&url, &topic, 1, 0).await;
    let group = unique("ahead-group");
    let (holding, joining) = (
        source(&topic, &group, "holder", Commit::Tracked),
        source(&topic, &group, second_id, Commit::Tracked),
    );
    let (held, held_probe, taken) = (Script::default(), Probe::new(), Script::default());
    let (held_state, taken_state) = ((held.clone(), held_probe.clone()), taken.clone());
    let holder = RustStream::new(AppInfo::new("holder", "0.0.0"))
        .on_startup(async move |()| Ok::<_, Infallible>(held_state))
        .with_broker(KafkaBroker::new([url.clone()]), |b| {
            b.include(retry_on_partition_one.map_source(|_| holding))
        });
    let second = RustStream::new(AppInfo::new("second", "0.0.0"))
        .on_startup(async move |()| Ok::<_, Infallible>(taken_state))
        .with_broker(KafkaBroker::new([url.clone()]), |b| {
            b.include(log_calls.map_source(|_| joining))
        });
    let retried_record = Call {
        partition: 1,
        offset: 0,
    };
    let read_ahead = Call {
        partition: 0,
        offset: 0,
    };
    let watch = async {
        assert!(
            until(JOINS_WITHIN, || seen(&held, retried_record) > 0).await,
            "the holder never got the record"
        );
        produce(&url, &topic, 0, 1).await;
        // Until the fetch has brought it in behind the retried one.
        sleep(Duration::from_secs(2)).await;
        assert_eq!(
            seen(&held, read_ahead),
            0,
            "it waits behind the retried one"
        );
        let stopped = Probe::new();
        watched(second, &stopped, async {
            assert!(
                until(JOINS_WITHIN, || !taken.runs().is_empty()).await,
                "the second member got nothing"
            );
            sleep(Duration::from_secs(1)).await;
            held_probe.stop();
            produce(&url, &topic, 0, 2).await;
            produce(&url, &topic, 1, 3).await;
            let next = |partition| Call {
                partition,
                offset: 1,
            };
            let both = until(JOINS_WITHIN, || {
                (0..2).all(|p| seen(&held, next(p)) + seen(&taken, next(p)) > 0)
            })
            .await;
            assert!(
                both,
                "a partition is no longer read: {:?} {:?}",
                held.runs(),
                taken.runs()
            );
            sleep(Duration::from_secs(1)).await;
        })
        .await;
    };
    Box::pin(watched(holder, &held_probe, watch)).await;
    assert_eq!(
        seen(&held, read_ahead) + seen(&taken, read_ahead),
        1,
        "handled once: {:?} {:?}",
        held.runs(),
        taken.runs()
    );
}

/// Partition 0, whose record is read ahead, moves to the second member.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_record_read_ahead_of_a_revoked_partition_goes_to_its_new_owner_alone() {
    Box::pin(a_record_read_ahead_across_a_rebalance("a-second")).await;
}

/// Partition 0 stays with the holder through the rebalance, which revokes and reassigns it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_record_read_ahead_of_a_reassigned_partition_arrives_once() {
    Box::pin(a_record_read_ahead_across_a_rebalance("z-second")).await;
}

/// Retries offset 0 once, then holds it until the test has asked the service to stop, and takes
/// it.
#[subscriber(KafkaTopic)]
async fn settle_as_the_service_stops(
    _order: &Order,
    ctx: &mut Context<'_, KafkaContext, (Script, Arc<Notify>)>,
    Ctx(position): Ctx<Position>,
) -> HandlerOutcome {
    let (script, release) = ctx.state().clone();
    let call = Call {
        partition: 0,
        offset: position.offset(),
    };
    script.hit(call);
    if position.offset() != 0 {
        return HandlerOutcome::ack();
    }
    if seen(&script, call) == 1 {
        return HandlerOutcome::retry();
    }
    release.notified().await;
    HandlerOutcome::ack()
}

/// A record read ahead and never handed out is not committed: the next member gets it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_record_read_ahead_as_the_service_stops_is_left_to_the_next_member() {
    let Some(url) = live::url("KAFKA_TEST_URL") else {
        return;
    };
    let topic = seeded(&url, "stop", 2).await;
    let group = unique("stop-group");
    let (holding, next) = (
        source(&topic, &group, "holder", Commit::Tracked),
        source(&topic, &group, "next", Commit::Tracked),
    );
    let (held, release, taken) = (
        Script::default(),
        Arc::new(Notify::new()),
        Script::default(),
    );
    let (held_state, taken_state) = ((held.clone(), Arc::clone(&release)), taken.clone());
    let holder = RustStream::new(AppInfo::new("holder", "0.0.0"))
        .on_startup(async move |()| Ok::<_, Infallible>(held_state))
        .with_broker(KafkaBroker::new([url.clone()]), |b| {
            b.include(settle_as_the_service_stops.map_source(|_| holding))
        });
    let (done, stopped) = oneshot::channel::<()>();
    let service = App::run_until(holder, async move {
        let _ = stopped.await;
    });
    let first = Call {
        partition: 0,
        offset: 0,
    };
    let stopping = async {
        assert!(
            until(JOINS_WITHIN, || seen(&held, first) == 2).await,
            "the retried record never came back"
        );
        let _ = done.send(());
        // Long enough for the service to hear of the stop before the handler answers.
        sleep(Duration::from_millis(500)).await;
        release.notify_one();
    };
    let (ran, ()) = tokio::join!(service, stopping);
    ran.expect("the service runs");
    assert_eq!(
        held.runs(),
        [first],
        "the second record was never handed out"
    );

    let second = RustStream::new(AppInfo::new("next", "0.0.0"))
        .on_startup(async move |()| Ok::<_, Infallible>(taken_state))
        .with_broker(KafkaBroker::new([url.clone()]), |b| {
            b.include(log_calls.map_source(|_| next))
        });
    let probe = Probe::new();
    watched(second, &probe, async {
        until(JOINS_WITHIN, || !taken.runs().is_empty()).await;
        sleep(Duration::from_secs(1)).await;
    })
    .await;
    assert_eq!(
        taken.runs(),
        [Call {
            partition: 0,
            offset: 1
        }]
    );
}

/// The record read ahead goes through the schema registry's middleware like any fetched one: its
/// handler decodes the JSON a framed payload is transcoded to.
#[cfg(feature = "schema-registry")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_framed_record_read_ahead_reaches_the_handler_transcoded() {
    let Some(registry) = live::url("SCHEMA_REGISTRY_TEST_URL") else {
        return;
    };
    let Some(url) = live::url("KAFKA_TEST_URL") else {
        return;
    };
    let topic = unique("framed");
    live::create_topic(&url, &topic, 1).await;
    let id = SchemaRegistry::new(&registry)
        .register(
            &format!("{topic}-value"),
            SchemaType::Json,
            r#"{"type":"object","properties":{"id":{"type":"integer"}}}"#,
        )
        .await
        .expect("register");
    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", &url)
        .create()
        .expect("producer");
    for order in 0..2 {
        let mut framed = vec![0];
        framed.extend_from_slice(&id.to_be_bytes());
        framed.extend(serde_json::to_vec(&Order { id: order }).expect("encode"));
        producer
            .send(
                FutureRecord::<(), [u8]>::to(&topic).payload(&framed),
                Timeout::After(JOINS_WITHIN),
            )
            .await
            .expect("the cluster accepts the record");
    }
    let source = source(&topic, &unique("framed-group"), "holder", Commit::Tracked);
    let script = Script::default();
    let state = script.clone();
    let app = RustStream::new(AppInfo::new("holder", "0.0.0"))
        .on_startup(async move |()| Ok::<_, Infallible>(state))
        .with_broker(
            KafkaBroker::new([url.clone()]).schema_registry(SchemaRegistry::new(&registry)),
            |b| b.include(retry_first_order.map_source(|_| source)),
        );
    let probe = Probe::new();
    let got = watched(app, &probe, async {
        until(JOINS_WITHIN, || script.runs().len() == 2).await
    })
    .await;
    assert!(got, "the second order never decoded: {:?}", script.runs());
}

/// Retries the first order a few times, then takes everything.
#[cfg(feature = "schema-registry")]
#[subscriber(KafkaTopic)]
async fn retry_first_order(
    order: &Order,
    ctx: &mut Context<'_, KafkaContext, Script>,
    Ctx(position): Ctx<Position>,
) -> HandlerOutcome {
    let call = Call {
        partition: 0,
        offset: position.offset(),
    };
    let script = ctx.state();
    script.hit(call);
    if order.id == 0 && seen(script, call) < 3 {
        return HandlerOutcome::retry();
    }
    HandlerOutcome::ack()
}
