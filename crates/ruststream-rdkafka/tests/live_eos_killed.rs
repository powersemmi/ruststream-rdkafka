//! An exactly-once service killed while its commit is unanswered: the instance that replaces it
//! leaves every input's result exactly once, and the group's offset behind the last input.
//!
//! The service that is killed is this test binary run again, told by [`VICTIM`] to play it.
//!
//! ```text
//! just brokers-up
//! KAFKA_TEST_URL=127.0.0.1:9092 cargo test --test suite live_eos_killed:: -- --test-threads=1
//! ```

use std::convert::Infallible;
use std::env;
use std::num::NonZeroUsize;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use rdkafka::consumer::BaseConsumer;
use rdkafka::{Message as _, Offset};
use ruststream::runtime::{App, AppInfo, RustStream, SubscriberSettings as _};
use ruststream_rdkafka::{Commit, KafkaBroker, KafkaEosPublish, KafkaTopic, StartOffset};
use tokio::task;
use tokio::time::timeout;

use crate::live;
use crate::live_eos_commit::{
    Chunk, Fault, Forwarded, Forwarding, LIMIT, Proxy, RECORDS, Script, committed_input,
    create_topic, forward, output_reader, seed, unique,
};

/// Set in the run that plays the killed service: its names, separated by spaces.
const VICTIM: &str = "RUSTSTREAM_KILLED_SERVICE";
/// How long the output is watched after the last input's result came.
const SETTLED: Duration = Duration::from_secs(3);
/// The transactions' own time, `transaction.timeout.ms`.
const TRANSACTION_TIME: &str = "10000";
/// How long a successor may take to start. Its subscription is assigned once the offsets the
/// killed service sent into its transaction are settled, and it opens ahead of the pipeline that
/// would fence that transaction, so the coordinator aborts it: after its time, at the next pass of
/// the cluster's cleanup, which the stand runs once a minute.
const TAKEOVER: Duration = Duration::from_secs(100);

/// What one instance of the service is told.
struct Names {
    address: String,
    input: String,
    output: String,
    group: String,
    pipeline: String,
}

/// The exactly-once service, as both instances run it.
fn service(names: Names) -> impl App {
    let source = KafkaTopic::new(names.input)
        .group(names.group)
        .start(StartOffset::Earliest)
        // The broker's shortest: its successor waits this long for the partitions.
        .config("session.timeout.ms", "6000")
        .commit(Commit::Transactional(names.pipeline.clone()));
    let state = Forwarding {
        output: names.output,
        script: Script::Forward,
        delivered: Arc::default(),
        seeker: Arc::default(),
        refusals: Arc::default(),
    };
    let broker = KafkaBroker::new([names.address])
        .assignment_timeout(TAKEOVER)
        .producer_config("transaction.timeout.ms", TRANSACTION_TIME);
    RustStream::new(AppInfo::new("forwarder", "0.0.0"))
        .on_startup(async move |()| Ok::<_, Infallible>(state))
        .with_broker(broker, |b| {
            b.include(
                forward
                    .map_source(|_| source)
                    .workers_by_key(NonZeroUsize::MIN),
            )
            .out(Forwarded, KafkaEosPublish::new(names.pipeline))
            .build()
        })
}

/// The process of the service to be killed, killed with the test whatever becomes of it.
struct Victim(Child);

impl Victim {
    /// Runs `test` of this binary again, to play the service `names` describes.
    fn start(test: &str, names: &Names) -> Self {
        let module = module_path!().split_once("::").expect("in a module").1;
        let child = Command::new(env::current_exe().expect("the test binary has a path"))
            .args([&format!("{module}::{test}"), "--exact", "--nocapture"])
            .env(
                VICTIM,
                [
                    &*names.address,
                    &names.input,
                    &names.output,
                    &names.group,
                    &names.pipeline,
                ]
                .join(" "),
            )
            .stdout(Stdio::null())
            .spawn()
            .expect("the test binary runs again");
        Self(child)
    }

    /// Kills the process with `SIGKILL`, which it must still be there for.
    fn kill(&mut self) {
        let gone = self.0.try_wait().expect("the service's state");
        assert!(gone.is_none(), "the service stopped by itself: {gone:?}");
        self.0.kill().expect("kill the service");
        self.0.wait().expect("the service is gone");
    }
}

impl Drop for Victim {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// Plays the service to be killed, if this run was started to.
// A test drives the app on its own task; the app's cold path carries no Send.
#[allow(clippy::future_not_send)]
async fn played_the_victim() -> bool {
    let Ok(told) = env::var(VICTIM) else {
        return false;
    };
    let mut told = told.split(' ').map(str::to_owned);
    let mut next = || told.next().expect("a name");
    let app = service(Names {
        address: next(),
        input: next(),
        output: next(),
        group: next(),
        pipeline: next(),
    });
    // The parent kills this process; the limit ends one it lost track of.
    let _ = timeout(LIMIT, App::run(app)).await;
    true
}

/// Reads the output into `ids` until `done` says so, with [`TAKEOVER`] as the deadline.
fn read_until(reader: &BaseConsumer, ids: &mut Vec<u64>, mut done: impl FnMut(&[u64]) -> bool) {
    let start = Instant::now();
    while !done(ids) {
        assert!(start.elapsed() < TAKEOVER, "the output stands at {ids:?}");
        if let Some(record) = reader.poll(Duration::from_millis(100)) {
            let record = record.expect("the output is readable");
            let chunk: Chunk = serde_json::from_slice(record.payload().expect("payload"))
                .expect("an output decodes");
            ids.push(chunk.id);
        }
    }
}

/// Kills the service while its commit is unanswered, then runs its successor over one input
/// more, and answers what the output holds and where the group stands.
// A test drives the app on its own task; the app's cold path carries no Send.
#[allow(clippy::future_not_send)]
async fn kill_and_replace(url: &str, test: &str, applied: bool) -> (Vec<u64>, Offset) {
    let (input, output) = (unique("killed-in"), unique("killed-out"));
    let (group, pipeline) = (unique("killed-group"), unique("killed-pipeline"));
    create_topic(url, &input).await;
    create_topic(url, &output).await;
    seed(url, &input, 0..RECORDS);
    let (proxy, address) = Proxy::start(url, Fault::Abandon { applied }, &pipeline);
    let names = |address: &str| Names {
        address: address.to_owned(),
        input: input.clone(),
        output: output.clone(),
        group: group.clone(),
        pipeline: pipeline.clone(),
    };
    let reader = output_reader(url, &output);
    let mut victim = Victim::start(test, &names(&address));

    // The commit reached the proxy; an applied one has reached the readers too.
    let (reader, mut ids) = task::spawn_blocking(move || {
        let mut ids = Vec::new();
        read_until(&reader, &mut ids, |ids| {
            proxy.commits.load(Ordering::SeqCst) > 0 && (!applied || !ids.is_empty())
        });
        (reader, ids)
    })
    .await
    .expect("reader task");
    victim.kill();

    seed(url, &input, RECORDS..RECORDS + 1);
    let ids = Arc::new(Mutex::new(std::mem::take(&mut ids)));
    let read = Arc::clone(&ids);
    let watch = async {
        task::spawn_blocking(move || {
            let mut ids = read.lock().expect("ids");
            // The last input's result shows the successor at work, and whatever it delivers
            // again comes before that or right behind it.
            let mut last = (0, Instant::now());
            read_until(&reader, &mut ids, |ids| {
                if ids.len() != last.0 {
                    last = (ids.len(), Instant::now());
                }
                ids.contains(&RECORDS) && last.1.elapsed() > SETTLED
            });
        })
        .await
        .expect("reader task");
    };
    timeout(TAKEOVER + LIMIT, App::run_until(service(names(url)), watch))
        .await
        .expect("the successor stops within the limit")
        .expect("run");
    let mut ids = ids.lock().expect("ids").clone();
    ids.sort_unstable();
    (ids, committed_input(url, &group, &input))
}

/// The commit was applied and its answer lost with the process.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_kill_after_the_commit_was_applied_loses_and_doubles_nothing() {
    if played_the_victim().await {
        return;
    }
    let Some(url) = live::url("KAFKA_TEST_URL") else {
        return;
    };
    let test = "a_kill_after_the_commit_was_applied_loses_and_doubles_nothing";
    let (ids, committed) = kill_and_replace(&url, test, true).await;
    assert_eq!(ids, [0, 1, 2, 3]);
    assert_eq!(committed, Offset::Offset(4));
}

/// The commit never reached the broker before the process was gone.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_kill_before_the_commit_reached_the_broker_loses_and_doubles_nothing() {
    if played_the_victim().await {
        return;
    }
    let Some(url) = live::url("KAFKA_TEST_URL") else {
        return;
    };
    let test = "a_kill_before_the_commit_reached_the_broker_loses_and_doubles_nothing";
    let (ids, committed) = kill_and_replace(&url, test, false).await;
    assert_eq!(ids, [0, 1, 2, 3]);
    assert_eq!(committed, Offset::Offset(4));
}
