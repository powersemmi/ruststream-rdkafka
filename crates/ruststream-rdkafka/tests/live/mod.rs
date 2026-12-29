//! The gate the live suites share: when a run is supposed to reach a cluster, a skip is a defect.
//!
//! A live test skips when `KAFKA_TEST_URL` is unset, which is what keeps the suites usable during
//! development: `cargo test` on a laptop with no cluster passes. The same skip in CI is a lie,
//! because the job stood a cluster up first, and a suite that returns before its first assertion
//! reports `ok` exactly like one that ran. The live job therefore sets `RUSTSTREAM_REQUIRE_LIVE`,
//! and under that flag every skip becomes a failure naming what it wanted.
//!
//! What the suites and the examples share around a topic is here too: creating it, recreating
//! it, and holding it for one test at a time.

// The suites and the examples include this module by path, and each takes what it needs.
#![allow(dead_code)]

use std::fs::File;
use std::time::{Duration, Instant};

use rdkafka::ClientConfig;
use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::client::DefaultClientContext;
use rdkafka::error::RDKafkaErrorCode;

/// The variable a job sets to say it stood a cluster up, so skipping past it is a defect.
pub(crate) const REQUIRE_LIVE: &str = "RUSTSTREAM_REQUIRE_LIVE";

/// Whether this run is required to reach a live cluster.
fn required() -> bool {
    std::env::var(REQUIRE_LIVE).is_ok_and(|value| !value.is_empty())
}

/// The address from `name`, or `None` to skip the test.
///
/// # Panics
///
/// Panics when [`REQUIRE_LIVE`] is set and `name` is not: a job that stood a cluster up and then
/// lost its address is a broken job, and the tests behind it would have passed without running.
pub(crate) fn url(name: &str) -> Option<String> {
    match std::env::var(name) {
        Ok(value) if !value.is_empty() => Some(value),
        _ => {
            assert!(
                !required(),
                "{REQUIRE_LIVE} is set, so this suite must run, but {name} is unset or empty",
            );
            None
        }
    }
}

/// How long the cluster gets to show what an admin call asked of it.
const TOPIC_DEADLINE: Duration = Duration::from_secs(30);

/// Creates `topic` with `partitions` partitions on the cluster, accepting a topic that is
/// already there, and returns once the cluster's metadata lists it with a leader for each.
///
/// # Panics
///
/// Panics when the cluster refuses the admin call, or does not show the topic in time.
pub(crate) async fn create_topic(url: &str, topic: &str, partitions: i32) {
    create_topic_with(url, topic, partitions, &[]).await;
}

/// [`create_topic`] with topic settings, by name and value.
pub(crate) async fn create_topic_with(
    url: &str,
    topic: &str,
    partitions: i32,
    settings: &[(&str, &str)],
) {
    let admin: AdminClient<DefaultClientContext> = ClientConfig::new()
        .set("bootstrap.servers", url)
        .create()
        .expect("admin client");
    let mut new_topic = NewTopic::new(topic, partitions, TopicReplication::Fixed(1));
    for (name, value) in settings {
        new_topic = new_topic.set(name, value);
    }
    let results = admin
        .create_topics([&new_topic], &AdminOptions::new())
        .await
        .expect("create_topics call");
    for result in results {
        match result {
            Ok(_) | Err((_, RDKafkaErrorCode::TopicAlreadyExists)) => {}
            Err((name, code)) => panic!("creating topic {name} failed: {code}"),
        }
    }
    await_topic(&admin, topic, partitions, Instant::now() + TOPIC_DEADLINE);
}

/// Waits until the cluster's metadata lists `topic` with `partitions` partitions, each with a
/// leader. An accepted create does not mean that: the metadata follows it.
///
/// The whole cluster is asked about, since with auto-creation on a request naming the topic would
/// create it. Each call waits for the cluster's answer, so the loop is paced by it.
///
/// # Panics
///
/// Panics when the metadata does not get there by `deadline`.
fn await_topic(
    admin: &AdminClient<DefaultClientContext>,
    topic: &str,
    partitions: i32,
    deadline: Instant,
) {
    let wanted = usize::try_from(partitions).expect("a partition count");
    loop {
        let metadata = admin
            .inner()
            .fetch_metadata(None, Duration::from_secs(10))
            .expect("fetch_metadata call");
        let missing = match metadata.topics().iter().find(|known| known.name() == topic) {
            None => "the metadata does not list it".to_owned(),
            Some(found) => {
                let listed = found.partitions().len();
                let led = found
                    .partitions()
                    .iter()
                    .filter(|partition| partition.leader() >= 0 && partition.error().is_none())
                    .count();
                if found.error().is_none() && listed == wanted && led == wanted {
                    return;
                }
                format!(
                    "{wanted} partitions asked, {listed} listed, {led} with a leader, \
                     topic error {:?}",
                    found.error(),
                )
            }
        };
        assert!(Instant::now() < deadline, "{topic} is not ready: {missing}");
    }
}

/// Deletes `topic` and creates it again with `partitions` partitions, so the run reads only what
/// it publishes: the earlier runs' records and transaction markers go with the old topic. Returns
/// once the cluster's metadata lists the new topic with a leader for each partition.
///
/// # Panics
///
/// Panics when the cluster refuses the admin calls, or does not create the topic in time.
pub(crate) async fn recreate_topic(url: &str, topic: &str, partitions: i32) {
    let admin: AdminClient<DefaultClientContext> = ClientConfig::new()
        .set("bootstrap.servers", url)
        .create()
        .expect("admin client");
    let options = AdminOptions::new().operation_timeout(Some(Duration::from_secs(10)));
    // A topic that is not there yet is refused, and that is fine.
    let _ = admin.delete_topics(&[topic], &options).await;
    // Deletion completes asynchronously. The create waits until the cluster's metadata no longer
    // lists the old topic, so a client starting next does not find what is being removed. The whole
    // cluster is asked about: with auto-creation on, a request naming the topic would create it.
    // Each call waits for the cluster's answer, so both loops are paced by it.
    let deadline = Instant::now() + TOPIC_DEADLINE;
    while admin
        .inner()
        .fetch_metadata(None, Duration::from_secs(10))
        .expect("fetch_metadata call")
        .topics()
        .iter()
        .any(|known| known.name() == topic && known.error().is_none())
    {
        assert!(
            Instant::now() < deadline,
            "{topic} outlived its delete request"
        );
    }
    // A create can still be refused as "already exists" for a while.
    loop {
        let created = admin
            .create_topics(
                &[NewTopic::new(topic, partitions, TopicReplication::Fixed(1))],
                &options,
            )
            .await
            .expect("create_topics call");
        if created.iter().all(Result::is_ok) {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "{topic} was not recreated: {created:?}"
        );
    }
    await_topic(&admin, topic, partitions, deadline);
}

/// Holds `name` for one test until the returned file is dropped.
///
/// An example and its manual twin run the same service, on the same topics and in the same
/// groups, from two modules of one test binary. A file lock is what both can see.
///
/// # Panics
///
/// Panics when the lock file cannot be created or locked.
pub(crate) fn exclusive(name: &str) -> File {
    let path = std::env::temp_dir().join(format!("ruststream-rdkafka-{name}.lock"));
    let file = File::create(path).expect("create the lock file");
    file.lock().expect("lock the file");
    file
}
