//! A batch's replies into an exactly-once pipeline under `TestApp`: they join the window by the
//! batch's position.

#![cfg(feature = "testing")]

use std::convert::Infallible;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use ruststream::Outgoing;
use ruststream::nonzero;
use ruststream::runtime::{AppInfo, RustStream, SubscriberSettings as _};
use ruststream::subscriber;
use ruststream::testing::TestApp;
use ruststream_rdkafka::context::KafkaBatchContext;
use ruststream_rdkafka::{
    Commit, EosReplies, KafkaBroker, KafkaEosPublish, KafkaPublish, KafkaTopics,
};
use serde::{Deserialize, Serialize};

fn broker() -> KafkaBroker {
    KafkaBroker::new(["kafka:9092"]).default_group("svc")
}

#[derive(Debug, Serialize, Deserialize, Outgoing)]
struct Order {
    id: u64,
}

#[derive(Debug, Serialize, Deserialize, Outgoing)]
#[outgoing(name = "billed")]
struct Billed {
    id: u64,
    pad: String,
}

/// How often the batch handler was called.
type Tries = Arc<AtomicUsize>;

#[subscriber(
    KafkaTopics::new(["batch-left", "batch-right"])
        .commit(Commit::Transactional("billing-1".to_owned())),
    reply
)]
async fn bill_batch(
    orders: &[Order],
    ctx: &mut Context<'_, KafkaBatchContext, Tries>,
) -> Vec<Billed> {
    let first_try = ctx.state().fetch_add(1, Ordering::SeqCst) == 0;
    let mut replies: Vec<Billed> = orders
        .iter()
        .map(|order| Billed {
            id: order.id,
            pad: String::new(),
        })
        .collect();
    // Larger than the producer accepts, so the publish fails and the window aborts.
    if first_try && let Some(last) = replies.last_mut() {
        last.pad = "x".repeat(2_000_000);
    }
    replies
}

#[tokio::test(start_paused = true)]
async fn a_batch_reply_commits_with_its_batch_and_comes_back_after_an_abort() {
    let tries = Tries::default();
    let state = tries.clone();
    let app = RustStream::new(AppInfo::new("svc", "0.1.0"))
        .on_startup(move |()| async move { Ok::<_, Infallible>(state) })
        .with_broker(broker(), |b| {
            b.include(bill_batch.batch(nonzero!(16)))
                .out_reply(KafkaEosPublish::new("billing-1"))
                .batch_transform(EosReplies)
                .out_retry(KafkaPublish::default())
                .to("billing.deferred")
                .build()
        });
    let tb = TestApp::start(app).await.expect("start");
    let kafka = tb.broker::<KafkaBroker>();

    let (left, right) = tokio::join!(
        kafka.message(&Order { id: 1 }).to("batch-left").publish(),
        kafka.message(&Order { id: 2 }).to("batch-right").publish(),
    );
    left.expect("publish");
    right.expect("publish");

    let mut billed: Vec<u64> = kafka
        .published::<Billed>("billed")
        .decoded()
        .into_iter()
        .map(|billed| billed.id)
        .collect();
    billed.sort_unstable();
    assert_eq!(billed, [1, 2], "every input has its result once");
    assert_eq!(tries.load(Ordering::SeqCst), 2, "the batch came back");
    tb.shutdown().await.expect("shutdown");
}
