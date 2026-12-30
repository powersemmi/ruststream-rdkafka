//! The log lines of a test, each as its level and fields.

use std::fmt::{Debug, Write as _};
use std::sync::{Arc, Mutex};

use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::{Dispatch, Event, Metadata, Subscriber};

/// The warnings and errors of a test, one line each: level, message and fields.
#[derive(Clone, Default)]
pub(crate) struct Log(Arc<Mutex<Vec<String>>>);

impl Log {
    pub(crate) fn count(&self, level: &str) -> usize {
        let lines = self.0.lock().expect("log mutex poisoned");
        lines.iter().filter(|line| line.starts_with(level)).count()
    }

    pub(crate) fn of(&self, level: &str) -> Vec<String> {
        let lines = self.0.lock().expect("log mutex poisoned");
        lines
            .iter()
            .filter(|line| line.starts_with(level))
            .cloned()
            .collect()
    }

    pub(crate) fn has(&self, part: &str) -> bool {
        let lines = self.0.lock().expect("log mutex poisoned");
        lines.iter().any(|line| line.contains(part))
    }
}

impl Subscriber for Log {
    fn enabled(&self, _: &Metadata<'_>) -> bool {
        true
    }

    fn new_span(&self, _: &Attributes<'_>) -> Id {
        Id::from_u64(1)
    }

    fn record(&self, _: &Id, _: &Record<'_>) {}

    fn record_follows_from(&self, _: &Id, _: &Id) {}

    fn event(&self, event: &Event<'_>) {
        struct Line(String);
        impl Visit for Line {
            fn record_debug(&mut self, field: &Field, value: &dyn Debug) {
                write!(self.0, " {}={value:?}", field.name()).expect("write to a string");
            }
        }
        let mut line = Line(event.metadata().level().to_string());
        event.record(&mut line);
        self.0.lock().expect("log mutex poisoned").push(line.0);
    }

    fn enter(&self, _: &Id) {}

    fn exit(&self, _: &Id) {}
}

pub(crate) fn capture() -> (Log, tracing::subscriber::DefaultGuard) {
    let log = Log::default();
    // A second dispatcher keeps the interest of the callsites from being cached per thread.
    let _second = Dispatch::new(log.clone());
    let guard = tracing::subscriber::set_default(log.clone());
    (log, guard)
}
