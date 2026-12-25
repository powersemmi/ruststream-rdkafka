//! The export through the derive's own hidden test, end to end.

use crate::support::Crate;

/// Runs `migrate add` and `check` on a crate whose type derives `Schema` with the real derive.
///
/// It builds `ruststream-rdkafka` into the fixture crate, which takes a few minutes the first
/// time.
#[test]
fn the_derive_exports_the_runtime_schema() {
    let rdkafka = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../ruststream-rdkafka")
        .canonicalize()
        .expect("the crate beside this one");
    let krate = Crate::new();
    krate.write(
        "Cargo.toml",
        &format!(
            "[package]\nname = \"fixture\"\nversion = \"0.1.0\"\nedition = \"2024\"\n\n\
             [workspace]\n\n[dependencies]\n\
             ruststream-rdkafka = {{ path = {rdkafka:?}, features = [\"avro\", \"schema-check\"] }}\n\
             apache-avro = {{ version = \"0.23\", features = [\"derive\"] }}\n\
             serde = {{ version = \"1\", features = [\"derive\"] }}\n\
             serde_json = \"1\"\n"
        ),
    );
    krate.write(
        "src/lib.rs",
        "//! A service.\n\nuse apache_avro::AvroSchema;\nuse ruststream_rdkafka::schema::Schema;\n\
         use serde::{Deserialize, Serialize};\n\n/// An order.\n\
         #[derive(Serialize, Deserialize, AvroSchema, Schema)]\n\
         #[avro(namespace = \"com.acme.orders\")]\npub struct Order {\n    /// Its id.\n    pub id: i64,\n}\n",
    );
    // The tool builds the fixture unlocked. The workspace's lock file keeps it on the versions
    // this repository is tested with, not on whatever was released since.
    let lock = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../Cargo.lock");
    krate.write(
        "Cargo.lock",
        &std::fs::read_to_string(lock).expect("the workspace lock file"),
    );
    krate
        .tool(&[
            "migrate",
            "add",
            "orders-value",
            "create_order",
            "--record",
            "com.acme.orders.Order",
        ])
        .ok();
    let migration = krate.read("schemas/orders-value/0001_create_order.avsc");
    assert!(migration.contains("\"com.acme.orders\""), "{migration}");
    krate.tool(&["check"]).ok();
}
