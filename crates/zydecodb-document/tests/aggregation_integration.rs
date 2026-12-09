use serde_json::{json, Value};
use tempfile::TempDir;
use zydecodb_document::aggregation::{execute_aggregation, AggregationLimits, AggregationPipeline};
use zydecodb_document::binary::ZDocBuilder;
use zydecodb_document::catalog::Catalog;
use zydecodb_document::store;
use zydecodb_engine::engine::{Engine, EngineConfig};

const PREFIX: &[u8] = b"\x01";

fn open(dir: &TempDir) -> Engine {
    Engine::open(EngineConfig {
        data_dir: dir.path().join("data"),
        wal_dir: dir.path().join("data/wal"),
        ..Default::default()
    })
    .unwrap()
}

fn pipeline(value: Value) -> AggregationPipeline {
    AggregationPipeline::parse(&serde_json::to_vec(&value).unwrap()).unwrap()
}

fn seed() -> (TempDir, Engine, Catalog) {
    let dir = TempDir::new().unwrap();
    let mut engine = open(&dir);
    let mut catalog = Catalog::default();
    catalog.ensure_collection(PREFIX, "sales");
    catalog
        .add_index(
            PREFIX,
            "sales",
            "by_active",
            vec!["active".into()],
            false,
            None,
        )
        .unwrap();
    catalog.persist(&mut engine).unwrap();

    let documents = [
        json!({"active": true, "include": true, "team": "b", "amount": 2}),
        json!({"active": true, "include": true, "team": "a", "amount": 3}),
        json!({"active": true, "include": true, "team": "b", "amount": 1.5}),
        json!({"active": true, "include": true, "amount": "not numeric"}),
        json!({"active": true, "include": false, "team": "a", "amount": 100}),
    ];
    for (index, document) in documents.into_iter().enumerate() {
        if index % 2 == 0 {
            let zdoc = ZDocBuilder::from_value(&document);
            store::upsert(
                &mut engine,
                &mut catalog,
                PREFIX,
                "sales",
                index.to_string().as_bytes(),
                &zdoc,
                true,
            )
            .unwrap();
        } else {
            let json = serde_json::to_vec(&document).unwrap();
            store::upsert(
                &mut engine,
                &mut catalog,
                PREFIX,
                "sales",
                index.to_string().as_bytes(),
                &json,
                false,
            )
            .unwrap();
        }
    }
    (dir, engine, catalog)
}

#[test]
fn streams_grouped_sum_and_count_in_scalar_order() {
    let (_dir, engine, catalog) = seed();
    let pipeline = pipeline(json!([
        {"$match": {"active": true, "include": true}},
        {"$group": {
            "_id": "$team",
            "total": {"$sum": "$amount"},
            "count": {"$count": {}}
        }}
    ]));
    let result = execute_aggregation(
        &engine.snapshot_owned(),
        &catalog,
        PREFIX,
        "sales",
        &pipeline,
        AggregationLimits::default(),
    )
    .unwrap();

    assert_eq!(
        result.rows,
        vec![
            json!({"_id": null, "count": 1, "total": 0}),
            json!({"_id": "a", "count": 1, "total": 3}),
            json!({"_id": "b", "count": 2, "total": 3.5}),
        ]
    );
    assert_eq!(result.scanned_docs, 5);
    assert_eq!(result.matched_docs, 4);
    assert_eq!(
        result.result_bytes,
        serde_json::to_vec(&result.rows).unwrap().len()
    );
}

#[test]
fn scan_limit_counts_index_candidates_before_residual_filtering() {
    let (_dir, engine, catalog) = seed();
    let pipeline = pipeline(json!([
        {"$match": {"active": true, "include": false}},
        {"$group": {"_id": null, "count": {"$count": {}}}}
    ]));
    let limits = AggregationLimits {
        max_scan_docs: 4,
        ..Default::default()
    };
    let error = execute_aggregation(
        &engine.snapshot_owned(),
        &catalog,
        PREFIX,
        "sales",
        &pipeline,
        limits,
    )
    .unwrap_err();
    assert!(error.to_string().contains("exceeds 4 candidate"));
}

#[test]
fn rejects_non_scalar_group_keys_and_numeric_overflow() {
    let dir = TempDir::new().unwrap();
    let mut engine = open(&dir);
    let mut catalog = Catalog::default();
    catalog.ensure_collection(PREFIX, "values");

    for (id, document) in [
        ("object", json!({"key": {"nested": true}, "amount": 0})),
        ("max", json!({"key": "number", "amount": i64::MAX})),
        ("one", json!({"key": "number", "amount": 1})),
    ] {
        let zdoc = ZDocBuilder::from_value(&document);
        store::upsert(
            &mut engine,
            &mut catalog,
            PREFIX,
            "values",
            id.as_bytes(),
            &zdoc,
            true,
        )
        .unwrap();
    }

    let object_key = pipeline(json!([
        {"$match": {"_id": "object"}},
        {"$group": {"_id": "$key", "count": {"$count": {}}}}
    ]));
    assert!(execute_aggregation(
        &engine.snapshot_owned(),
        &catalog,
        PREFIX,
        "values",
        &object_key,
        AggregationLimits::default(),
    )
    .unwrap_err()
    .to_string()
    .contains("scalar or null"));

    let overflow = pipeline(json!([
        {"$match": {"key": "number"}},
        {"$group": {"_id": null, "total": {"$sum": "$amount"}}}
    ]));
    assert!(execute_aggregation(
        &engine.snapshot_owned(),
        &catalog,
        PREFIX,
        "values",
        &overflow,
        AggregationLimits::default(),
    )
    .unwrap_err()
    .to_string()
    .contains("integer overflow"));
}

#[test]
fn enforces_group_and_memory_limits() {
    let (_dir, engine, catalog) = seed();
    let pipeline = pipeline(json!([
        {"$group": {"_id": "$team", "count": {"$count": {}}}}
    ]));

    let group_error = execute_aggregation(
        &engine.snapshot_owned(),
        &catalog,
        PREFIX,
        "sales",
        &pipeline,
        AggregationLimits {
            max_groups: 1,
            ..Default::default()
        },
    )
    .unwrap_err();
    assert!(group_error.to_string().contains("group count exceeds 1"));

    let memory_error = execute_aggregation(
        &engine.snapshot_owned(),
        &catalog,
        PREFIX,
        "sales",
        &pipeline,
        AggregationLimits {
            max_memory_bytes: 1,
            ..Default::default()
        },
    )
    .unwrap_err();
    assert!(memory_error
        .to_string()
        .contains("group state exceeds 1 bytes"));
}

#[test]
fn enforces_result_byte_limit_on_encode_path() {
    let (_dir, engine, catalog) = seed();
    let pipeline = pipeline(json!([
        {"$group": {"_id": "$team", "count": {"$count": {}}}}
    ]));
    let result = execute_aggregation(
        &engine.snapshot_owned(),
        &catalog,
        PREFIX,
        "sales",
        &pipeline,
        AggregationLimits::default(),
    )
    .unwrap();
    assert!(result.result_bytes > 1);
    let err = zydecodb_document::wire::encode_aggregate_response(&result.rows, 1).unwrap_err();
    assert!(err.to_string().contains("result") || err.to_string().contains("byte"));
}

#[test]
fn group_sum_and_size_walk_arrays() {
    let dir = TempDir::new().unwrap();
    let mut engine = open(&dir);
    let mut catalog = Catalog::default();
    catalog.ensure_collection(PREFIX, "docs");

    let documents = [
        json!({"items": [{"price": 1}, {"price": 2}], "amounts": [1, 2, 3], "matrix": [[1, 2], [3]]}),
        json!({"items": [{"price": 4.5}], "amounts": [], "matrix": []}),
        json!({"amounts": [10], "other": true}),
        json!({"items": "not-an-array", "amounts": "not-an-array"}),
    ];
    for (index, document) in documents.into_iter().enumerate() {
        let zdoc = ZDocBuilder::from_value(&document);
        store::upsert(
            &mut engine,
            &mut catalog,
            PREFIX,
            "docs",
            index.to_string().as_bytes(),
            &zdoc,
            true,
        )
        .unwrap();
    }

    let pipeline = pipeline(json!([
        {"$group": {
            "_id": null,
            "prices": {"$sum": "$items.price"},
            "flat": {"$sum": "$amounts"},
            "deep": {"$sum": "$matrix"},
            "n_items": {"$size": "$items"},
            "n_amounts": {"$size": "$amounts"}
        }}
    ]));
    let result = execute_aggregation(
        &engine.snapshot_owned(),
        &catalog,
        PREFIX,
        "docs",
        &pipeline,
        AggregationLimits::default(),
    )
    .unwrap();

    // Intermediate arrays fan out (prices), terminal arrays sum their
    // elements (flat), nested terminal arrays reach every numeric leaf
    // (deep), and mixed int/float promotes to float. Non-array and missing
    // paths contribute 0 to both accumulators.
    assert_eq!(
        result.rows,
        vec![json!({
            "_id": null,
            "prices": 7.5,
            "flat": 16,
            "deep": 6,
            "n_items": 3,
            "n_amounts": 4
        })]
    );
}

#[test]
fn sum_beyond_depth_cap_over_stored_doc_is_corrupt_not_a_crash() {
    let dir = TempDir::new().unwrap();
    let mut engine = open(&dir);
    let mut catalog = Catalog::default();
    catalog.ensure_collection(PREFIX, "deep");

    // 306 levels of nesting: past the accumulator fan-out cap, built
    // programmatically because serde_json's own parse cap is lower.
    let mut doc = Value::from(1);
    for _ in 0..(zydecodb_document::binary::MAX_ZDOC_DEPTH + 50) {
        let mut m = serde_json::Map::new();
        m.insert("d".to_string(), doc);
        doc = Value::Object(m);
    }
    let zdoc = ZDocBuilder::from_value(&doc);
    store::upsert(
        &mut engine,
        &mut catalog,
        PREFIX,
        "deep",
        b"d1",
        &zdoc,
        true,
    )
    .unwrap();

    let long_path = (0..300).map(|_| "d").collect::<Vec<_>>().join(".");
    let pipeline = pipeline(json!([
        {"$group": {"_id": null, "t": {"$sum": format!("${long_path}")}}}
    ]));
    let err = execute_aggregation(
        &engine.snapshot_owned(),
        &catalog,
        PREFIX,
        "deep",
        &pipeline,
        AggregationLimits::default(),
    )
    .unwrap_err();
    assert!(
        matches!(err, zydecodb_document::error::DocError::Corrupt(_)),
        "got {err:?}"
    );
}

#[test]
fn sum_overflow_across_array_elements_is_a_named_error() {
    let dir = TempDir::new().unwrap();
    let mut engine = open(&dir);
    let mut catalog = Catalog::default();
    catalog.ensure_collection(PREFIX, "big");

    let zdoc = ZDocBuilder::from_value(&json!({"amounts": [i64::MAX, 1]}));
    store::upsert(&mut engine, &mut catalog, PREFIX, "big", b"b1", &zdoc, true).unwrap();

    let pipeline = pipeline(json!([
        {"$group": {"_id": null, "t": {"$sum": "$amounts"}}}
    ]));
    let err = execute_aggregation(
        &engine.snapshot_owned(),
        &catalog,
        PREFIX,
        "big",
        &pipeline,
        AggregationLimits::default(),
    )
    .unwrap_err();
    assert!(err.to_string().contains("integer overflow"), "got: {err}");
}

#[test]
fn large_terminal_array_sums_correctly() {
    let dir = TempDir::new().unwrap();
    let mut engine = open(&dir);
    let mut catalog = Catalog::default();
    catalog.ensure_collection(PREFIX, "wide");

    let amounts: Vec<i64> = (1..=50_000).collect();
    let expected: i64 = amounts.iter().sum();
    let zdoc = ZDocBuilder::from_value(&json!({"amounts": amounts}));
    store::upsert(
        &mut engine,
        &mut catalog,
        PREFIX,
        "wide",
        b"w1",
        &zdoc,
        true,
    )
    .unwrap();

    let pipeline = pipeline(json!([
        {"$group": {"_id": null, "t": {"$sum": "$amounts"}, "n": {"$size": "$amounts"}}}
    ]));
    let result = execute_aggregation(
        &engine.snapshot_owned(),
        &catalog,
        PREFIX,
        "wide",
        &pipeline,
        AggregationLimits::default(),
    )
    .unwrap();
    assert_eq!(
        result.rows,
        vec![json!({"_id": null, "t": expected, "n": 50_000})]
    );
}

#[test]
fn group_min_max_avg_numbers_strings_nulls_and_missing() {
    let dir = TempDir::new().unwrap();
    let mut engine = open(&dir);
    let mut catalog = Catalog::default();
    catalog.ensure_collection(PREFIX, "metrics");

    let docs = [
        json!({"team": "a", "score": 10, "ts": "2026-12-01T00:00:00Z"}),
        json!({"team": "a", "score": 20.5, "ts": "2026-12-03T00:00:00Z"}),
        json!({"team": "a", "score": null, "ts": "2026-12-02T00:00:00Z"}),
        json!({"team": "a", "ts": null}),
        // Team "b" has only null/non-numeric scores and missing ts -> all return null.
        json!({"team": "b", "score": null}),
        json!({"team": "b", "score": "bad"}),
        // Team "c" tests array fan-out on score.
        json!({"team": "c", "score": [2, 4, 6], "ts": "2026-12-08T00:00:00Z"}),
    ];
    for (i, d) in docs.into_iter().enumerate() {
        let zdoc = ZDocBuilder::from_value(&d);
        store::upsert(
            &mut engine,
            &mut catalog,
            PREFIX,
            "metrics",
            format!("m{i}").as_bytes(),
            &zdoc,
            true,
        )
        .unwrap();
    }

    let p = pipeline(json!([
        {"$group": {
            "_id": "$team",
            "min_score": {"$min": "$score"},
            "max_score": {"$max": "$score"},
            "avg_score": {"$avg": "$score"},
            "min_ts": {"$min": "$ts"},
            "max_ts": {"$max": "$ts"}
        }}
    ]));
    let res = execute_aggregation(
        &engine.snapshot_owned(),
        &catalog,
        PREFIX,
        "metrics",
        &p,
        AggregationLimits::default(),
    )
    .unwrap();

    assert_eq!(
        res.rows,
        vec![
            json!({
                "_id": "a",
                "min_score": 10,
                "max_score": 20.5,
                "avg_score": 15.25,
                "min_ts": "2026-12-01T00:00:00Z",
                "max_ts": "2026-12-03T00:00:00Z"
            }),
            json!({
                "_id": "b",
                "min_score": "bad",
                "max_score": "bad",
                "avg_score": null,
                "min_ts": null,
                "max_ts": null
            }),
            json!({
                "_id": "c",
                "min_score": 2,
                "max_score": 6,
                "avg_score": 4.0,
                "min_ts": "2026-12-08T00:00:00Z",
                "max_ts": "2026-12-08T00:00:00Z"
            }),
        ]
    );
}

#[test]
fn group_min_max_enforces_max_memory_bytes_on_large_strings() {
    let dir = TempDir::new().unwrap();
    let mut engine = open(&dir);
    let mut catalog = Catalog::default();
    catalog.ensure_collection(PREFIX, "strings");

    let big = "z".repeat(4096);
    let zdoc = ZDocBuilder::from_value(&json!({"g": "k", "s": big}));
    store::upsert(
        &mut engine,
        &mut catalog,
        PREFIX,
        "strings",
        b"s1",
        &zdoc,
        true,
    )
    .unwrap();

    let p = pipeline(json!([
        {"$group": {"_id": "$g", "hi": {"$max": "$s"}}}
    ]));
    let limits = AggregationLimits {
        max_memory_bytes: 1024,
        ..AggregationLimits::default()
    };
    let err = execute_aggregation(
        &engine.snapshot_owned(),
        &catalog,
        PREFIX,
        "strings",
        &p,
        limits,
    )
    .unwrap_err();
    assert!(
        err.to_string().contains("exceeds 1024 bytes"),
        "expected memory limit error, got: {err}"
    );
}

#[test]
fn pipeline_group_sort_skip_limit_project() {
    let dir = TempDir::new().unwrap();
    let mut engine = open(&dir);
    let mut catalog = Catalog::default();
    catalog.ensure_collection(PREFIX, "sales");

    let docs = [
        (
            "s1",
            json!({"region": "north", "amount": 30, "active": true}),
        ),
        (
            "s2",
            json!({"region": "north", "amount": 20, "active": true}),
        ),
        (
            "s3",
            json!({"region": "south", "amount": 90, "active": true}),
        ),
        (
            "s4",
            json!({"region": "east", "amount": 10, "active": true}),
        ),
        (
            "s5",
            json!({"region": "west", "amount": 70, "active": false}),
        ),
    ];
    for (id, doc) in docs {
        let zdoc = ZDocBuilder::from_value(&doc);
        store::upsert(
            &mut engine,
            &mut catalog,
            PREFIX,
            "sales",
            id.as_bytes(),
            &zdoc,
            true,
        )
        .unwrap();
    }

    let pipe = pipeline(json!([
        {"$match": {"active": true}},
        {"$group": {"_id": "$region", "total": {"$sum": "$amount"}, "n": {"$count": {}}}},
        {"$sort": {"total": -1}},
        {"$skip": 1},
        {"$limit": 1},
        {"$project": {"total": 1}}
    ]));
    let res = execute_aggregation(
        &engine.snapshot_owned(),
        &catalog,
        PREFIX,
        "sales",
        &pipe,
        AggregationLimits::default(),
    )
    .unwrap();
    // Active totals: south=90, north=50, east=10. Skip 1 -> north=50, limit 1, project total (+ _id).
    assert_eq!(res.rows, vec![json!({"_id": "north", "total": 50})]);
}

#[test]
fn pipeline_lookup_sort_skip_limit_project() {
    let dir = TempDir::new().unwrap();
    let mut engine = open(&dir);
    let mut catalog = Catalog::default();
    catalog.ensure_collection(PREFIX, "users");
    catalog.ensure_collection(PREFIX, "orders");
    catalog
        .add_index(
            PREFIX,
            "orders",
            "by_user",
            vec!["user_id".into()],
            false,
            None,
        )
        .unwrap();
    catalog.persist(&mut engine).unwrap();

    for (id, doc) in [
        ("u1", json!({"name": "Ada", "rank": 2, "secret": "s1"})),
        ("u2", json!({"name": "Bo", "rank": 1, "secret": "s2"})),
        ("u3", json!({"name": "Cy", "rank": 3, "secret": "s3"})),
    ] {
        let zdoc = ZDocBuilder::from_value(&doc);
        store::upsert(
            &mut engine,
            &mut catalog,
            PREFIX,
            "users",
            id.as_bytes(),
            &zdoc,
            true,
        )
        .unwrap();
    }
    let o1 = ZDocBuilder::from_value(&json!({"user_id": "u1", "total": 42}));
    store::upsert(
        &mut engine,
        &mut catalog,
        PREFIX,
        "orders",
        b"o1",
        &o1,
        true,
    )
    .unwrap();

    let pipe = pipeline(json!([
        {"$match": {"rank": {"$gte": 1}}},
        {"$lookup": {"from": "orders", "localField": "_id", "foreignField": "user_id", "as": "orders"}},
        {"$sort": {"rank": 1}},
        {"$skip": 1},
        {"$limit": 1},
        {"$project": {"secret": 0}}
    ]));
    let res = execute_aggregation(
        &engine.snapshot_owned(),
        &catalog,
        PREFIX,
        "users",
        &pipe,
        AggregationLimits::default(),
    )
    .unwrap();
    assert_eq!(res.rows.len(), 1);
    assert_eq!(res.rows[0]["name"], json!("Ada"));
    assert!(res.rows[0].get("secret").is_none());
    assert_eq!(res.rows[0]["orders"].as_array().unwrap().len(), 1);
}

#[test]
fn pipeline_post_stage_validation_and_sort_memory_bound() {
    // Invalid stage orders and mixed project must fail parse.
    for bad in [
        json!([{"$group": {"_id": null}}, {"$limit": 1}, {"$skip": 1}]),
        json!([{"$group": {"_id": null}}, {"$skip": 1}, {"$sort": {"_id": 1}}]),
        json!([{"$group": {"_id": null}}, {"$project": {"a": 1, "b": 0}}]),
        json!([{"$group": {"_id": null}}, {"$limit": 0}]),
        json!([{"$group": {"_id": null}}, {"$skip": -1}]),
    ] {
        assert!(
            AggregationPipeline::parse(&serde_json::to_vec(&bad).unwrap()).is_err(),
            "expected error for {bad}"
        );
    }

    // $sort memory bound must reject cleanly.
    let dir = TempDir::new().unwrap();
    let mut engine = open(&dir);
    let mut catalog = Catalog::default();
    catalog.ensure_collection(PREFIX, "items");
    for i in 0..20 {
        let zdoc = ZDocBuilder::from_value(&json!({"k": format!("key-{i:04}-{}", "a".repeat(32))}));
        store::upsert(
            &mut engine,
            &mut catalog,
            PREFIX,
            "items",
            format!("i{i}").as_bytes(),
            &zdoc,
            true,
        )
        .unwrap();
    }
    let pipe = pipeline(json!([
        {"$group": {"_id": "$k", "n": {"$count": {}}}},
        {"$sort": {"_id": 1}}
    ]));
    let limits = AggregationLimits {
        max_memory_bytes: 256,
        ..AggregationLimits::default()
    };
    let err = execute_aggregation(
        &engine.snapshot_owned(),
        &catalog,
        PREFIX,
        "items",
        &pipe,
        limits,
    )
    .unwrap_err();
    assert!(err.to_string().contains("exceeds 256 bytes"), "got: {err}");
}
