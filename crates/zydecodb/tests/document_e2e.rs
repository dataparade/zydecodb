//! End-to-end document-store tests over the real TCP wire: IndexDef, DocPut,
//! Query (ById + IndexRange with pagination), and concurrent progress while a
//! query holds a snapshot.

#[path = "common/mod.rs"]
mod common;
use common::*;

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::thread;
use std::time::Duration;
use zydecodb_document::wire;
use zydecodb_engine::errors::Status;
use zydecodb_engine::frame::{Command, RequestEnvelope, ResponseEnvelope, ENVELOPE_HEADER_LEN};

fn roundtrip(stream: &mut TcpStream, req: &RequestEnvelope) -> ResponseEnvelope {
    stream.write_all(&req.encode()).unwrap();
    stream.flush().unwrap();
    let mut header = [0u8; ENVELOPE_HEADER_LEN];
    stream.read_exact(&mut header).unwrap();
    let (status, len) = ResponseEnvelope::parse_header(&header).unwrap();
    let mut payload = vec![0u8; len];
    if len > 0 {
        stream.read_exact(&mut payload).unwrap();
    }
    ResponseEnvelope::new(status, payload)
}

fn connect(addr: SocketAddr) -> TcpStream {
    for _ in 0..100 {
        if let Ok(s) = TcpStream::connect(addr) {
            s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
            s.set_write_timeout(Some(Duration::from_secs(5))).unwrap();
            return s;
        }
        thread::sleep(Duration::from_millis(20));
    }
    panic!("server did not come up");
}

fn define_index(s: &mut TcpStream, collection: &str, name: &str, fields: &[&str]) {
    define_index_ttl(s, collection, name, fields, 0);
}

fn define_index_ttl(
    s: &mut TcpStream,
    collection: &str,
    name: &str,
    fields: &[&str],
    expire_after_seconds: u64,
) {
    define_index_directed(
        s,
        collection,
        name,
        fields,
        &vec![true; fields.len()],
        expire_after_seconds,
    );
}

fn define_index_directed(
    s: &mut TcpStream,
    collection: &str,
    name: &str,
    fields: &[&str],
    directions: &[bool],
    expire_after_seconds: u64,
) {
    let p = wire::IndexDefPayload {
        collection: collection.into(),
        index_name: name.into(),
        fields: fields.iter().map(|f| f.to_string()).collect(),
        unique: false,
        expire_after_seconds,
        directions: directions.to_vec(),
        partial_filter: Vec::new(),
    };
    let resp = roundtrip(s, &RequestEnvelope::new(Command::IndexDef, p.encode()));
    assert_eq!(resp.status, Status::Ok, "IndexDef failed");
}

fn doc_put(s: &mut TcpStream, collection: &str, doc_id: &[u8], body: &str) {
    doc_put_expires(s, collection, doc_id, body, 0);
}

fn doc_put_expires(
    s: &mut TcpStream,
    collection: &str,
    doc_id: &[u8],
    body: &str,
    expires_at: u64,
) {
    let p = wire::DocPutPayload {
        collection: collection.into(),
        doc_id: doc_id.to_vec(),
        body: body.as_bytes().to_vec(),
        relaxed: false,
        expires_at,
        if_absent: false,
    };
    let resp = roundtrip(s, &RequestEnvelope::new(Command::DocPut, p.encode()));
    assert_eq!(resp.status, Status::Ok, "DocPut failed");
}

fn query(s: &mut TcpStream, q: wire::QueryPayload) -> ResponseEnvelope {
    roundtrip(s, &RequestEnvelope::new(Command::Query, q.encode()))
}

fn find(s: &mut TcpStream, collection: &str, filter: &str) -> Vec<serde_json::Value> {
    let p = wire::FindPayload {
        collection: collection.into(),
        filter: filter.as_bytes().to_vec(),
        sort: vec![("age".into(), true)],
        projection: wire::WireProjection::None,
        skip: 0,
        limit: 100,
        cursor: Vec::new(),
    };
    let resp = roundtrip(s, &RequestEnvelope::new(Command::Find, p.encode()));
    assert_eq!(resp.status, Status::Ok, "Find failed");
    let (rows, _) = wire::decode_query_page(&resp.payload).unwrap();
    rows.into_iter()
        .map(|r| serde_json::from_slice(&r.body).unwrap())
        .collect()
}

fn update(
    s: &mut TcpStream,
    collection: &str,
    filter: &str,
    upd: &str,
    multi: bool,
) -> serde_json::Value {
    update_opts(s, collection, filter, upd, multi, false)
}

fn update_opts(
    s: &mut TcpStream,
    collection: &str,
    filter: &str,
    upd: &str,
    multi: bool,
    upsert: bool,
) -> serde_json::Value {
    let p = wire::UpdatePayload {
        collection: collection.into(),
        filter: filter.as_bytes().to_vec(),
        update: upd.as_bytes().to_vec(),
        multi,
        relaxed: false,
        upsert,
        return_after: false,
    };
    let resp = roundtrip(s, &RequestEnvelope::new(Command::Update, p.encode()));
    assert_eq!(resp.status, Status::Ok, "Update failed: {:?}", resp);
    serde_json::from_slice(&resp.payload).unwrap()
}

fn delete(s: &mut TcpStream, collection: &str, filter: &str, multi: bool) -> u64 {
    let p = wire::DeletePayload {
        collection: collection.into(),
        filter: filter.as_bytes().to_vec(),
        multi,
        relaxed: false,
    };
    let resp = roundtrip(s, &RequestEnvelope::new(Command::Delete, p.encode()));
    assert_eq!(resp.status, Status::Ok, "Delete failed");
    let v: serde_json::Value = serde_json::from_slice(&resp.payload).unwrap();
    v["deleted"].as_u64().unwrap()
}

fn count(s: &mut TcpStream, collection: &str, filter: &str) -> u64 {
    let p = wire::CountPayload::Count {
        collection: collection.into(),
        filter: filter.as_bytes().to_vec(),
    };
    let resp = roundtrip(s, &RequestEnvelope::new(Command::Count, p.encode()));
    assert_eq!(resp.status, Status::Ok, "Count failed");
    String::from_utf8(resp.payload).unwrap().parse().unwrap()
}

fn distinct(s: &mut TcpStream, collection: &str, field: &str) -> Vec<serde_json::Value> {
    let p = wire::CountPayload::Distinct {
        collection: collection.into(),
        filter: Vec::new(),
        field: field.into(),
    };
    let resp = roundtrip(s, &RequestEnvelope::new(Command::Count, p.encode()));
    assert_eq!(resp.status, Status::Ok, "Distinct failed");
    serde_json::from_slice::<serde_json::Value>(&resp.payload)
        .unwrap()
        .as_array()
        .unwrap()
        .clone()
}

fn aggregate(s: &mut TcpStream, collection: &str, pipeline: &str) -> Vec<serde_json::Value> {
    let p = wire::AggregatePayload {
        collection: collection.into(),
        pipeline: pipeline.as_bytes().to_vec(),
    };
    let resp = roundtrip(s, &RequestEnvelope::new(Command::Aggregate, p.encode()));
    assert_eq!(resp.status, Status::Ok, "Aggregate failed: {:?}", resp);
    wire::decode_aggregate_response(&resp.payload)
        .unwrap()
        .into_iter()
        .map(|row| serde_json::from_slice(&row).unwrap())
        .collect()
}

#[test]
fn docput_query_by_id_and_index_range_with_pagination() {
    let (addr, shutdown, handle) = spawn_ephemeral_server();
    let mut s = connect(addr);

    define_index(&mut s, "users", "by_age", &["age"]);
    doc_put(&mut s, "users", b"u1", r#"{"age":30,"name":"alice"}"#);
    doc_put(&mut s, "users", b"u2", r#"{"age":25,"name":"bob"}"#);
    doc_put(&mut s, "users", b"u3", r#"{"age":40,"name":"carol"}"#);
    doc_put(&mut s, "users", b"u4", r#"{"age":35,"name":"dave"}"#);

    // Query by id.
    let resp = query(
        &mut s,
        wire::QueryPayload::ById {
            collection: "users".into(),
            doc_id: b"u1".to_vec(),
        },
    );
    assert_eq!(resp.status, Status::Ok);
    let v: serde_json::Value = serde_json::from_slice(&resp.payload).unwrap();
    assert_eq!(v["name"], serde_json::json!("alice"));

    // Missing id -> NotFound.
    let resp = query(
        &mut s,
        wire::QueryPayload::ById {
            collection: "users".into(),
            doc_id: b"missing".to_vec(),
        },
    );
    assert_eq!(resp.status, Status::NotFound);

    // Index range, paginated with limit 2; expect ascending-by-age across pages.
    let mut seen: Vec<Vec<u8>> = Vec::new();
    let mut cursor: Vec<u8> = Vec::new();
    loop {
        let resp = query(
            &mut s,
            wire::QueryPayload::IndexRange {
                collection: "users".into(),
                index_name: "by_age".into(),
                lo: Vec::new(),
                hi: Vec::new(),
                cursor: cursor.clone(),
                limit: 2,
                include_bodies: true,
            },
        );
        assert_eq!(resp.status, Status::Ok);
        let (rows, next) = wire::decode_query_page(&resp.payload).unwrap();
        assert!(rows.len() <= 2);
        seen.extend(rows.into_iter().map(|r| r.doc_id));
        match next {
            Some(c) => cursor = c,
            None => break,
        }
    }
    // Ages 25,30,35,40 -> u2,u1,u4,u3
    assert_eq!(
        seen,
        vec![
            b"u2".to_vec(),
            b"u1".to_vec(),
            b"u4".to_vec(),
            b"u3".to_vec()
        ]
    );

    // Bounded range [30,36) -> u1(30), u4(35).
    let resp = query(
        &mut s,
        wire::QueryPayload::IndexRange {
            collection: "users".into(),
            index_name: "by_age".into(),
            lo: b"[30]".to_vec(),
            hi: b"[36]".to_vec(),
            cursor: Vec::new(),
            limit: 10,
            include_bodies: true,
        },
    );
    let (rows, _) = wire::decode_query_page(&resp.payload).unwrap();
    let ids: Vec<_> = rows.into_iter().map(|r| r.doc_id).collect();
    assert_eq!(ids, vec![b"u1".to_vec(), b"u4".to_vec()]);

    drop(s);
    *shutdown.lock().unwrap() = true;
    handle.join().unwrap();
}

/// The first-run path: DocPut into a collection that was never defined must
/// create it implicitly (no IndexDef required first), and it must survive a
/// server restart because the catalog write is durable before the ack.
#[test]
fn docput_implicitly_creates_collection() {
    let (addr, shutdown, handle) = spawn_ephemeral_server();
    let mut s = connect(addr);

    // No define_index — the very first operation on "fresh" is a write.
    doc_put(&mut s, "fresh", b"d1", r#"{"name":"Ada","age":30}"#);

    let resp = query(
        &mut s,
        wire::QueryPayload::ById {
            collection: "fresh".into(),
            doc_id: b"d1".to_vec(),
        },
    );
    assert_eq!(resp.status, Status::Ok);
    let v: serde_json::Value = serde_json::from_slice(&resp.payload).unwrap();
    assert_eq!(v["name"], serde_json::json!("Ada"));

    // Filtered reads work on the implicitly created collection (scan path).
    let hits = find(&mut s, "fresh", r#"{"age":{"$gte":18}}"#);
    assert_eq!(hits.len(), 1);

    // Indexes can still be added afterwards and backfill the existing doc.
    define_index(&mut s, "fresh", "by_age", &["age"]);
    let resp = query(
        &mut s,
        wire::QueryPayload::IndexRange {
            collection: "fresh".into(),
            index_name: "by_age".into(),
            lo: Vec::new(),
            hi: Vec::new(),
            cursor: Vec::new(),
            limit: 10,
            include_bodies: true,
        },
    );
    assert_eq!(resp.status, Status::Ok);
    let (rows, _) = wire::decode_query_page(&resp.payload).unwrap();
    assert_eq!(rows.len(), 1);

    drop(s);
    *shutdown.lock().unwrap() = true;
    handle.join().unwrap();
}

#[test]
fn find_update_delete_count_over_wire() {
    let (addr, shutdown, handle) = spawn_ephemeral_server();
    let mut s = connect(addr);

    // Index only on age; city stays unindexed to prove scans work over the wire.
    define_index(&mut s, "people", "by_age", &["age"]);
    doc_put(
        &mut s,
        "people",
        b"a",
        r#"{"name":"Ada","age":30,"city":"London"}"#,
    );
    doc_put(
        &mut s,
        "people",
        b"b",
        r#"{"name":"Bo","age":25,"city":"NOLA"}"#,
    );
    doc_put(
        &mut s,
        "people",
        b"c",
        r#"{"name":"Cy","age":40,"city":"NOLA"}"#,
    );

    // Find on the unindexed field (collection scan) with an operator filter.
    let nola = find(&mut s, "people", r#"{"city":"NOLA"}"#);
    let names: Vec<_> = nola.iter().map(|d| d["name"].as_str().unwrap()).collect();
    assert_eq!(names, vec!["Bo", "Cy"]); // sorted by age asc

    // Find on the indexed field with a range.
    let older = find(&mut s, "people", r#"{"age":{"$gte":30}}"#);
    assert_eq!(older.len(), 2);

    // _id is materialized into results.
    let by_id = find(&mut s, "people", r#"{"_id":"a"}"#);
    assert_eq!(by_id.len(), 1);
    assert_eq!(by_id[0]["_id"], serde_json::json!("a"));

    // Update one with $inc; verify the index entry moved.
    let res = update(
        &mut s,
        "people",
        r#"{"name":"Bo"}"#,
        r#"{"$inc":{"age":10}}"#,
        false,
    );
    assert_eq!(res["matched"], serde_json::json!(1));
    assert_eq!(res["modified"], serde_json::json!(1));
    assert_eq!(count(&mut s, "people", r#"{"age":35}"#), 1);

    // update_many over the unindexed field.
    let res = update(
        &mut s,
        "people",
        r#"{"city":"NOLA"}"#,
        r#"{"$set":{"city":"New Orleans"}}"#,
        true,
    );
    assert_eq!(res["matched"], serde_json::json!(2));

    let cities = distinct(&mut s, "people", "city");
    let mut cities: Vec<_> = cities
        .iter()
        .map(|v| v.as_str().unwrap().to_string())
        .collect();
    cities.sort();
    assert_eq!(cities, vec!["London", "New Orleans"]);

    // Filtered delete.
    assert_eq!(delete(&mut s, "people", r#"{"age":{"$lt":35}}"#, true), 1); // Ada(30)
    assert_eq!(count(&mut s, "people", "{}"), 2);

    drop(s);
    *shutdown.lock().unwrap() = true;
    handle.join().unwrap();
}

#[test]
fn aggregate_over_wire() {
    let (addr, shutdown, handle) = spawn_ephemeral_server();
    let mut s = connect(addr);

    doc_put(
        &mut s,
        "sales",
        b"1",
        r#"{"active":true,"team":"b","amount":2}"#,
    );
    doc_put(
        &mut s,
        "sales",
        b"2",
        r#"{"active":true,"team":"a","amount":3}"#,
    );
    doc_put(
        &mut s,
        "sales",
        b"3",
        r#"{"active":true,"team":"b","amount":1}"#,
    );
    doc_put(
        &mut s,
        "sales",
        b"4",
        r#"{"active":false,"team":"a","amount":100}"#,
    );

    let rows = aggregate(
        &mut s,
        "sales",
        r#"[{"$match":{"active":true}},{"$group":{"_id":"$team","total":{"$sum":"$amount"},"n":{"$count":{}}}}]"#,
    );
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0]["_id"], serde_json::json!("a"));
    assert_eq!(rows[0]["total"], serde_json::json!(3));
    assert_eq!(rows[0]["n"], serde_json::json!(1));
    assert_eq!(rows[1]["_id"], serde_json::json!("b"));
    assert_eq!(rows[1]["total"], serde_json::json!(3));
    assert_eq!(rows[1]["n"], serde_json::json!(2));

    drop(s);
    *shutdown.lock().unwrap() = true;
    handle.join().unwrap();
}

#[test]
fn lookup_join_over_wire() {
    let (addr, shutdown, handle) = spawn_ephemeral_server();
    let mut s = connect(addr);

    define_index(&mut s, "orders", "by_user", &["user_id"]);
    doc_put(&mut s, "users", b"u1", r#"{"name":"alice"}"#);
    doc_put(&mut s, "users", b"u2", r#"{"name":"bob"}"#);
    doc_put(&mut s, "orders", b"o1", r#"{"user_id":"u1","total":10}"#);
    doc_put(&mut s, "orders", b"o2", r#"{"user_id":"u1","total":20}"#);

    // $lookup alone: joined documents with the `as` array spliced in.
    let rows = aggregate(
        &mut s,
        "users",
        r#"[{"$lookup":{"from":"orders","localField":"_id","foreignField":"user_id","as":"orders"}}]"#,
    );
    assert_eq!(rows.len(), 2);
    let u1 = rows
        .iter()
        .find(|r| r["_id"] == serde_json::json!("u1"))
        .unwrap();
    assert_eq!(u1["orders"].as_array().unwrap().len(), 2);
    let u2 = rows
        .iter()
        .find(|r| r["_id"] == serde_json::json!("u2"))
        .unwrap();
    assert_eq!(u2["orders"], serde_json::json!([]));

    // $lookup -> $group.
    let rows = aggregate(
        &mut s,
        "users",
        r#"[{"$lookup":{"from":"orders","localField":"_id","foreignField":"user_id","as":"orders"}},{"$group":{"_id":null,"n":{"$count":{}}}}]"#,
    );
    assert_eq!(rows, vec![serde_json::json!({"_id": null, "n": 2})]);

    // No inner index: hash join, not a silent per-outer scan.
    doc_put(&mut s, "logs", b"l1", r#"{"user_id":"u1"}"#);
    let rows = aggregate(
        &mut s,
        "users",
        r#"[{"$lookup":{"from":"logs","localField":"_id","foreignField":"user_id","as":"hits"}}]"#,
    );
    assert_eq!(rows.len(), 2);
    let u1 = rows
        .iter()
        .find(|r| r["_id"] == serde_json::json!("u1"))
        .unwrap();
    assert_eq!(u1["hits"].as_array().unwrap().len(), 1);

    drop(s);
    *shutdown.lock().unwrap() = true;
    handle.join().unwrap();
}

fn aggregate_raw(s: &mut TcpStream, collection: &str, pipeline: &str) -> ResponseEnvelope {
    let p = wire::AggregatePayload {
        collection: collection.into(),
        pipeline: pipeline.as_bytes().to_vec(),
    };
    roundtrip(s, &RequestEnvelope::new(Command::Aggregate, p.encode()))
}

#[test]
fn lookup_filters_over_wire() {
    let (addr, shutdown, handle) = spawn_ephemeral_server();
    let mut s = connect(addr);

    define_index(&mut s, "orders", "by_user", &["user_id"]);
    doc_put(&mut s, "users", b"u1", r#"{"name":"alice"}"#);
    doc_put(&mut s, "users", b"u2", r#"{"name":"bob"}"#);
    doc_put(&mut s, "users", b"u3", r#"{"name":"carol"}"#);
    doc_put(&mut s, "orders", b"o1", r#"{"user_id":"u1","total":10}"#);
    doc_put(&mut s, "orders", b"o2", r#"{"user_id":"u1","total":20}"#);
    doc_put(&mut s, "orders", b"o3", r#"{"user_id":"u2","total":5}"#);

    // $lookup with an inner filter: only qualifying orders attach.
    let rows = aggregate(
        &mut s,
        "users",
        r#"[{"$lookup":{"from":"orders","localField":"_id","foreignField":"user_id","as":"orders","filter":{"total":{"$gte":10}}}}]"#,
    );
    let orders_of = |id: &str| {
        rows.iter()
            .find(|r| r["_id"] == serde_json::json!(id))
            .unwrap()["orders"]
            .as_array()
            .unwrap()
            .len()
    };
    assert_eq!(orders_of("u1"), 2);
    assert_eq!(orders_of("u2"), 0);
    assert_eq!(orders_of("u3"), 0);

    // Post-join $match: anti-join keeps only users with no orders.
    let rows = aggregate(
        &mut s,
        "users",
        r#"[{"$lookup":{"from":"orders","localField":"_id","foreignField":"user_id","as":"orders"}},{"$match":{"orders":[]}}]"#,
    );
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["_id"], serde_json::json!("u3"));

    // Four stages end to end: pre-filter, join, post-filter, group over the
    // joined array with $sum and $size.
    let rows = aggregate(
        &mut s,
        "users",
        r#"[{"$match":{"name":{"$ne":"bob"}}},{"$lookup":{"from":"orders","localField":"_id","foreignField":"user_id","as":"orders"}},{"$match":{"orders":{"$ne":[]}}},{"$group":{"_id":null,"spend":{"$sum":"$orders.total"},"n":{"$size":"$orders"}}}]"#,
    );
    assert_eq!(
        rows,
        vec![serde_json::json!({"_id": null, "spend": 30, "n": 2})]
    );

    drop(s);
    *shutdown.lock().unwrap() = true;
    handle.join().unwrap();
}

#[test]
fn malformed_lookup_shapes_error_and_connection_survives() {
    let (addr, shutdown, handle) = spawn_ephemeral_server();
    let mut s = connect(addr);

    doc_put(&mut s, "users", b"u1", r#"{"name":"alice"}"#);
    let valid = r#"[{"$group":{"_id":null,"n":{"$count":{}}}}]"#;

    let malformed = [
        // filter is not an object
        r#"[{"$lookup":{"from":"o","localField":"_id","foreignField":"u","as":"h","filter":5}}]"#,
        // unknown operator inside the filter
        r#"[{"$lookup":{"from":"o","localField":"_id","foreignField":"u","as":"h","filter":{"u":{"$bogus":1}}}}]"#,
        // unknown $lookup key
        r#"[{"$lookup":{"from":"o","localField":"_id","foreignField":"u","as":"h","pipeline":[]}}]"#,
        // two $match stages after $lookup
        r#"[{"$lookup":{"from":"o","localField":"_id","foreignField":"u","as":"h"}},{"$match":{}},{"$match":{}}]"#,
        // $match after $group
        r#"[{"$lookup":{"from":"o","localField":"_id","foreignField":"u","as":"h"}},{"$group":{"_id":null}},{"$match":{}}]"#,
        // five stages
        r#"[{"$match":{}},{"$lookup":{"from":"o","localField":"_id","foreignField":"u","as":"h"}},{"$match":{}},{"$group":{"_id":null}},{"$group":{"_id":null}}]"#,
    ];
    for (i, pipeline) in malformed.iter().enumerate() {
        let resp = aggregate_raw(&mut s, "users", pipeline);
        assert_ne!(resp.status, Status::Ok, "shape {i} must be rejected");
        // The connection stays usable after a rejected pipeline.
        let resp = aggregate_raw(&mut s, "users", valid);
        assert_eq!(resp.status, Status::Ok, "connection broke after shape {i}");
    }

    drop(s);
    *shutdown.lock().unwrap() = true;
    handle.join().unwrap();
}

#[test]
fn filter_type_array_regex_over_wire() {
    let (addr, shutdown, handle) = spawn_ephemeral_server();
    let mut s = connect(addr);

    doc_put(
        &mut s,
        "misc",
        b"1",
        r#"{"name":"Ada","n":1,"tags":["a","b"],"items":[{"x":1,"y":2}]}"#,
    );
    doc_put(
        &mut s,
        "misc",
        b"2",
        r#"{"name":"Bo","n":"x","tags":["a"],"items":[{"x":1,"y":0}]}"#,
    );

    let hits = find(&mut s, "misc", r#"{"n":{"$type":"number"}}"#);
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0]["name"], serde_json::json!("Ada"));

    let hits = find(&mut s, "misc", r#"{"tags":{"$all":["a","b"]}}"#);
    assert_eq!(hits.len(), 1);

    let hits = find(
        &mut s,
        "misc",
        r#"{"items":{"$elemMatch":{"x":1,"y":{"$gt":1}}}}"#,
    );
    assert_eq!(hits.len(), 1);

    let hits = find(
        &mut s,
        "misc",
        r#"{"name":{"$regex":"^ad","$options":"i"}}"#,
    );
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0]["name"], serde_json::json!("Ada"));

    drop(s);
    *shutdown.lock().unwrap() = true;
    handle.join().unwrap();
}

#[test]
fn filter_upsert_inserts_or_updates() {
    let (addr, shutdown, handle) = spawn_ephemeral_server();
    let mut s = connect(addr);

    // Miss → insert (server-generated id when filter has no _id).
    let res = update_opts(
        &mut s,
        "accounts",
        r#"{"email":"a@b.c"}"#,
        r#"{"$set":{"email":"a@b.c","n":1}}"#,
        false,
        true,
    );
    assert_eq!(res["matched"], serde_json::json!(0));
    assert_eq!(res["modified"], serde_json::json!(0));
    let upserted = res["upserted_id"].as_str().expect("upserted_id");
    assert!(!upserted.is_empty());
    assert_eq!(count(&mut s, "accounts", r#"{"email":"a@b.c"}"#), 1);

    // Hit → update; no upserted_id.
    let res = update_opts(
        &mut s,
        "accounts",
        r#"{"email":"a@b.c"}"#,
        r#"{"$inc":{"n":1}}"#,
        false,
        true,
    );
    assert_eq!(res["matched"], serde_json::json!(1));
    assert_eq!(res["modified"], serde_json::json!(1));
    assert!(res.get("upserted_id").is_none());
    let docs = find(&mut s, "accounts", r#"{"email":"a@b.c"}"#);
    assert_eq!(docs.len(), 1);
    assert_eq!(docs[0]["n"], serde_json::json!(2));
    assert_eq!(docs[0]["_id"], serde_json::json!(upserted));

    // Explicit _id in filter on a miss inserts that id.
    let res = update_opts(
        &mut s,
        "accounts",
        r#"{"_id":"fixed1","email":"x@y.z"}"#,
        r#"{"$set":{"email":"x@y.z"}}"#,
        false,
        true,
    );
    assert_eq!(res["upserted_id"], serde_json::json!("fixed1"));
    let by_id = find(&mut s, "accounts", r#"{"_id":"fixed1"}"#);
    assert_eq!(by_id.len(), 1);

    // multi=true still inserts at most one on miss.
    let res = update_opts(
        &mut s,
        "accounts",
        r#"{"tag":"solo"}"#,
        r#"{"$set":{"tag":"solo"}}"#,
        true,
        true,
    );
    assert_eq!(res["matched"], serde_json::json!(0));
    assert!(res["upserted_id"].as_str().is_some());
    assert_eq!(count(&mut s, "accounts", r#"{"tag":"solo"}"#), 1);

    // $setOnInsert applies on miss; ignored on hit.
    let res = update_opts(
        &mut s,
        "accounts",
        r#"{"email":"soi@example.com"}"#,
        r#"{"$set":{"email":"soi@example.com","n":1},"$setOnInsert":{"created":true}}"#,
        false,
        true,
    );
    assert_eq!(res["matched"], serde_json::json!(0));
    let docs = find(&mut s, "accounts", r#"{"email":"soi@example.com"}"#);
    assert_eq!(docs.len(), 1);
    assert_eq!(docs[0]["created"], serde_json::json!(true));
    assert_eq!(docs[0]["n"], serde_json::json!(1));

    let res = update_opts(
        &mut s,
        "accounts",
        r#"{"email":"soi@example.com"}"#,
        r#"{"$set":{"n":2},"$setOnInsert":{"created":false,"extra":1}}"#,
        false,
        true,
    );
    assert_eq!(res["matched"], serde_json::json!(1));
    assert_eq!(res["modified"], serde_json::json!(1));
    let docs = find(&mut s, "accounts", r#"{"email":"soi@example.com"}"#);
    assert_eq!(docs[0]["n"], serde_json::json!(2));
    assert_eq!(docs[0]["created"], serde_json::json!(true)); // unchanged
    assert!(docs[0].get("extra").is_none());

    drop(s);
    *shutdown.lock().unwrap() = true;
    handle.join().unwrap();
}

#[test]
fn ttl_index_derives_expires_at() {
    let (addr, shutdown, handle) = spawn_ephemeral_server();
    let mut s = connect(addr);

    // Wire 0 = not a TTL index; use 1s so expires_at = field_ms + 1000.
    define_index_ttl(&mut s, "sess", "by_exp", &["exp"], 1);
    let past = 1_000u64; // expires_at = 2000 — long expired
    let future = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
        + 60_000;

    doc_put(&mut s, "sess", b"dead", &format!(r#"{{"exp":{past}}}"#));
    doc_put(&mut s, "sess", b"live", &format!(r#"{{"exp":{future}}}"#));

    let dead = query(
        &mut s,
        wire::QueryPayload::ById {
            collection: "sess".into(),
            doc_id: b"dead".to_vec(),
        },
    );
    assert_eq!(dead.status, Status::NotFound);

    let live = query(
        &mut s,
        wire::QueryPayload::ById {
            collection: "sess".into(),
            doc_id: b"live".to_vec(),
        },
    );
    assert_eq!(live.status, Status::Ok);

    drop(s);
    *shutdown.lock().unwrap() = true;
    handle.join().unwrap();
}

#[test]
fn doc_put_expires_at_lazy_expiry() {
    let (addr, shutdown, handle) = spawn_ephemeral_server();
    let mut s = connect(addr);

    let future = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
        + 60_000;
    let past = 1_000u64; // long expired

    doc_put_expires(&mut s, "ttl", b"live", r#"{"n":1}"#, future);
    doc_put_expires(&mut s, "ttl", b"dead", r#"{"n":2}"#, past);

    let live = query(
        &mut s,
        wire::QueryPayload::ById {
            collection: "ttl".into(),
            doc_id: b"live".to_vec(),
        },
    );
    assert_eq!(live.status, Status::Ok);
    let v: serde_json::Value = serde_json::from_slice(&live.payload).unwrap();
    assert_eq!(v["n"], serde_json::json!(1));

    let dead = query(
        &mut s,
        wire::QueryPayload::ById {
            collection: "ttl".into(),
            doc_id: b"dead".to_vec(),
        },
    );
    assert_eq!(
        dead.status,
        Status::NotFound,
        "expired DocPut must be NotFound on Query ById"
    );

    drop(s);
    *shutdown.lock().unwrap() = true;
    handle.join().unwrap();
}

/// A second connection keeps making progress (writes + reads) while the first
/// connection issues queries — proving Query does not hold the engine lock
/// across its scan.
#[test]
fn concurrent_connection_progresses_during_queries() {
    let (addr, shutdown, handle) = spawn_ephemeral_server();

    // Seed a collection + index + some docs.
    let mut setup = connect(addr);
    define_index(&mut setup, "users", "by_age", &["age"]);
    for i in 0..50u32 {
        let body = format!(r#"{{"age":{}}}"#, i % 10);
        doc_put(&mut setup, "users", format!("d{i}").as_bytes(), &body);
    }
    drop(setup);

    let querier = thread::spawn(move || {
        let mut s = connect(addr);
        for _ in 0..40 {
            let resp = query(
                &mut s,
                wire::QueryPayload::IndexRange {
                    collection: "users".into(),
                    index_name: "by_age".into(),
                    lo: Vec::new(),
                    hi: Vec::new(),
                    cursor: Vec::new(),
                    limit: 100,
                    include_bodies: true,
                },
            );
            assert_eq!(resp.status, Status::Ok);
        }
    });

    let writer = thread::spawn(move || {
        let mut s = connect(addr);
        for i in 50..120u32 {
            let body = format!(r#"{{"age":{}}}"#, i % 10);
            doc_put(&mut s, "users", format!("d{i}").as_bytes(), &body);
        }
    });

    querier.join().unwrap();
    writer.join().unwrap();

    *shutdown.lock().unwrap() = true;
    handle.join().unwrap();
}

#[test]
fn optimistic_concurrency_if_match_over_wire() {
    let (addr, shutdown, handle) = spawn_ephemeral_server();
    let mut s = connect(addr);

    doc_put(&mut s, "users", b"u1", r#"{"n":1}"#);

    let get = roundtrip(
        &mut s,
        &RequestEnvelope::new(Command::DocGetRev, wire::encode_doc_get_rev("users", b"u1")),
    );
    assert_eq!(get.status, Status::Ok);
    let (body, rev) = wire::decode_doc_get_rev_response(&get.payload).unwrap();
    assert!(body.contains(&b'"') || !body.is_empty());
    assert!(rev > 0);

    let ok = roundtrip(
        &mut s,
        &RequestEnvelope::new(
            Command::DocPutIfMatch,
            wire::DocPutIfMatchPayload {
                collection: "users".into(),
                doc_id: b"u1".to_vec(),
                body: br#"{"n":2}"#.to_vec(),
                relaxed: false,
                if_match: rev,
                expires_at: 0,
            }
            .encode(),
        ),
    );
    assert_eq!(ok.status, Status::Ok);
    let new_rev = u64::from_be_bytes(ok.payload[..8].try_into().unwrap());
    assert!(new_rev > rev);

    let stale = roundtrip(
        &mut s,
        &RequestEnvelope::new(
            Command::DocPutIfMatch,
            wire::DocPutIfMatchPayload {
                collection: "users".into(),
                doc_id: b"u1".to_vec(),
                body: br#"{"n":3}"#.to_vec(),
                relaxed: false,
                if_match: rev,
                expires_at: 0,
            }
            .encode(),
        ),
    );
    assert_eq!(stale.status, Status::Conflict);

    let upd = roundtrip(
        &mut s,
        &RequestEnvelope::new(
            Command::DocUpdateIfMatch,
            wire::DocUpdateIfMatchPayload {
                collection: "users".into(),
                doc_id: b"u1".to_vec(),
                update: br#"{"$inc":{"n":1}}"#.to_vec(),
                relaxed: false,
                if_match: new_rev,
            }
            .encode(),
        ),
    );
    assert_eq!(upd.status, Status::Ok);

    let find = roundtrip(
        &mut s,
        &RequestEnvelope::new(
            Command::FindRev,
            wire::FindPayload {
                collection: "users".into(),
                filter: br#"{"_id":"u1"}"#.to_vec(),
                sort: vec![],
                projection: wire::WireProjection::None,
                skip: 0,
                limit: 10,
                cursor: vec![],
            }
            .encode(),
        ),
    );
    assert_eq!(find.status, Status::Ok);
    let (rows, _) = wire::decode_query_page_with_revision(&find.payload).unwrap();
    assert_eq!(rows.len(), 1);
    assert!(rows[0].revision.unwrap() > new_rev);

    *shutdown.lock().unwrap() = true;
    handle.join().unwrap();
}

#[test]
fn filtered_positional_set_over_wire() {
    let (addr, shutdown, handle) = spawn_ephemeral_server();
    let mut s = connect(addr);

    doc_put(
        &mut s,
        "orders",
        b"o1",
        r#"{"status":"open","items":[{"skuId":"A","qty":1},{"skuId":"B","qty":2}]}"#,
    );

    let res = update(
        &mut s,
        "orders",
        r#"{"_id":"o1"}"#,
        r#"{"$set":{"items.$[skuId=B].qty":9}}"#,
        false,
    );
    assert_eq!(res["matched"].as_u64().unwrap(), 1);
    assert_eq!(res["modified"].as_u64().unwrap(), 1);

    let docs = find(&mut s, "orders", r#"{"_id":"o1"}"#);
    assert_eq!(docs.len(), 1);
    assert_eq!(docs[0]["items"][1]["qty"], 9);
    assert_eq!(docs[0]["items"][0]["qty"], 1);

    // Zero matches → BadUpdate / client error status.
    let bad = roundtrip(
        &mut s,
        &RequestEnvelope::new(
            Command::Update,
            wire::UpdatePayload {
                collection: "orders".into(),
                filter: br#"{"_id":"o1"}"#.to_vec(),
                update: br#"{"$set":{"items.$[skuId=Z].qty":1}}"#.to_vec(),
                multi: false,
                relaxed: false,
                upsert: false,
                return_after: false,
            }
            .encode(),
        ),
    );
    assert_ne!(bad.status, Status::Ok);

    let get = roundtrip(
        &mut s,
        &RequestEnvelope::new(
            Command::DocGetRev,
            wire::encode_doc_get_rev("orders", b"o1"),
        ),
    );
    assert_eq!(get.status, Status::Ok);
    let (_body, rev) = wire::decode_doc_get_rev_response(&get.payload).unwrap();

    let upd = roundtrip(
        &mut s,
        &RequestEnvelope::new(
            Command::DocUpdateIfMatch,
            wire::DocUpdateIfMatchPayload {
                collection: "orders".into(),
                doc_id: b"o1".to_vec(),
                update: br#"{"$set":{"items.$[skuId=\"A\"].qty":3}}"#.to_vec(),
                relaxed: false,
                if_match: rev,
            }
            .encode(),
        ),
    );
    assert_eq!(upd.status, Status::Ok);

    let docs = find(&mut s, "orders", r#"{"_id":"o1"}"#);
    assert_eq!(docs[0]["items"][0]["qty"], 3);

    *shutdown.lock().unwrap() = true;
    handle.join().unwrap();
}

#[test]
fn directional_index_streams_desc_sort_over_wire() {
    let (addr, shutdown, handle) = spawn_ephemeral_server();
    let mut s = connect(addr);

    define_index_directed(
        &mut s,
        "events",
        "by_owner_ts",
        &["ownerId", "updatedAt"],
        &[true, false],
        0,
    );

    for (id, owner, ts) in [
        ("a", "u1", 1),
        ("b", "u1", 3),
        ("c", "u1", 2),
        ("d", "u2", 9),
    ] {
        doc_put(
            &mut s,
            "events",
            id.as_bytes(),
            &format!(r#"{{"ownerId":"{owner}","updatedAt":{ts}}}"#),
        );
    }

    let resp = roundtrip(
        &mut s,
        &RequestEnvelope::new(
            Command::Find,
            wire::FindPayload {
                collection: "events".into(),
                filter: br#"{"ownerId":"u1"}"#.to_vec(),
                sort: vec![("updatedAt".into(), false)],
                projection: wire::WireProjection::None,
                skip: 0,
                limit: 10,
                cursor: vec![],
            }
            .encode(),
        ),
    );
    assert_eq!(resp.status, Status::Ok, "Find failed: {:?}", resp);
    let (rows, _) = wire::decode_query_page(&resp.payload).unwrap();
    let ids: Vec<_> = rows
        .iter()
        .map(|r| String::from_utf8(r.doc_id.clone()).unwrap())
        .collect();
    assert_eq!(ids, vec!["b", "c", "a"]);

    *shutdown.lock().unwrap() = true;
    handle.join().unwrap();
}

#[test]
fn add_to_set_and_pull_over_wire_and_in_transaction() {
    let (addr, shutdown, handle) = spawn_ephemeral_server();
    let mut s = connect(addr);

    doc_put(
        &mut s,
        "conversations",
        b"c1",
        r#"{"title":"mix","track_ids":["t1"]}"#,
    );

    // 1. UpdateOne with $addToSet (duplicate + new).
    let upd_dup = roundtrip(
        &mut s,
        &RequestEnvelope::new(
            Command::Update,
            wire::UpdatePayload {
                collection: "conversations".into(),
                filter: br#"{"_id":"c1"}"#.to_vec(),
                update: br#"{"$addToSet":{"track_ids":"t1"}}"#.to_vec(),
                multi: false,
                relaxed: false,
                upsert: false,
                return_after: false,
            }
            .encode(),
        ),
    );
    assert_eq!(upd_dup.status, Status::Ok);

    let upd_new = roundtrip(
        &mut s,
        &RequestEnvelope::new(
            Command::Update,
            wire::UpdatePayload {
                collection: "conversations".into(),
                filter: br#"{"_id":"c1"}"#.to_vec(),
                update: br#"{"$addToSet":{"track_ids":"t2"}}"#.to_vec(),
                multi: false,
                relaxed: false,
                upsert: false,
                return_after: false,
            }
            .encode(),
        ),
    );
    assert_eq!(upd_new.status, Status::Ok);

    let docs = find(&mut s, "conversations", r#"{"_id":"c1"}"#);
    assert_eq!(docs[0]["track_ids"], serde_json::json!(["t1", "t2"]));

    // 2. DocUpdateIfMatch with $pull standalone.
    let get = roundtrip(
        &mut s,
        &RequestEnvelope::new(
            Command::DocGetRev,
            wire::encode_doc_get_rev("conversations", b"c1"),
        ),
    );
    assert_eq!(get.status, Status::Ok);
    let (_body, rev) = wire::decode_doc_get_rev_response(&get.payload).unwrap();

    let pull = roundtrip(
        &mut s,
        &RequestEnvelope::new(
            Command::DocUpdateIfMatch,
            wire::DocUpdateIfMatchPayload {
                collection: "conversations".into(),
                doc_id: b"c1".to_vec(),
                update: br#"{"$pull":{"track_ids":"t1"}}"#.to_vec(),
                relaxed: false,
                if_match: rev,
            }
            .encode(),
        ),
    );
    assert_eq!(pull.status, Status::Ok);
    let docs = find(&mut s, "conversations", r#"{"_id":"c1"}"#);
    assert_eq!(docs[0]["track_ids"], serde_json::json!(["t2"]));

    // 3. Inside a transaction: DocGetRev -> DocUpdateIfMatch ($addToSet + $pull) -> Commit.
    let begin = roundtrip(&mut s, &RequestEnvelope::new(Command::Begin, vec![]));
    assert_eq!(begin.status, Status::Ok);

    let tx_get = roundtrip(
        &mut s,
        &RequestEnvelope::new(
            Command::DocGetRev,
            wire::encode_doc_get_rev("conversations", b"c1"),
        ),
    );
    assert_eq!(tx_get.status, Status::Ok);
    let (_body, tx_rev) = wire::decode_doc_get_rev_response(&tx_get.payload).unwrap();

    let tx_add = roundtrip(
        &mut s,
        &RequestEnvelope::new(
            Command::DocUpdateIfMatch,
            wire::DocUpdateIfMatchPayload {
                collection: "conversations".into(),
                doc_id: b"c1".to_vec(),
                update: br#"{"$addToSet":{"track_ids":"t3"},"$pull":{"track_ids":"t2"}}"#.to_vec(),
                relaxed: false,
                if_match: tx_rev,
            }
            .encode(),
        ),
    );
    assert_eq!(tx_add.status, Status::Ok);

    let commit = roundtrip(&mut s, &RequestEnvelope::new(Command::Commit, vec![]));
    assert_eq!(commit.status, Status::Ok);

    let docs = find(&mut s, "conversations", r#"{"_id":"c1"}"#);
    assert_eq!(docs[0]["track_ids"], serde_json::json!(["t3"]));

    *shutdown.lock().unwrap() = true;
    handle.join().unwrap();
}

#[test]
fn aggregate_min_max_avg_over_wire() {
    let (addr, shutdown, handle) = spawn_ephemeral_server();
    let mut s = connect(addr);

    for (id, body) in [
        (
            "a1",
            r#"{"user":"u1","cv_score":80,"created_at":"2026-12-01"}"#,
        ),
        (
            "a2",
            r#"{"user":"u1","cv_score":90,"created_at":"2026-12-08"}"#,
        ),
        (
            "a3",
            r#"{"user":"u2","cv_score":null,"created_at":"2026-12-05"}"#,
        ),
    ] {
        doc_put(&mut s, "analyses", id.as_bytes(), body);
    }

    let rows = aggregate(
        &mut s,
        "analyses",
        r#"[{"$group":{"_id":"$user","min_score":{"$min":"$cv_score"},"max_score":{"$max":"$cv_score"},"avg_score":{"$avg":"$cv_score"},"latest":{"$max":"$created_at"}}}]"#,
    );
    assert_eq!(
        rows,
        vec![
            serde_json::json!({
                "_id": "u1",
                "min_score": 80,
                "max_score": 90,
                "avg_score": 85.0,
                "latest": "2026-12-08"
            }),
            serde_json::json!({
                "_id": "u2",
                "min_score": null,
                "max_score": null,
                "avg_score": null,
                "latest": "2026-12-05"
            })
        ]
    );

    *shutdown.lock().unwrap() = true;
    handle.join().unwrap();
}

#[test]
fn update_one_return_after_and_doc_put_if_absent_over_wire() {
    let (addr, shutdown, handle) = spawn_ephemeral_server();
    let mut s = connect(addr);

    // Standalone DocPut with if_absent=true inserts once, conflicts on second attempt.
    let insert_req = RequestEnvelope::new(
        Command::DocPut,
        wire::DocPutPayload {
            collection: "users".into(),
            doc_id: b"u1".to_vec(),
            body: br#"{"credits":5}"#.to_vec(),
            relaxed: false,
            expires_at: 0,
            if_absent: true,
        }
        .encode(),
    );
    assert_eq!(roundtrip(&mut s, &insert_req).status, Status::Ok);
    assert_eq!(roundtrip(&mut s, &insert_req).status, Status::Conflict);

    // UpdateOne with return_after=true returns post-update document atomically.
    let dec = roundtrip(
        &mut s,
        &RequestEnvelope::new(
            Command::Update,
            wire::UpdatePayload {
                collection: "users".into(),
                filter: br#"{"_id":"u1","credits":{"$gte":1}}"#.to_vec(),
                update: br#"{"$inc":{"credits":-1}}"#.to_vec(),
                multi: false,
                relaxed: false,
                upsert: false,
                return_after: true,
            }
            .encode(),
        ),
    );
    assert_eq!(dec.status, Status::Ok);
    let body: serde_json::Value = serde_json::from_slice(&dec.payload).unwrap();
    assert_eq!(body["matched"], 1);
    assert_eq!(body["modified"], 1);
    assert_eq!(body["document"]["_id"], "u1");
    assert_eq!(body["document"]["credits"], 4);

    // Non-matching UpdateOne with return_after=true omits "document".
    let miss = roundtrip(
        &mut s,
        &RequestEnvelope::new(
            Command::Update,
            wire::UpdatePayload {
                collection: "users".into(),
                filter: br#"{"_id":"u1","credits":{"$gte":100}}"#.to_vec(),
                update: br#"{"$inc":{"credits":-1}}"#.to_vec(),
                multi: false,
                relaxed: false,
                upsert: false,
                return_after: true,
            }
            .encode(),
        ),
    );
    assert_eq!(miss.status, Status::Ok);
    let miss_body: serde_json::Value = serde_json::from_slice(&miss.payload).unwrap();
    assert_eq!(miss_body["matched"], 0);
    assert!(miss_body.get("document").is_none());

    // Upsert with return_after=true returns inserted document.
    let ups = roundtrip(
        &mut s,
        &RequestEnvelope::new(
            Command::Update,
            wire::UpdatePayload {
                collection: "users".into(),
                filter: br#"{"_id":"u2"}"#.to_vec(),
                update: br#"{"$set":{"credits":10}}"#.to_vec(),
                multi: false,
                relaxed: false,
                upsert: true,
                return_after: true,
            }
            .encode(),
        ),
    );
    assert_eq!(ups.status, Status::Ok);
    let ups_body: serde_json::Value = serde_json::from_slice(&ups.payload).unwrap();
    assert_eq!(ups_body["upserted_id"], "u2");
    assert_eq!(ups_body["document"]["_id"], "u2");
    assert_eq!(ups_body["document"]["credits"], 10);

    *shutdown.lock().unwrap() = true;
    handle.join().unwrap();
}

#[test]
fn cross_feature_v15_integration() {
    let (addr, shutdown, handle) = spawn_ephemeral_server();
    let mut s = connect(addr);

    // 1. $addToSet + $pull combined with ReturnDocument: After on UpdateOne.
    doc_put(&mut s, "lists", b"l1", r#"{"tags":["a","b"]}"#);
    let add_res = roundtrip(
        &mut s,
        &RequestEnvelope::new(
            Command::Update,
            wire::UpdatePayload {
                collection: "lists".into(),
                filter: br#"{"_id":"l1"}"#.to_vec(),
                update: br#"{"$addToSet":{"tags":"c"},"$pull":{"tags":"a"}}"#.to_vec(),
                multi: false,
                relaxed: false,
                upsert: false,
                return_after: true,
            }
            .encode(),
        ),
    );
    assert_eq!(add_res.status, Status::Ok);
    let add_body: serde_json::Value = serde_json::from_slice(&add_res.payload).unwrap();
    assert_eq!(add_body["document"]["tags"], serde_json::json!(["b", "c"]));

    // 2. Partial unique index on inner collection + $lookup must NOT silently drop non-matching inner rows.
    doc_put(&mut s, "tracks", b"t1", r#"{"title":"Song"}"#);
    let idx_req = RequestEnvelope::new(
        Command::IndexDef,
        wire::IndexDefPayload {
            collection: "jobs".into(),
            index_name: "uniq_pending_track".into(),
            fields: vec!["track_id".into()],
            unique: true,
            expire_after_seconds: 0,
            directions: vec![true],
            partial_filter: br#"{"status":"pending"}"#.to_vec(),
        }
        .encode(),
    );
    assert_eq!(roundtrip(&mut s, &idx_req).status, Status::Ok);
    doc_put(
        &mut s,
        "jobs",
        b"j1",
        r#"{"track_id":"t1","status":"complete","score":80}"#,
    );
    doc_put(
        &mut s,
        "jobs",
        b"j2",
        r#"{"track_id":"t1","status":"complete","score":95}"#,
    );
    doc_put(
        &mut s,
        "jobs",
        b"j3",
        r#"{"track_id":"t1","status":"pending","score":10}"#,
    );

    let joined = aggregate(
        &mut s,
        "tracks",
        r#"[{"$lookup":{"from":"jobs","localField":"_id","foreignField":"track_id","as":"jobs","sort":{"score":-1},"limit":2}}]"#,
    );
    assert_eq!(joined.len(), 1);
    let jobs = joined[0]["jobs"].as_array().unwrap();
    // Must see the complete jobs (score 95 and 80), proving the partial index did not hide them.
    assert_eq!(jobs.len(), 2);
    assert_eq!(jobs[0]["score"], 95);
    assert_eq!(jobs[1]["score"], 80);

    // 3. $min / $max / $avg combined with $sort + $limit.
    let stats = aggregate(
        &mut s,
        "jobs",
        r#"[{"$group":{"_id":"$status","avg":{"$avg":"$score"},"min":{"$min":"$score"},"max":{"$max":"$score"}}},{"$sort":{"avg":-1}},{"$limit":1}]"#,
    );
    assert_eq!(
        stats,
        vec![serde_json::json!({
            "_id": "complete",
            "avg": 87.5,
            "min": 80,
            "max": 95
        })]
    );

    *shutdown.lock().unwrap() = true;
    handle.join().unwrap();
}
