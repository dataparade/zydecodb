//! Dispatch for the document commands (DocPut / DocDel / IndexDef / Query).
//!
//! Kept separate from [`crate::dispatch`] so the raw-KV `handle_request`
//! signature (and its tests) stay untouched. Writes and DDL run under the engine
//! lock for their whole operation; `Query` is two-phase: a snapshot is captured
//! under the lock, then iterated with the lock released so a long scan never
//! blocks concurrent writers.

use crate::commit::CommitCoordinator;
use crate::security::keys::KeyRole;
use crate::security::{SecurityRuntime, SessionState};
use crate::shared::{SharedCatalog, SharedEngine};
use zydecodb_document::aggregation::{
    execute_aggregation_coll, AggregationLimits, AggregationPipeline,
};
use zydecodb_document::catalog::Catalog;
use zydecodb_document::error::{DocError, DocResult};
use zydecodb_document::filter::Filter;
use zydecodb_document::query::{FindSpec, Projection};
use zydecodb_document::update::UpdateDoc;
use zydecodb_document::{query, store, update, wire};
use zydecodb_engine::engine::Engine;
use zydecodb_engine::errors::{EngineError, Status};
use zydecodb_engine::frame::{Command, RequestEnvelope, ResponseEnvelope};
use zydecodb_engine::keys::KS_USER;

/// Storage prefix (`KS_USER` + optional tenant) mirroring `dispatch::storage_key`,
/// but without a trailing client key — the document layer appends its own
/// record structure.
fn tenant_prefix(session: &SessionState, legacy_single_tenant: bool) -> Vec<u8> {
    let use_legacy = legacy_single_tenant && session.tenant == [0u8; 16];
    if use_legacy {
        vec![KS_USER]
    } else {
        let mut p = Vec::with_capacity(1 + 16);
        p.push(KS_USER);
        p.extend_from_slice(&session.tenant);
        p
    }
}

fn err_response(e: &DocError) -> ResponseEnvelope {
    ResponseEnvelope::error(e.status(), &e.to_string())
}

/// Apply write slowdown after the engine mutex is released.
fn apply_pending_slowdown(slowdown: std::time::Duration) {
    Engine::apply_write_slowdown(slowdown);
}

/// Catalog read lock, then engine write lock (lock order: catalog → engine).
fn with_catalog_engine_write<R>(
    engine: &SharedEngine,
    catalog: &SharedCatalog,
    f: impl FnOnce(&mut Catalog, &mut Engine) -> R,
) -> R {
    let (r, slowdown) = {
        // Write lock: mutating paths update catalog counters in the same
        // engine critical section as the data write.
        let mut cat = catalog.write().unwrap();
        let mut guard = engine.write();
        let r = f(&mut cat, &mut guard);
        let s = guard.take_write_slowdown();
        (r, s)
    };
    apply_pending_slowdown(slowdown);
    r
}

/// Implicit collection creation (DocPut / filter upsert). Catalog write lock
/// only when missing; durable catalog persist before ack.
fn ensure_collection_exists(
    engine: &SharedEngine,
    catalog: &SharedCatalog,
    commit: &CommitCoordinator,
    prefix: &[u8],
    collection: &str,
) -> DocResult<()> {
    let missing = {
        let cat = catalog.read().unwrap();
        cat.collection(prefix, collection).is_none()
    };
    if !missing {
        return Ok(());
    }
    let (ddl_seq, slowdown) = {
        let mut cat = catalog.write().unwrap();
        if cat.collection(prefix, collection).is_none() {
            let mut working = cat.clone();
            working.ensure_collection(prefix, collection);
            let mut guard = engine.write();
            working.persist(&mut guard)?;
            let seq = guard.last_buffered_seq();
            let s = guard.take_write_slowdown();
            drop(guard);
            *cat = working;
            (Some(seq), s)
        } else {
            (None, std::time::Duration::ZERO)
        }
    };
    apply_pending_slowdown(slowdown);
    if let Some(seq) = ddl_seq {
        commit.commit(seq, false).map_err(EngineError::from)?;
    }
    Ok(())
}

/// Capture a read snapshot for a paginated read. When the request carries a
/// cursor, re-pin the same sequence ceiling the first page used (repeatable-read
/// pagination) via `snapshot_at`; otherwise capture the latest committed state.
fn read_snapshot(engine: &SharedEngine, cursor: Option<&[u8]>) -> zydecodb_engine::SnapshotHandle {
    let guard = engine.read();
    match query::cursor_snapshot_seq(cursor) {
        Some(seq) => guard.snapshot_at(seq),
        None => guard.snapshot_owned(),
    }
}

/// Route one document command, applying the same auth/role/prefix-ACL checks as
/// the raw-KV path. The session is never mutated by document commands.
pub fn handle_document(
    engine: &SharedEngine,
    catalog: &SharedCatalog,
    commit: &CommitCoordinator,
    req: &RequestEnvelope,
    session: &SessionState,
    security: &SecurityRuntime,
) -> ResponseEnvelope {
    if security.require_auth && !session.authenticated {
        return ResponseEnvelope::error(Status::Unauthorized, "authentication required");
    }
    let is_write = matches!(
        req.command,
        Command::DocPut
            | Command::DocDel
            | Command::IndexDef
            | Command::Update
            | Command::Delete
            | Command::DocPutIfMatch
            | Command::DocUpdateIfMatch
    );
    if is_write && session.role == Some(KeyRole::ReadOnly) {
        return ResponseEnvelope::error(Status::Forbidden, "read-only key");
    }

    let collection = match collection_for_acl(req.command, &req.payload) {
        Ok(c) => c,
        Err(e) => return err_response(&e),
    };
    if let Some(resp) = crate::security::check_collection_prefix_acl(session, &collection) {
        return resp;
    }

    let prefix = tenant_prefix(session, security.legacy_single_tenant);
    let sort_cap = security.max_sort_buffer;
    let agg_limits = security.aggregation_limits;

    match req.command {
        Command::DocPut => doc_put(engine, catalog, commit, &prefix, &req.payload),
        Command::DocDel => doc_del(engine, catalog, commit, &prefix, &req.payload),
        Command::IndexDef => index_def(engine, catalog, commit, &prefix, &req.payload),
        Command::Query => query_cmd(engine, catalog, &prefix, &req.payload),
        Command::Find => result(find_cmd(engine, catalog, &prefix, &req.payload, sort_cap)),
        Command::Update => result(update_cmd(
            engine,
            catalog,
            commit,
            &prefix,
            &req.payload,
            sort_cap,
        )),
        Command::Delete => result(delete_cmd(
            engine,
            catalog,
            commit,
            &prefix,
            &req.payload,
            sort_cap,
        )),
        Command::Count => result(count_cmd(engine, catalog, &prefix, &req.payload)),
        Command::DocGetRev => doc_get_rev(engine, catalog, &prefix, &req.payload),
        Command::FindRev => result(find_rev_cmd(
            engine,
            catalog,
            &prefix,
            &req.payload,
            sort_cap,
        )),
        Command::DocPutIfMatch => doc_put_if_match(engine, catalog, commit, &prefix, &req.payload),
        Command::DocUpdateIfMatch => result(doc_update_if_match(
            engine,
            catalog,
            commit,
            &prefix,
            &req.payload,
        )),
        Command::Aggregate => result(aggregate_cmd(
            engine,
            catalog,
            &prefix,
            &req.payload,
            agg_limits,
        )),
        _ => ResponseEnvelope::error(Status::ProtocolError, "unimplemented"),
    }
}

/// Extract the target collection for prefix-ACL before the command runs.
fn collection_for_acl(cmd: Command, payload: &[u8]) -> DocResult<String> {
    match cmd {
        Command::DocPut => Ok(wire::DocPutPayload::decode(payload)?.collection),
        Command::DocDel => Ok(wire::DocDelPayload::decode(payload)?.collection),
        Command::IndexDef => Ok(wire::IndexDefPayload::decode(payload)?.collection),
        Command::Find | Command::FindRev => Ok(wire::FindPayload::decode(payload)?.collection),
        Command::Update => Ok(wire::UpdatePayload::decode(payload)?.collection),
        Command::Delete => Ok(wire::DeletePayload::decode(payload)?.collection),
        Command::DocPutIfMatch => Ok(wire::DocPutIfMatchPayload::decode(payload)?.collection),
        Command::DocUpdateIfMatch => Ok(wire::DocUpdateIfMatchPayload::decode(payload)?.collection),
        Command::Query | Command::DocGetRev => match wire::QueryPayload::decode(payload)? {
            wire::QueryPayload::ById { collection, .. }
            | wire::QueryPayload::IndexRange { collection, .. } => Ok(collection),
        },
        Command::Count => match wire::CountPayload::decode(payload)? {
            wire::CountPayload::Count { collection, .. }
            | wire::CountPayload::Distinct { collection, .. } => Ok(collection),
        },
        Command::Aggregate => Ok(wire::AggregatePayload::decode(payload)?.collection),
        _ => Err(DocError::Protocol("unimplemented document command".into())),
    }
}

/// Collapse a `DocResult<ResponseEnvelope>` into a response, mapping errors.
fn result(r: DocResult<ResponseEnvelope>) -> ResponseEnvelope {
    r.unwrap_or_else(|e| err_response(&e))
}

fn doc_put(
    engine: &SharedEngine,
    catalog: &SharedCatalog,
    commit: &CommitCoordinator,
    prefix: &[u8],
    payload: &[u8],
) -> ResponseEnvelope {
    let p = match wire::DocPutPayload::decode(payload) {
        Ok(p) => p,
        Err(e) => return err_response(&e),
    };

    // Parse incoming JSON and build ZDoc
    let json_val: serde_json::Value = match serde_json::from_slice(&p.body) {
        Ok(v) => v,
        Err(e) => return err_response(&DocError::InvalidJson(e.to_string())),
    };
    let zdoc_bytes = zydecodb_document::binary::ZDocBuilder::from_value(&json_val);

    if let Err(e) = ensure_collection_exists(engine, catalog, commit, prefix, &p.collection) {
        return err_response(&e);
    }

    let outcome = with_catalog_engine_write(engine, catalog, |cat, guard| {
        if p.if_absent
            && store::doc_revision(guard, cat, prefix, &p.collection, &p.doc_id)?.is_some()
        {
            return Err(DocError::DuplicateKey(format!(
                "document '{}' already exists in '{}'",
                String::from_utf8_lossy(&p.doc_id),
                p.collection
            )));
        }
        store::upsert_with_expiry(
            guard,
            cat,
            prefix,
            &p.collection,
            &p.doc_id,
            &zdoc_bytes,
            true,
            p.expires_at,
        )
    });
    match outcome {
        Ok(seq) => match commit.commit(seq, p.relaxed) {
            Ok(()) => ResponseEnvelope::ok(seq.to_be_bytes().to_vec()),
            Err(e) => e.to_response(),
        },
        Err(e) => err_response(&e),
    }
}

fn doc_put_if_match(
    engine: &SharedEngine,
    catalog: &SharedCatalog,
    commit: &CommitCoordinator,
    prefix: &[u8],
    payload: &[u8],
) -> ResponseEnvelope {
    let p = match wire::DocPutIfMatchPayload::decode(payload) {
        Ok(p) => p,
        Err(e) => return err_response(&e),
    };
    let json_val: serde_json::Value = match serde_json::from_slice(&p.body) {
        Ok(v) => v,
        Err(e) => return err_response(&DocError::InvalidJson(e.to_string())),
    };
    let zdoc_bytes = zydecodb_document::binary::ZDocBuilder::from_value(&json_val);

    let outcome = with_catalog_engine_write(engine, catalog, |cat, guard| {
        store::check_if_match(guard, cat, prefix, &p.collection, &p.doc_id, p.if_match)?;
        store::upsert_with_expiry(
            guard,
            cat,
            prefix,
            &p.collection,
            &p.doc_id,
            &zdoc_bytes,
            true,
            p.expires_at,
        )
    });
    match outcome {
        Ok(seq) => match commit.commit(seq, p.relaxed) {
            Ok(()) => ResponseEnvelope::ok(seq.to_be_bytes().to_vec()),
            Err(e) => e.to_response(),
        },
        Err(e) => err_response(&e),
    }
}

fn doc_update_if_match(
    engine: &SharedEngine,
    catalog: &SharedCatalog,
    commit: &CommitCoordinator,
    prefix: &[u8],
    payload: &[u8],
) -> DocResult<ResponseEnvelope> {
    let p = wire::DocUpdateIfMatchPayload::decode(payload)?;
    let upd = UpdateDoc::parse_bytes(&p.update)?;
    let outcome = with_catalog_engine_write(engine, catalog, |cat, guard| {
        update::apply_to_id_if_match(
            guard,
            cat,
            prefix,
            &p.collection,
            &p.doc_id,
            &upd,
            p.if_match,
        )
    });
    let seq = outcome?;
    commit.commit(seq, p.relaxed).map_err(EngineError::from)?;
    Ok(ResponseEnvelope::ok(seq.to_be_bytes().to_vec()))
}

fn doc_get_rev(
    engine: &SharedEngine,
    catalog: &SharedCatalog,
    prefix: &[u8],
    payload: &[u8],
) -> ResponseEnvelope {
    let (collection, doc_id) = match wire::decode_doc_get_rev(payload) {
        Ok(v) => v,
        Err(e) => return err_response(&e),
    };
    let snap = {
        let guard = engine.read();
        guard.snapshot_owned()
    };
    let cat = catalog.read().unwrap();
    match query::get_by_id_with_revision(&snap, &cat, prefix, &collection, &doc_id) {
        Ok(Some((body, rev))) => {
            ResponseEnvelope::ok(wire::encode_doc_get_rev_response(&body, rev))
        }
        Ok(None) => ResponseEnvelope::not_found(),
        Err(e) => err_response(&e),
    }
}

fn find_rev_cmd(
    engine: &SharedEngine,
    catalog: &SharedCatalog,
    prefix: &[u8],
    payload: &[u8],
    max_sort_buffer: usize,
) -> DocResult<ResponseEnvelope> {
    let p = wire::FindPayload::decode(payload)?;
    let projection = match p.projection {
        wire::WireProjection::None => None,
        wire::WireProjection::Include(f) => Some(Projection::Include(f)),
        wire::WireProjection::Exclude(f) => Some(Projection::Exclude(f)),
    };
    let spec = FindSpec {
        filter: Filter::parse_bytes(&p.filter)?,
        sort: p.sort,
        projection,
        skip: p.skip as usize,
        limit: (p.limit as usize).max(1),
        cursor: opt(&p.cursor).map(|c| c.to_vec()),
    };
    let snap = read_snapshot(engine, spec.cursor.as_deref());
    let coll = {
        let cat = catalog.read().unwrap();
        cat.collection(prefix, &p.collection).cloned()
    };
    let Some(coll) = coll else {
        return Err(DocError::CollectionNotFound(p.collection));
    };
    let mut page = query::execute_find_coll(&snap, prefix, &coll, &spec, max_sort_buffer)?;
    query::attach_revisions(&snap, prefix, &coll, &mut page)?;
    Ok(ResponseEnvelope::ok(wire::encode_query_page_with_revision(
        &page,
    )))
}

fn doc_del(
    engine: &SharedEngine,
    catalog: &SharedCatalog,
    commit: &CommitCoordinator,
    prefix: &[u8],
    payload: &[u8],
) -> ResponseEnvelope {
    let p = match wire::DocDelPayload::decode(payload) {
        Ok(p) => p,
        Err(e) => return err_response(&e),
    };
    let outcome = with_catalog_engine_write(engine, catalog, |cat, guard| {
        let r = store::delete(guard, cat, prefix, &p.collection, &p.doc_id);
        let seq = guard.last_buffered_seq();
        (r, seq)
    });
    match outcome.0 {
        Ok(deleted) => {
            // A delete-by-id is always durable-by-default (no relaxed flag on
            // DocDel); the seq it touched must reach disk before we ack.
            match commit.commit(outcome.1, false) {
                Ok(()) => ResponseEnvelope::ok(vec![if deleted { 1 } else { 0 }]),
                Err(e) => e.to_response(),
            }
        }
        Err(e) => err_response(&e),
    }
}

fn index_def(
    engine: &SharedEngine,
    catalog: &SharedCatalog,
    commit: &CommitCoordinator,
    prefix: &[u8],
    payload: &[u8],
) -> ResponseEnvelope {
    let p = match wire::IndexDefPayload::decode(payload) {
        Ok(p) => p,
        Err(e) => return err_response(&e),
    };
    // Hold the catalog write lock for the whole DDL (serializing concurrent
    // DDL), and the engine lock for the backfill + catalog commit. Same
    // catalog-before-engine order as the write path, so no deadlock.
    let (outcome, slowdown) = {
        let mut cat = catalog.write().unwrap();
        let mut guard = engine.write();
        let ttl = if p.expire_after_seconds == 0 {
            None
        } else {
            Some(p.expire_after_seconds)
        };
        let partial_filter = if p.partial_filter.is_empty() {
            Ok(None)
        } else {
            zydecodb_document::catalog::parse_partial_filter(&p.partial_filter).map(Some)
        };
        let r = match partial_filter {
            Ok(pf) => store::define_index_full(
                &mut guard,
                &mut cat,
                prefix,
                &p.collection,
                &p.index_name,
                p.fields,
                p.directions,
                p.unique,
                ttl,
                pf,
            ),
            Err(e) => Err(e),
        };
        let seq = guard.last_buffered_seq();
        let s = guard.take_write_slowdown();
        ((r, seq), s)
    };
    apply_pending_slowdown(slowdown);
    match outcome.0 {
        Ok(()) => {
            // DDL is always made durable before acknowledging.
            match commit.commit(outcome.1, false) {
                Ok(()) => ResponseEnvelope::ok(vec![]),
                Err(e) => e.to_response(),
            }
        }
        Err(e) => err_response(&e),
    }
}

fn query_cmd(
    engine: &SharedEngine,
    catalog: &SharedCatalog,
    prefix: &[u8],
    payload: &[u8],
) -> ResponseEnvelope {
    let q = match wire::QueryPayload::decode(payload) {
        Ok(q) => q,
        Err(e) => return err_response(&e),
    };
    match q {
        wire::QueryPayload::ById { collection, doc_id } => {
            // Phase 1: capture a snapshot under a shared read lock, then release.
            let snap = {
                let guard = engine.read();
                guard.snapshot_owned()
            };
            let cat = catalog.read().unwrap();
            match query::get_by_id(&snap, &cat, prefix, &collection, &doc_id) {
                Ok(Some(body)) => ResponseEnvelope::ok(body),
                Ok(None) => ResponseEnvelope::not_found(),
                Err(e) => err_response(&e),
            }
        }
        wire::QueryPayload::IndexRange {
            collection,
            index_name,
            lo,
            hi,
            cursor,
            limit,
            include_bodies,
        } => {
            // Phase 1: resolve the scan spec (catalog only) and capture a
            // snapshot (shared read lock held only for snapshot_owned).
            let spec = {
                let cat = catalog.read().unwrap();
                query::build_index_scan_spec(
                    &cat,
                    prefix,
                    &collection,
                    &index_name,
                    opt(&lo),
                    opt(&hi),
                    opt(&cursor),
                    limit as usize,
                    include_bodies,
                )
            };
            let spec = match spec {
                Ok(s) => s,
                Err(e) => return err_response(&e),
            };
            let snap = read_snapshot(engine, opt(&cursor));
            // Phase 2: scan with the engine lock released.
            match query::execute_index_scan(&snap, &spec) {
                Ok(page) => ResponseEnvelope::ok(wire::encode_query_page(&page)),
                Err(e) => err_response(&e),
            }
        }
    }
}

/// Filter-based find: plan + residual filter + sort/projection/paging. Like
/// `Query`, it is two-phase — snapshot captured under the lock, scanned with the
/// lock released.
fn find_cmd(
    engine: &SharedEngine,
    catalog: &SharedCatalog,
    prefix: &[u8],
    payload: &[u8],
    max_sort_buffer: usize,
) -> DocResult<ResponseEnvelope> {
    let p = wire::FindPayload::decode(payload)?;
    let projection = match p.projection {
        wire::WireProjection::None => None,
        wire::WireProjection::Include(f) => Some(Projection::Include(f)),
        wire::WireProjection::Exclude(f) => Some(Projection::Exclude(f)),
    };
    let spec = FindSpec {
        filter: Filter::parse_bytes(&p.filter)?,
        sort: p.sort,
        projection,
        skip: p.skip as usize,
        limit: (p.limit as usize).max(1),
        cursor: opt(&p.cursor).map(|c| c.to_vec()),
    };
    let snap = read_snapshot(engine, spec.cursor.as_deref());
    // Clone the small CollectionMeta under the catalog read lock so a long
    // find scan does not block DDL for its entire duration.
    let coll = {
        let cat = catalog.read().unwrap();
        cat.collection(prefix, &p.collection).cloned()
    };
    let Some(coll) = coll else {
        return Err(DocError::CollectionNotFound(p.collection));
    };
    let page = query::execute_find_coll(&snap, prefix, &coll, &spec, max_sort_buffer)?;
    Ok(ResponseEnvelope::ok(wire::encode_query_page(&page)))
}

/// Filter-based update. Phase 1 selects candidate ids from a lock-free
/// snapshot; phase 2 re-verifies the filter per document UNDER the engine
/// lock and applies one atomic batch per document (not globally atomic
/// across the set). The re-check makes a filtered update a per-document
/// compare-and-swap: `matched` reports only documents whose current body
/// still satisfied the filter at write time.
fn update_cmd(
    engine: &SharedEngine,
    catalog: &SharedCatalog,
    commit: &CommitCoordinator,
    prefix: &[u8],
    payload: &[u8],
    max_sort_buffer: usize,
) -> DocResult<ResponseEnvelope> {
    let p = wire::UpdatePayload::decode(payload)?;
    let filter = Filter::parse_bytes(&p.filter)?;
    let upd = UpdateDoc::parse_bytes(&p.update)?;
    if p.upsert {
        ensure_collection_exists(engine, catalog, commit, prefix, &p.collection)?;
    }

    let ids = select_candidates(
        engine,
        catalog,
        prefix,
        &p.collection,
        &filter,
        p.multi,
        max_sort_buffer,
    )?;
    let (outcome, seq) = with_catalog_engine_write(engine, catalog, |cat, guard| {
        let (modified, after_doc) = update::apply_to_ids_returning(
            guard,
            cat,
            prefix,
            &p.collection,
            &ids,
            &upd,
            Some(&filter),
            p.return_after,
        )?;
        if modified > 0 || !p.upsert {
            let seq = guard.last_buffered_seq();
            return Ok::<_, DocError>((
                UpdateWriteOutcome::Updated {
                    modified,
                    document: after_doc,
                },
                seq,
            ));
        }
        // Upsert path: still under the write lock — another writer may have
        // inserted a match between candidate selection and now.
        let snap = guard.snapshot_owned();
        if let Some(id) = query::find_first_id(&snap, cat, prefix, &p.collection, &filter)? {
            let (modified, after_doc) = update::apply_to_ids_returning(
                guard,
                cat,
                prefix,
                &p.collection,
                &[id],
                &upd,
                Some(&filter),
                p.return_after,
            )?;
            let seq = guard.last_buffered_seq();
            return Ok((
                UpdateWriteOutcome::Updated {
                    modified,
                    document: after_doc,
                },
                seq,
            ));
        }
        let (doc_id, body) = update::materialize_upsert(&filter, &upd)?;
        store::upsert_with_expiry(guard, cat, prefix, &p.collection, &doc_id, &body, true, 0)?;
        let seq = guard.last_buffered_seq();
        let upserted_id = String::from_utf8(doc_id)
            .map_err(|_| DocError::Protocol("upserted _id must be valid UTF-8".into()))?;
        let document = if p.return_after {
            let mut val = zydecodb_document::binary::ValueView::new(&body).to_value()?;
            if let serde_json::Value::Object(map) = &mut val {
                map.entry("_id".to_string())
                    .or_insert_with(|| serde_json::Value::String(upserted_id.clone()));
            }
            Some(val)
        } else {
            None
        };
        Ok((
            UpdateWriteOutcome::Upserted {
                upserted_id,
                document,
            },
            seq,
        ))
    })?;
    // One durability wait covers the whole (possibly atomic) write set above.
    commit.commit(seq, p.relaxed).map_err(EngineError::from)?;
    match outcome {
        UpdateWriteOutcome::Updated { modified, document } => {
            if let Some(doc) = document {
                Ok(ResponseEnvelope::ok(
                    serde_json::to_vec(&serde_json::json!({
                        "matched": modified,
                        "modified": modified,
                        "document": doc,
                    }))
                    .expect("update response is valid JSON"),
                ))
            } else {
                Ok(ResponseEnvelope::ok(
                    format!("{{\"matched\":{modified},\"modified\":{modified}}}").into_bytes(),
                ))
            }
        }
        UpdateWriteOutcome::Upserted {
            upserted_id,
            document,
        } => {
            let mut body = serde_json::json!({
                "matched": 0,
                "modified": 0,
                "upserted_id": upserted_id,
            });
            if let Some(doc) = document {
                body["document"] = doc;
            }
            Ok(ResponseEnvelope::ok(
                serde_json::to_vec(&body).expect("upsert response is valid JSON"),
            ))
        }
    }
}

enum UpdateWriteOutcome {
    Updated {
        modified: u64,
        document: Option<serde_json::Value>,
    },
    Upserted {
        upserted_id: String,
        document: Option<serde_json::Value>,
    },
}

/// Filter-based delete, same candidate-then-write shape as `update_cmd`.
fn delete_cmd(
    engine: &SharedEngine,
    catalog: &SharedCatalog,
    commit: &CommitCoordinator,
    prefix: &[u8],
    payload: &[u8],
    max_sort_buffer: usize,
) -> DocResult<ResponseEnvelope> {
    let p = wire::DeletePayload::decode(payload)?;
    let filter = Filter::parse_bytes(&p.filter)?;

    let ids = select_candidates(
        engine,
        catalog,
        prefix,
        &p.collection,
        &filter,
        p.multi,
        max_sort_buffer,
    )?;
    let (deleted, seq) = with_catalog_engine_write(engine, catalog, |cat, guard| {
        let deleted = store::delete_ids(guard, cat, prefix, &p.collection, &ids, Some(&filter))?;
        let seq = guard.last_buffered_seq();
        Ok::<_, DocError>((deleted, seq))
    })?;
    commit.commit(seq, p.relaxed).map_err(EngineError::from)?;
    Ok(ResponseEnvelope::ok(
        format!("{{\"deleted\":{deleted}}}").into_bytes(),
    ))
}

/// Select the document ids a filtered write applies to, from a lock-free
/// snapshot. `multi=false` selects at most the first match.
fn select_candidates(
    engine: &SharedEngine,
    catalog: &SharedCatalog,
    prefix: &[u8],
    collection: &str,
    filter: &Filter,
    multi: bool,
    max_sort_buffer: usize,
) -> DocResult<Vec<Vec<u8>>> {
    let snap = {
        let guard = engine.read();
        guard.snapshot_owned()
    };
    let cat = catalog.read().unwrap();
    if multi {
        query::find_ids(&snap, &cat, prefix, collection, filter, max_sort_buffer)
    } else {
        Ok(
            query::find_first_id(&snap, &cat, prefix, collection, filter)?
                .into_iter()
                .collect(),
        )
    }
}

/// Bounded aggregation (read-only, two-phase). Unavailable inside transactions
/// because Aggregate is intentionally omitted from `is_transaction_allowed`.
fn aggregate_cmd(
    engine: &SharedEngine,
    catalog: &SharedCatalog,
    prefix: &[u8],
    payload: &[u8],
    limits: AggregationLimits,
) -> DocResult<ResponseEnvelope> {
    let p = wire::AggregatePayload::decode(payload)?;
    let pipeline = AggregationPipeline::parse(&p.pipeline)?;
    let snap = {
        let guard = engine.read();
        guard.snapshot_owned()
    };
    // Clone the small CollectionMetas under the catalog read lock so a long
    // aggregation/join scan does not block DDL for its entire duration.
    let (outer, inner) = {
        let cat = catalog.read().unwrap();
        let outer = cat.collection(prefix, &p.collection).cloned();
        let inner = pipeline
            .lookup
            .as_ref()
            .map(|spec| cat.collection(prefix, &spec.from).cloned());
        (outer, inner)
    };
    let Some(outer) = outer else {
        return Err(DocError::CollectionNotFound(p.collection));
    };
    let inner = match inner {
        Some(Some(c)) => Some(c),
        Some(None) => {
            let spec = pipeline.lookup.as_ref().unwrap();
            return Err(DocError::CollectionNotFound(spec.from.clone()));
        }
        None => None,
    };
    let result =
        execute_aggregation_coll(&snap, prefix, &outer, inner.as_ref(), &pipeline, limits)?;
    let body = wire::encode_aggregate_response(&result.rows, limits.max_result_bytes)?;
    Ok(ResponseEnvelope::ok(body))
}

/// Filter-based count and distinct (read-only, two-phase).
fn count_cmd(
    engine: &SharedEngine,
    catalog: &SharedCatalog,
    prefix: &[u8],
    payload: &[u8],
) -> DocResult<ResponseEnvelope> {
    let p = wire::CountPayload::decode(payload)?;
    let snap = {
        let guard = engine.read();
        guard.snapshot_owned()
    };
    let cat = catalog.read().unwrap();
    match p {
        wire::CountPayload::Count { collection, filter } => {
            let filter = Filter::parse_bytes(&filter)?;
            let n = query::count(&snap, &cat, prefix, &collection, &filter)?;
            Ok(ResponseEnvelope::ok(n.to_string().into_bytes()))
        }
        wire::CountPayload::Distinct {
            collection,
            filter,
            field,
        } => {
            let filter = Filter::parse_bytes(&filter)?;
            let values = query::distinct(&snap, &cat, prefix, &collection, &field, &filter)?;
            let body = serde_json::to_vec(&serde_json::Value::Array(values))
                .map_err(|e| DocError::InvalidJson(e.to_string()))?;
            Ok(ResponseEnvelope::ok(body))
        }
    }
}

/// Treat an empty wire field as "absent".
fn opt(b: &[u8]) -> Option<&[u8]> {
    if b.is_empty() {
        None
    } else {
        Some(b)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::commit::DurabilityMode;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, RwLock};
    use std::thread;
    use std::time::{Duration, Instant};
    use zydecodb_engine::engine::{Engine, EngineConfig};

    fn rand_suffix() -> u64 {
        use std::time::{SystemTime, UNIX_EPOCH};
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos() as u64
    }

    /// A document-layer fixture with a seeded collection and a `Sync`-mode commit
    /// coordinator whose fsync thread is deliberately NOT spawned. With no
    /// coordinator running, a durable (`relaxed = false`) commit blocks forever in
    /// `await_durable`, while a `relaxed` commit must return immediately — which is
    /// exactly the contrast these tests assert.
    struct Fixture {
        engine: SharedEngine,
        catalog: SharedCatalog,
        commit: Arc<CommitCoordinator>,
        prefix: Vec<u8>,
    }

    fn fixture(seed_ids: &[&str]) -> Fixture {
        let dir = std::env::temp_dir().join(format!("zydeco-docrelax-{}", rand_suffix()));
        let engine = zydecodb_engine::engine_handle::EngineHandle::new(
            Engine::open(EngineConfig {
                data_dir: dir.join("data"),
                wal_dir: dir.join("wal"),
                ..Default::default()
            })
            .unwrap(),
        );
        let catalog = Arc::new(RwLock::new(Catalog::default()));
        let prefix = vec![KS_USER];
        catalog.write().unwrap().ensure_collection(&prefix, "c");
        // Seed documents directly through the store (buffered WAL append; no
        // commit wait needed — the data is visible from the memtable at once).
        {
            let mut cat = catalog.write().unwrap();
            let mut e = engine.write();
            for id in seed_ids {
                let body = format!("{{\"_id\":\"{id}\",\"n\":1}}");
                store::upsert(
                    &mut e,
                    &mut cat,
                    &prefix,
                    "c",
                    id.as_bytes(),
                    body.as_bytes(),
                    false,
                )
                .unwrap();
            }
        }
        let commit = CommitCoordinator::new(&engine, DurabilityMode::Sync);
        Fixture {
            engine,
            catalog,
            commit,
            prefix,
        }
    }

    fn update_payload(id: &str, relaxed: bool) -> Vec<u8> {
        wire::UpdatePayload {
            collection: "c".into(),
            filter: format!("{{\"_id\":\"{id}\"}}").into_bytes(),
            update: b"{\"$inc\":{\"n\":1}}".to_vec(),
            multi: false,
            relaxed,
            upsert: false,
            return_after: false,
        }
        .encode()
    }

    #[test]
    fn relaxed_update_acks_without_durability_wait() {
        let fx = fixture(&["d1", "d2"]);

        // A relaxed update returns promptly even though no fsync thread is running.
        let start = Instant::now();
        let resp = update_cmd(
            &fx.engine,
            &fx.catalog,
            &fx.commit,
            &fx.prefix,
            &update_payload("d1", true),
            query::MAX_SORT_BUFFER,
        )
        .unwrap();
        assert_eq!(resp.status, Status::Ok);
        assert!(
            start.elapsed() < Duration::from_millis(50),
            "relaxed update must not block on the fsync"
        );

        // A durable update on the same fixture must block: with no coordinator
        // thread, its `seq` is never fsynced, so it stays parked until stop().
        let done = Arc::new(AtomicBool::new(false));
        let (engine, catalog, commit, prefix, done2) = (
            Arc::clone(&fx.engine),
            Arc::clone(&fx.catalog),
            Arc::clone(&fx.commit),
            fx.prefix.clone(),
            Arc::clone(&done),
        );
        let h = thread::spawn(move || {
            let r = update_cmd(
                &engine,
                &catalog,
                &commit,
                &prefix,
                &update_payload("d2", false),
                query::MAX_SORT_BUFFER,
            );
            done2.store(true, Ordering::SeqCst);
            r.map(|resp| resp.status)
        });
        thread::sleep(Duration::from_millis(150));
        assert!(
            !done.load(Ordering::SeqCst),
            "durable update must block while no fsync thread is running"
        );

        // Stopping the coordinator releases the parked durable write with a
        // retryable EngineBusy — the write was never fsynced, so acknowledging
        // it would be a lie (F5). The error may surface as the response status
        // or as an Err; either way the wire-visible status is EngineBusy.
        fx.commit.stop();
        let status = h.join().unwrap().unwrap_or_else(|e| e.status());
        assert_eq!(status, Status::EngineBusy);
        assert!(done.load(Ordering::SeqCst));
    }

    #[test]
    fn relaxed_delete_acks_without_durability_wait() {
        let fx = fixture(&["d1"]);
        let payload = wire::DeletePayload {
            collection: "c".into(),
            filter: b"{\"_id\":\"d1\"}".to_vec(),
            multi: false,
            relaxed: true,
        }
        .encode();

        let start = Instant::now();
        let resp = delete_cmd(
            &fx.engine,
            &fx.catalog,
            &fx.commit,
            &fx.prefix,
            &payload,
            query::MAX_SORT_BUFFER,
        )
        .unwrap();
        assert_eq!(resp.status, Status::Ok);
        assert!(
            start.elapsed() < Duration::from_millis(50),
            "relaxed delete must not block on the fsync"
        );
        fx.commit.stop();
    }
}
