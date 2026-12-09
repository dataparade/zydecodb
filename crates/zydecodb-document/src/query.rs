//! Read paths: get-by-id and index-range scans.
//!
//! Both operate on an owned [`SnapshotHandle`], which the server captures while
//! briefly holding the engine lock and then iterates with the lock released —
//! so a long scan never blocks concurrent writers.
//!
//! Pagination is cursor-based: the opaque cursor carries the snapshot sequence
//! ceiling (8-byte prefix) plus the resume position (the last index key, or an
//! offset for buffered/sorted scans). The next page resumes strictly after the
//! cursor position AND re-pins the same sequence ceiling via
//! `Engine::snapshot_at`, so pagination is repeatable-read: later pages never
//! observe writes newer than the first page (see `snapshot_at` for the exact
//! retention guarantee).

use crate::catalog::{Catalog, CollectionMeta};
use crate::error::{DocError, DocResult};
use crate::filter::Filter;
use crate::planner::{self, AccessPath};
use crate::store::stored_to_json_vec;
use crate::{encoding, keys};
use serde_json::{Map, Value};
use std::cmp::Ordering;
use zydecodb_engine::SnapshotHandle;

/// Default upper bound on documents buffered for an in-memory sort (collection
/// scan or descending/non-index-ordered sort). Beyond this the query is
/// rejected so a single request cannot exhaust server memory; add an index or
/// a tighter filter to stay under it. The server passes its configured
/// `[security] max_sort_buffer` instead of this constant.
pub const MAX_SORT_BUFFER: usize = 100_000;

/// A resolved index-range scan, built under lock (catalog + key math), then
/// executed lock-free against a snapshot.
#[derive(Debug, Clone)]
pub struct ScanSpec {
    /// Inclusive lower bound (full index key, possibly a cursor successor).
    pub lo: Vec<u8>,
    /// Exclusive upper bound (full index key, or the index prefix upper bound).
    pub hi: Vec<u8>,
    /// Max rows to return for this page.
    pub limit: usize,
    /// `prefix | 'd' | collection_id`, used to rebuild doc keys for body fetch.
    pub doc_prefix: Vec<u8>,
    /// Whether to fetch and return document bodies (vs doc ids only).
    pub include_bodies: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueryRow {
    pub doc_id: Vec<u8>,
    pub body: Option<Vec<u8>>,
    /// Opaque document revision (`InternalKey.seq`) when requested.
    pub revision: Option<u64>,
}

#[derive(Debug, Clone)]
pub struct QueryPage {
    pub rows: Vec<QueryRow>,
    /// Opaque cursor for the next page, present only if more rows remain.
    pub next_cursor: Option<Vec<u8>>,
}

/// Point lookup by document id. Strips the `value_kind` byte from the body.
pub fn get_by_id(
    snap: &SnapshotHandle,
    catalog: &Catalog,
    prefix: &[u8],
    collection: &str,
    doc_id: &[u8],
) -> DocResult<Option<Vec<u8>>> {
    Ok(get_by_id_with_revision(snap, catalog, prefix, collection, doc_id)?.map(|(b, _)| b))
}

/// Point lookup returning `(json_body, opaque_revision)`.
pub fn get_by_id_with_revision(
    snap: &SnapshotHandle,
    catalog: &Catalog,
    prefix: &[u8],
    collection: &str,
    doc_id: &[u8],
) -> DocResult<Option<(Vec<u8>, u64)>> {
    let coll = catalog
        .collection(prefix, collection)
        .ok_or_else(|| DocError::CollectionNotFound(collection.to_string()))?;
    let dk = keys::doc_key(prefix, coll.id, doc_id);
    match snap.get_with_seq(&dk)? {
        Some((stored, rev)) => Ok(Some((stored_to_json_vec(&stored)?, rev))),
        None => Ok(None),
    }
}

/// Build a scan spec from the catalog and (optional) JSON-array bounds. Bounds
/// are JSON arrays of scalars matching the index field order, e.g. `[18]` or
/// `["alice", 7]`; absent bounds scan the whole index. A cursor (from a prior
/// page) overrides the lower bound.
#[allow(clippy::too_many_arguments)]
pub fn build_index_scan_spec(
    catalog: &Catalog,
    prefix: &[u8],
    collection: &str,
    index_name: &str,
    lo_json: Option<&[u8]>,
    hi_json: Option<&[u8]>,
    cursor: Option<&[u8]>,
    limit: usize,
    include_bodies: bool,
) -> DocResult<ScanSpec> {
    let coll = catalog
        .collection(prefix, collection)
        .ok_or_else(|| DocError::CollectionNotFound(collection.to_string()))?;
    let idx = coll
        .indexes
        .iter()
        .find(|i| i.name == index_name)
        .ok_or_else(|| DocError::IndexNotFound(index_name.to_string()))?;

    let iprefix = keys::index_prefix(prefix, coll.id, idx.id);

    let dirs = idx.ascending();
    let mut lo = iprefix.clone();
    if let Some(j) = lo_json {
        lo.extend_from_slice(&encode_bound_directed(j, &dirs)?);
    }
    // A cursor resumes strictly after the last row of the previous page. The
    // leading seq prefix is consumed by the caller (to re-pin the snapshot); the
    // body is the last index key.
    if let Some(c) = cursor {
        let (_seq, body) = split_cursor_seq(c)?;
        lo = body.to_vec();
        lo.push(0x00);
    }

    let hi = match hi_json {
        Some(j) => {
            let mut h = iprefix.clone();
            h.extend_from_slice(&encode_bound_directed(j, &dirs)?);
            h
        }
        None => keys::prefix_upper_bound(&iprefix),
    };

    Ok(ScanSpec {
        lo,
        hi,
        limit: limit.max(1),
        doc_prefix: keys::doc_prefix(prefix, coll.id),
        include_bodies,
    })
}

fn encode_bound_directed(json: &[u8], directions: &[bool]) -> DocResult<Vec<u8>> {
    let vals: Vec<Value> =
        serde_json::from_slice(json).map_err(|e| DocError::InvalidJson(e.to_string()))?;
    Ok(encoding::encode_fields_with_directions(&vals, directions))
}

/// Execute an index range scan against a snapshot, lock-free. Returns up to
/// `limit` rows and a cursor when more remain.
pub fn execute_index_scan(snap: &SnapshotHandle, spec: &ScanSpec) -> DocResult<QueryPage> {
    let mut rows: Vec<QueryRow> = Vec::new();
    let mut last_key: Option<Vec<u8>> = None;
    let mut next_cursor: Option<Vec<u8>> = None;

    let iter = snap.scan(spec.lo.clone(), spec.hi.clone())?;
    for item in iter {
        let (ikey, doc_id) = item?; // index entry value IS the doc id
        if rows.len() == spec.limit {
            // We already have a full page and at least one more row exists, so
            // hand back a cursor pointing at the last returned row (prefixed
            // with the snapshot seq so the next page re-pins this read view).
            next_cursor = last_key
                .as_ref()
                .map(|k| with_cursor_seq(snap.seq_upper(), k));
            break;
        }
        let body = if spec.include_bodies {
            let mut dk = spec.doc_prefix.clone();
            dk.extend_from_slice(&doc_id);
            match snap.get(&dk)? {
                Some(stored) => Some(stored_to_json_vec(&stored)?),
                None => None,
            }
        } else {
            None
        };
        rows.push(QueryRow {
            doc_id,
            body,
            revision: None,
        });
        last_key = Some(ikey);
    }

    Ok(QueryPage { rows, next_cursor })
}

/// Fill `revision` on each row from the current snapshot (used by FindRev).
pub fn attach_revisions(
    snap: &SnapshotHandle,
    prefix: &[u8],
    coll: &CollectionMeta,
    page: &mut QueryPage,
) -> DocResult<()> {
    let doc_prefix = keys::doc_prefix(prefix, coll.id);
    for row in &mut page.rows {
        let mut dk = doc_prefix.clone();
        dk.extend_from_slice(&row.doc_id);
        row.revision = snap.get_with_seq(&dk)?.map(|(_, rev)| rev);
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Filter-driven find: planner + residual evaluation + sort/skip/limit/projection
// ---------------------------------------------------------------------------

/// Field projection: include only the listed paths (plus `_id`) or exclude
/// them. Paths may be dotted (`"address.city"`).
#[derive(Debug, Clone, PartialEq)]
pub enum Projection {
    Include(Vec<String>),
    Exclude(Vec<String>),
}

/// A fully-specified find request, executed lock-free against a snapshot.
#[derive(Debug, Clone)]
pub struct FindSpec {
    pub filter: Filter,
    /// Sort keys applied after filtering: `(dotted_path, ascending)`.
    pub sort: Vec<(String, bool)>,
    pub projection: Option<Projection>,
    pub skip: usize,
    /// Page size (rows returned per call); must be >= 1.
    pub limit: usize,
    /// Opaque cursor from a prior page.
    pub cursor: Option<Vec<u8>>,
}

const CUR_KEY: u8 = 0x01;
const CUR_OFFSET: u8 = 0x02;

enum Cursor {
    Key(Vec<u8>),
    Offset(usize),
}

/// Every cursor is prefixed with the snapshot sequence ceiling it was created
/// against, so the next page re-pins the same read view via `snapshot_at`
/// (repeatable-read pagination). Splits that prefix off the cursor body.
fn split_cursor_seq(c: &[u8]) -> DocResult<(u64, &[u8])> {
    if c.len() < 8 {
        return Err(DocError::Protocol("malformed cursor".into()));
    }
    let mut b = [0u8; 8];
    b.copy_from_slice(&c[..8]);
    Ok((u64::from_be_bytes(b), &c[8..]))
}

fn with_cursor_seq(seq: u64, body: &[u8]) -> Vec<u8> {
    let mut c = Vec::with_capacity(8 + body.len());
    c.extend_from_slice(&seq.to_be_bytes());
    c.extend_from_slice(body);
    c
}

/// The snapshot sequence ceiling a prior page's cursor was pinned to, if the
/// cursor is well-formed. The server uses this to rebuild the same snapshot.
pub fn cursor_snapshot_seq(cursor: Option<&[u8]>) -> Option<u64> {
    cursor.and_then(|c| split_cursor_seq(c).ok().map(|(s, _)| s))
}

fn encode_key_cursor(seq: u64, k: &[u8]) -> Vec<u8> {
    let mut body = Vec::with_capacity(1 + k.len());
    body.push(CUR_KEY);
    body.extend_from_slice(k);
    with_cursor_seq(seq, &body)
}

fn encode_offset_cursor(seq: u64, off: usize) -> Vec<u8> {
    let mut body = Vec::with_capacity(9);
    body.push(CUR_OFFSET);
    body.extend_from_slice(&(off as u64).to_be_bytes());
    with_cursor_seq(seq, &body)
}

fn decode_cursor(c: &[u8]) -> DocResult<Cursor> {
    let (_seq, body) = split_cursor_seq(c)?;
    match body.first() {
        Some(&CUR_KEY) => Ok(Cursor::Key(body[1..].to_vec())),
        Some(&CUR_OFFSET) if body.len() == 9 => {
            let mut b = [0u8; 8];
            b.copy_from_slice(&body[1..]);
            Ok(Cursor::Offset(u64::from_be_bytes(b) as usize))
        }
        _ => Err(DocError::Protocol("malformed cursor".into())),
    }
}

/// How a requested sort relates to an index's physical order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SortIndexMatch {
    /// No sort, or sort matches index order (stream forward).
    Forward,
    /// Sort is the exact reverse of index order (stream reverse).
    Reverse,
}

/// Does the index's field/direction order already satisfy the requested sort
/// (so we can stream by key instead of buffering)?
///
/// `eq_prefix_len` is the planner equality prefix: those leading fields may be
/// omitted from `sort` (client only sorts the remaining suffix).
fn sort_matches_index(
    sort: &[(String, bool)],
    fields: &[String],
    directions: &[bool],
    eq_prefix_len: usize,
) -> Option<SortIndexMatch> {
    if sort.is_empty() {
        return Some(SortIndexMatch::Forward);
    }
    let dirs = if directions.is_empty() {
        vec![true; fields.len()]
    } else {
        directions.to_vec()
    };
    let physical: Vec<(String, bool)> = fields
        .iter()
        .zip(dirs.iter())
        .map(|(f, d)| (f.clone(), *d))
        .collect();

    let suffix = &physical[eq_prefix_len.min(physical.len())..];
    if sort_eq(sort, suffix) || sort_eq(sort, &physical) {
        return Some(SortIndexMatch::Forward);
    }
    let rev_suffix: Vec<(String, bool)> =
        suffix.iter().rev().map(|(f, a)| (f.clone(), !*a)).collect();
    let rev_full: Vec<(String, bool)> = physical
        .iter()
        .rev()
        .map(|(f, a)| (f.clone(), !*a))
        .collect();
    if sort_eq(sort, &rev_suffix) || sort_eq(sort, &rev_full) {
        return Some(SortIndexMatch::Reverse);
    }
    None
}

fn sort_eq(sort: &[(String, bool)], expected: &[(String, bool)]) -> bool {
    sort.len() == expected.len()
        && sort
            .iter()
            .zip(expected)
            .all(|((p, a), (f, ea))| p == f && a == ea)
}

/// Parse a stored body and make `_id` a virtual always-present field equal to
/// the document key, so filters/projections on `_id` work even when the body
/// (raw-wire writes) did not include it. A body that already has `_id` keeps
/// its value (the driver convention).
pub(crate) fn check_filter(stored: &[u8], filter: &crate::filter::Filter, doc_id: &[u8]) -> bool {
    // An empty (corrupt) body is evaluated as an empty ZDoc view: it has no
    // fields, so only a match-all filter selects it, and the row builder
    // then reports it as Corrupt instead of silently hiding it.
    let kind = stored.first().copied().unwrap_or(crate::store::VK_ZDOC);
    let payload = crate::store::strip_value_kind(stored);
    let temp_zdoc;
    let view = if kind == crate::store::VK_ZDOC {
        crate::binary::ValueView::new(payload)
    } else {
        let val: serde_json::Value =
            serde_json::from_slice(payload).unwrap_or(serde_json::Value::Null);
        temp_zdoc = crate::binary::ZDocBuilder::from_value(&val);
        crate::binary::ValueView::new(&temp_zdoc)
    };

    filter.matches(view, Some(doc_id))
}

/// Decode a stored body for a result row. A ZDoc body that does not decode is
/// corruption and surfaces as `Err(Corrupt)` naming the document; a legacy
/// raw-JSON body that fails to parse is skipped (`Ok(None)`), as before.
fn parse_doc(stored: &[u8], doc_id: &[u8]) -> DocResult<Option<serde_json::Value>> {
    let kind = crate::store::value_kind(stored)?;
    let payload = crate::store::strip_value_kind(stored);
    let mut v = if kind == crate::store::VK_ZDOC {
        crate::binary::ValueView::new(payload)
            .to_value()
            .map_err(|e| {
                DocError::Corrupt(format!("document {}: {e}", String::from_utf8_lossy(doc_id)))
            })?
    } else {
        match serde_json::from_slice(payload) {
            Ok(v) => v,
            Err(_) => return Ok(None),
        }
    };

    if let serde_json::Value::Object(map) = &mut v {
        map.entry(crate::planner::ID_FIELD.to_string())
            .or_insert_with(|| {
                serde_json::Value::String(String::from_utf8_lossy(doc_id).into_owned())
            });
    }
    Ok(Some(v))
}

fn make_row(doc_id: Vec<u8>, body: &Value, proj: &Option<Projection>) -> DocResult<QueryRow> {
    // No projection: serialize in place — avoid apply_projection's full clone.
    let bytes = if proj.is_none() {
        serde_json::to_vec(body).map_err(|e| DocError::InvalidJson(e.to_string()))?
    } else {
        let shaped = apply_projection(body, proj);
        serde_json::to_vec(&shaped).map_err(|e| DocError::InvalidJson(e.to_string()))?
    };
    Ok(QueryRow {
        doc_id,
        body: Some(bytes),
        revision: None,
    })
}

/// Build a result row from a stored body. No-projection path returns raw JSON
/// bytes when `_id` is already present (skips Value rebuild + re-serialize).
fn row_from_stored(
    doc_id: Vec<u8>,
    stored: &[u8],
    proj: &Option<Projection>,
) -> DocResult<Option<QueryRow>> {
    if proj.is_none() && !stored.is_empty() && stored[0] == crate::store::VK_RAW {
        let payload = crate::store::strip_value_kind(stored);
        // Cheap check: if the raw JSON already has `"_id"`, return the bytes.
        if raw_json_has_id(payload) {
            return Ok(Some(QueryRow {
                doc_id,
                body: Some(payload.to_vec()),
                revision: None,
            }));
        }
    }
    match parse_doc(stored, &doc_id)? {
        Some(v) => Ok(Some(make_row(doc_id, &v, proj)?)),
        None => Ok(None),
    }
}

/// True when `payload` is a JSON object with a top-level `_id` key.
/// Bounded byte scan only — no serde. Uncertain / nested-only → `false`
/// (caller re-adds `_id` on the slow path).
fn raw_json_has_id(payload: &[u8]) -> bool {
    let trim = trim_ascii(payload);
    if trim.is_empty() || trim[0] != b'{' {
        return false;
    }
    scan_top_level_has_key(&trim[1..], crate::planner::ID_FIELD.as_bytes())
}

/// Walk top-level object keys after the opening `{`. Returns true only when a
/// top-level key equals `want`. Nested objects/arrays are skipped; parse
/// failures return false.
fn scan_top_level_has_key(mut s: &[u8], want: &[u8]) -> bool {
    loop {
        s = skip_ws(s);
        if s.is_empty() {
            return false;
        }
        if s[0] == b'}' {
            return false;
        }
        if s[0] != b'"' {
            return false;
        }
        let Some((key, rest)) = scan_json_string(&s[1..]) else {
            return false;
        };
        s = skip_ws(rest);
        if s.first() != Some(&b':') {
            return false;
        }
        s = skip_ws(&s[1..]);
        if key == want {
            return true;
        }
        // Skip the value (any JSON token), then optional comma.
        let Some(rest) = skip_json_value(s) else {
            return false;
        };
        s = skip_ws(rest);
        if s.first() == Some(&b',') {
            s = &s[1..];
            continue;
        }
        // End of object or garbage — either way, key was not found.
        return false;
    }
}

fn skip_ws(s: &[u8]) -> &[u8] {
    let mut i = 0;
    while i < s.len() && s[i].is_ascii_whitespace() {
        i += 1;
    }
    &s[i..]
}

/// After opening `"`, return (unescaped key bytes as raw slice if no escapes,
/// or owned-compared via small decode) and rest after closing `"`.
/// For key matching we only need raw equality without escapes for `_id`; if the
/// key contains `\`, compare a decoded buffer.
fn scan_json_string(s: &[u8]) -> Option<(Vec<u8>, &[u8])> {
    let mut out = Vec::new();
    let mut i = 0;
    let mut escaped = false;
    while i < s.len() {
        let c = s[i];
        if escaped {
            match c {
                b'"' | b'\\' | b'/' => out.push(c),
                b'b' => out.push(0x08),
                b'f' => out.push(0x0c),
                b'n' => out.push(b'\n'),
                b'r' => out.push(b'\r'),
                b't' => out.push(b'\t'),
                b'u' => {
                    // Minimal \uXXXX — four hex digits.
                    if i + 4 >= s.len() {
                        return None;
                    }
                    let hex = std::str::from_utf8(&s[i + 1..i + 5]).ok()?;
                    let cp = u16::from_str_radix(hex, 16).ok()?;
                    out.extend(String::from_utf16_lossy(&[cp]).into_bytes());
                    i += 4;
                }
                _ => return None,
            }
            escaped = false;
            i += 1;
            continue;
        }
        match c {
            b'\\' => {
                escaped = true;
                i += 1;
            }
            b'"' => return Some((out, &s[i + 1..])),
            c if c < 0x20 => return None,
            c => {
                out.push(c);
                i += 1;
            }
        }
    }
    None
}

fn skip_json_value(s: &[u8]) -> Option<&[u8]> {
    let s = skip_ws(s);
    if s.is_empty() {
        return None;
    }
    match s[0] {
        b'"' => {
            let (_, rest) = scan_json_string(&s[1..])?;
            Some(rest)
        }
        b'{' | b'[' => skip_json_container(s),
        b't' => skip_literal(s, b"true"),
        b'f' => skip_literal(s, b"false"),
        b'n' => skip_literal(s, b"null"),
        b'-' | b'0'..=b'9' => {
            let mut i = 1;
            while i < s.len() && matches!(s[i], b'0'..=b'9' | b'.' | b'e' | b'E' | b'+' | b'-') {
                i += 1;
            }
            Some(&s[i..])
        }
        _ => None,
    }
}

fn skip_literal<'a>(s: &'a [u8], lit: &[u8]) -> Option<&'a [u8]> {
    if s.starts_with(lit) {
        Some(&s[lit.len()..])
    } else {
        None
    }
}

fn skip_json_container(s: &[u8]) -> Option<&[u8]> {
    let mut depth = 0i32;
    let mut i = 0;
    let mut in_str = false;
    let mut escaped = false;
    while i < s.len() {
        let c = s[i];
        if in_str {
            if escaped {
                escaped = false;
            } else if c == b'\\' {
                escaped = true;
            } else if c == b'"' {
                in_str = false;
            }
            i += 1;
            continue;
        }
        match c {
            b'"' => {
                in_str = true;
                i += 1;
            }
            b'{' | b'[' => {
                depth += 1;
                i += 1;
            }
            b'}' | b']' => {
                depth -= 1;
                i += 1;
                if depth == 0 {
                    return Some(&s[i..]);
                }
                if depth < 0 {
                    return None;
                }
            }
            _ => i += 1,
        }
    }
    None
}

fn trim_ascii(s: &[u8]) -> &[u8] {
    let mut a = 0;
    let mut b = s.len();
    while a < b && s[a].is_ascii_whitespace() {
        a += 1;
    }
    while b > a && s[b - 1].is_ascii_whitespace() {
        b -= 1;
    }
    &s[a..b]
}

/// Execute a filtered find. The planner narrows candidates; the FULL filter is
/// then re-evaluated against every materialized document (residual check), so
/// the result is correct regardless of which access path was chosen.
pub fn execute_find(
    snap: &SnapshotHandle,
    catalog: &Catalog,
    prefix: &[u8],
    collection: &str,
    spec: &FindSpec,
    max_sort_buffer: usize,
) -> DocResult<QueryPage> {
    let coll = catalog
        .collection(prefix, collection)
        .ok_or_else(|| DocError::CollectionNotFound(collection.to_string()))?;
    execute_find_coll(snap, prefix, coll, spec, max_sort_buffer)
}

/// Like [`execute_find`], but takes an already-resolved [`CollectionMeta`] so
/// callers can drop the catalog read lock before a long scan.
pub fn execute_find_coll(
    snap: &SnapshotHandle,
    prefix: &[u8],
    coll: &CollectionMeta,
    spec: &FindSpec,
    max_sort_buffer: usize,
) -> DocResult<QueryPage> {
    let path = planner::plan(&spec.filter, prefix, coll);
    let doc_prefix = keys::doc_prefix(prefix, coll.id);
    let limit = spec.limit.max(1);

    match &path {
        AccessPath::ById(id) => {
            let dk = keys::doc_key(prefix, coll.id, id);
            let mut rows = Vec::new();
            if let Some(stored) = snap.get(&dk)? {
                if check_filter(&stored, &spec.filter, id) && spec.skip == 0 {
                    if let Some(row) = row_from_stored(id.clone(), &stored, &spec.projection)? {
                        rows.push(row);
                    }
                }
            }
            Ok(QueryPage {
                rows,
                next_cursor: None,
            })
        }
        AccessPath::IndexScan {
            lo,
            hi,
            fields,
            directions,
            eq_prefix_len,
        } if spec.skip == 0
            && matches!(
                spec.cursor.as_deref().map(decode_cursor),
                None | Some(Ok(Cursor::Key(_)))
            ) =>
        {
            match sort_matches_index(&spec.sort, fields, directions, *eq_prefix_len) {
                Some(SortIndexMatch::Forward) => {
                    key_mode_page(snap, spec, &doc_prefix, lo, hi, limit, false)
                }
                Some(SortIndexMatch::Reverse) => {
                    key_mode_page(snap, spec, &doc_prefix, lo, hi, limit, true)
                }
                None => offset_mode_page(snap, spec, &path, &doc_prefix, limit, max_sort_buffer),
            }
        }
        _ => offset_mode_page(snap, spec, &path, &doc_prefix, limit, max_sort_buffer),
    }
}

/// Key-streaming pagination over an index range: resume strictly after (forward)
/// or before (reverse) the last returned row's index key. Used when the scan
/// order already satisfies the sort and no `skip` is requested.
fn key_mode_page(
    snap: &SnapshotHandle,
    spec: &FindSpec,
    doc_prefix: &[u8],
    lo: &[u8],
    hi: &[u8],
    limit: usize,
    reverse: bool,
) -> DocResult<QueryPage> {
    let (scan_lo, scan_hi) = match spec.cursor.as_deref() {
        Some(c) => match decode_cursor(c)? {
            Cursor::Key(k) => {
                if reverse {
                    // Resume strictly before the last key: scan `[lo, k)`.
                    (lo.to_vec(), k)
                } else {
                    let mut start = k;
                    start.push(0x00);
                    (start, hi.to_vec())
                }
            }
            Cursor::Offset(_) => return Err(DocError::Protocol("cursor mode changed".into())),
        },
        None => (lo.to_vec(), hi.to_vec()),
    };

    let mut rows = Vec::new();
    let mut next_cursor = None;
    let mut last_match_key: Option<Vec<u8>> = None;

    let iter = if reverse {
        snap.scan_rev(scan_lo, scan_hi)?
    } else {
        snap.scan(scan_lo, scan_hi)?
    };
    for item in iter {
        let (ikey, doc_id) = item?;
        let mut dk = doc_prefix.to_vec();
        dk.extend_from_slice(&doc_id);
        if let Some(stored) = snap.get(&dk)? {
            if check_filter(&stored, &spec.filter, &doc_id) {
                if rows.len() == limit {
                    next_cursor = last_match_key.map(|k| encode_key_cursor(snap.seq_upper(), &k));
                    break;
                }
                if let Some(row) = row_from_stored(doc_id, &stored, &spec.projection)? {
                    rows.push(row);
                    last_match_key = Some(ikey);
                }
            }
        }
    }

    Ok(QueryPage { rows, next_cursor })
}

/// Offset-based pagination. Without a sort the candidates are streamed and the
/// offset is skipped in source order; with a sort all matches are buffered
/// (bounded by [`MAX_SORT_BUFFER`]), sorted, then sliced.
fn offset_mode_page(
    snap: &SnapshotHandle,
    spec: &FindSpec,
    path: &AccessPath,
    doc_prefix: &[u8],
    limit: usize,
    max_sort_buffer: usize,
) -> DocResult<QueryPage> {
    let offset = match spec.cursor.as_deref() {
        Some(c) => match decode_cursor(c)? {
            Cursor::Offset(o) => o,
            Cursor::Key(_) => return Err(DocError::Protocol("cursor mode changed".into())),
        },
        None => spec.skip,
    };

    if spec.sort.is_empty() {
        stream_offset_page(snap, spec, path, doc_prefix, offset, limit)
    } else {
        buffered_sort_page(snap, spec, path, doc_prefix, offset, limit, max_sort_buffer)
    }
}

/// Counts observed while streaming a planned query.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MatchVisitStats {
    /// Candidate documents considered before residual filter evaluation.
    pub candidates: usize,
    /// Documents that passed the complete residual filter.
    pub matches: usize,
}

/// Visit every candidate document for `path`, counting each candidate before
/// applying the residual `filter`, then call `f(doc_id, body)` for each match
/// (return `false` to stop early). The visitor never buffers matches.
///
/// `max_candidates` bounds planner output rather than matches, so an
/// unselective indexed predicate cannot evade scan limits through a selective
/// residual predicate. `ById` counts one candidate only when the document
/// exists.
fn for_each_match_bounded<F: FnMut(Vec<u8>, &[u8]) -> DocResult<bool>>(
    snap: &SnapshotHandle,
    filter: &Filter,
    path: &AccessPath,
    doc_prefix: &[u8],
    prefix_len: usize,
    max_candidates: usize,
    mut f: F,
) -> DocResult<MatchVisitStats> {
    let mut stats = MatchVisitStats::default();
    let count_candidate = |stats: &mut MatchVisitStats| -> DocResult<()> {
        stats.candidates = stats
            .candidates
            .checked_add(1)
            .ok_or_else(|| DocError::BadFilter("query candidate count overflow".into()))?;
        if stats.candidates > max_candidates {
            return Err(DocError::BadFilter(format!(
                "query scan exceeds {max_candidates} candidate documents"
            )));
        }
        Ok(())
    };

    match path {
        AccessPath::ById(id) => {
            let mut dk = doc_prefix.to_vec();
            dk.extend_from_slice(id);
            if let Some(stored) = snap.get(&dk)? {
                count_candidate(&mut stats)?;
                if check_filter(&stored, filter, id) {
                    stats.matches += 1;
                    let _ = f(id.clone(), &stored)?;
                }
            }
        }
        AccessPath::IndexScan { lo, hi, .. } => {
            let iter = snap.scan(lo.clone(), hi.clone())?;
            for item in iter {
                let (_ikey, doc_id) = item?;
                count_candidate(&mut stats)?;
                let mut dk = doc_prefix.to_vec();
                dk.extend_from_slice(&doc_id);
                if let Some(stored) = snap.get(&dk)? {
                    if check_filter(&stored, filter, &doc_id) {
                        stats.matches += 1;
                        if !f(doc_id, &stored)? {
                            return Ok(stats);
                        }
                    }
                }
            }
        }
        AccessPath::CollectionScan => {
            let hi = keys::prefix_upper_bound(doc_prefix);
            let iter = snap.scan(doc_prefix.to_vec(), hi)?;
            for item in iter {
                let (doc_key, stored) = item?;
                count_candidate(&mut stats)?;
                let doc_id = keys::doc_id_from_doc_key(prefix_len, &doc_key);
                if check_filter(&stored, filter, &doc_id) {
                    stats.matches += 1;
                    if !f(doc_id, &stored)? {
                        return Ok(stats);
                    }
                }
            }
        }
    }
    Ok(stats)
}

fn for_each_match<F: FnMut(Vec<u8>, &[u8]) -> DocResult<bool>>(
    snap: &SnapshotHandle,
    filter: &Filter,
    path: &AccessPath,
    doc_prefix: &[u8],
    prefix_len: usize,
    f: F,
) -> DocResult<()> {
    for_each_match_bounded(snap, filter, path, doc_prefix, prefix_len, usize::MAX, f).map(|_| ())
}

/// `(planned path, doc_prefix, prefix_len)` for a collection + filter.
fn plan_scan(
    catalog: &Catalog,
    prefix: &[u8],
    collection: &str,
    filter: &Filter,
) -> DocResult<(AccessPath, Vec<u8>, usize)> {
    let coll = catalog
        .collection(prefix, collection)
        .ok_or_else(|| DocError::CollectionNotFound(collection.to_string()))?;
    let path = planner::plan(filter, prefix, coll);
    let doc_prefix = keys::doc_prefix(prefix, coll.id);
    Ok((path, doc_prefix, prefix.len()))
}

/// Stream matches for a planner-selected access path with a hard bound on
/// candidates examined before residual filtering, against caller-resolved
/// collection metadata so callers can release the catalog lock first.
pub(crate) fn visit_planned_matches_bounded_coll<F: FnMut(Vec<u8>, &[u8]) -> DocResult<bool>>(
    snap: &SnapshotHandle,
    prefix: &[u8],
    coll: &crate::catalog::CollectionMeta,
    filter: &Filter,
    max_candidates: usize,
    f: F,
) -> DocResult<MatchVisitStats> {
    let path = planner::plan(filter, prefix, coll);
    let doc_prefix = keys::doc_prefix(prefix, coll.id);
    for_each_match_bounded(
        snap,
        filter,
        &path,
        &doc_prefix,
        prefix.len(),
        max_candidates,
        f,
    )
}

/// Collect the ids of all documents matching `filter` (bounded by
/// [`MAX_SORT_BUFFER`]); used to select candidates for `update_many`/
/// `delete_many` from a lock-free snapshot before writing.
pub fn find_ids(
    snap: &SnapshotHandle,
    catalog: &Catalog,
    prefix: &[u8],
    collection: &str,
    filter: &Filter,
    cap: usize,
) -> DocResult<Vec<Vec<u8>>> {
    let (path, doc_prefix, prefix_len) = plan_scan(catalog, prefix, collection, filter)?;
    let mut ids = Vec::new();
    let mut overflow = false;
    for_each_match(
        snap,
        filter,
        &path,
        &doc_prefix,
        prefix_len,
        |doc_id, _v| {
            if ids.len() >= cap {
                overflow = true;
                return Ok(false);
            }
            ids.push(doc_id);
            Ok(true)
        },
    )?;
    if overflow {
        return Err(DocError::BadFilter(format!(
            "matched more than {cap} documents; narrow the filter"
        )));
    }
    Ok(ids)
}

/// Id of the first document matching `filter` (in access-path order), if any.
/// Used by `update_one`/`delete_one`.
pub fn find_first_id(
    snap: &SnapshotHandle,
    catalog: &Catalog,
    prefix: &[u8],
    collection: &str,
    filter: &Filter,
) -> DocResult<Option<Vec<u8>>> {
    let (path, doc_prefix, prefix_len) = plan_scan(catalog, prefix, collection, filter)?;
    let mut first = None;
    for_each_match(
        snap,
        filter,
        &path,
        &doc_prefix,
        prefix_len,
        |doc_id, _v| {
            first = Some(doc_id);
            Ok(false)
        },
    )?;
    Ok(first)
}

/// Count documents matching `filter` without materializing result bodies.
pub fn count(
    snap: &SnapshotHandle,
    catalog: &Catalog,
    prefix: &[u8],
    collection: &str,
    filter: &Filter,
) -> DocResult<u64> {
    let (path, doc_prefix, prefix_len) = plan_scan(catalog, prefix, collection, filter)?;
    let mut n: u64 = 0;
    for_each_match(snap, filter, &path, &doc_prefix, prefix_len, |_id, _v| {
        n += 1;
        Ok(true)
    })?;
    Ok(n)
}

/// Distinct scalar values of `field` across documents matching `filter`,
/// returned in index (encoding) order.
pub fn distinct(
    snap: &SnapshotHandle,
    catalog: &Catalog,
    prefix: &[u8],
    collection: &str,
    field: &str,
    filter: &Filter,
) -> DocResult<Vec<Value>> {
    let (path, doc_prefix, prefix_len) = plan_scan(catalog, prefix, collection, filter)?;
    let mut seen: Vec<Value> = Vec::new();
    for_each_match(
        snap,
        filter,
        &path,
        &doc_prefix,
        prefix_len,
        |doc_id, stored| {
            if let Some(v) = parse_doc(stored, &doc_id)? {
                let val = encoding::extract_path(&v, field);
                if seen
                    .binary_search_by(|probe| encoding::cmp_values(probe, &val))
                    .is_err()
                {
                    let pos = seen
                        .binary_search_by(|probe| encoding::cmp_values(probe, &val))
                        .unwrap_or_else(|e| e);
                    seen.insert(pos, val);
                }
            }
            Ok(true)
        },
    )?;
    Ok(seen)
}

fn stream_offset_page(
    snap: &SnapshotHandle,
    spec: &FindSpec,
    path: &AccessPath,
    doc_prefix: &[u8],
    offset: usize,
    limit: usize,
) -> DocResult<QueryPage> {
    let prefix_len = doc_prefix.len().saturating_sub(1 + 4);
    let mut rows: Vec<QueryRow> = Vec::new();
    let mut seen = 0usize;
    let mut has_more = false;

    for_each_match(
        snap,
        &spec.filter,
        path,
        doc_prefix,
        prefix_len,
        |doc_id, stored| {
            if seen < offset {
                seen += 1;
                return Ok(true);
            }
            if rows.len() == limit {
                has_more = true;
                return Ok(false);
            }
            if let Some(row) = row_from_stored(doc_id, stored, &spec.projection)? {
                rows.push(row);
            }
            Ok(true)
        },
    )?;

    let next_cursor = has_more.then(|| encode_offset_cursor(snap.seq_upper(), offset + limit));
    Ok(QueryPage { rows, next_cursor })
}

pub(crate) fn extract_sort_keys_from_view(
    view: crate::binary::ValueView<'_>,
    sort: &[(String, bool)],
) -> Vec<Vec<u8>> {
    let mut keys = Vec::with_capacity(sort.len());
    for (path, _) in sort {
        let mut out = Vec::new();
        let field = view.get_path(path);
        crate::encoding::encode_view(field.as_ref(), &mut out);
        keys.push(out);
    }
    keys
}

pub(crate) fn extract_sort_keys_from_value(
    doc: &Value,
    sort: &[(String, bool)],
) -> Vec<Vec<u8>> {
    let zdoc = crate::binary::ZDocBuilder::from_value(doc);
    extract_sort_keys_from_view(crate::binary::ValueView::new(&zdoc), sort)
}

pub(crate) fn extract_sort_keys(stored: &[u8], sort: &[(String, bool)]) -> Vec<Vec<u8>> {
    // An empty (corrupt) body sorts as all-null keys rather than panicking.
    let kind = stored.first().copied().unwrap_or(crate::store::VK_RAW);
    let payload = crate::store::strip_value_kind(stored);
    let temp_zdoc;
    let view = if kind == crate::store::VK_ZDOC {
        crate::binary::ValueView::new(payload)
    } else {
        let val: serde_json::Value =
            serde_json::from_slice(payload).unwrap_or(serde_json::Value::Null);
        temp_zdoc = crate::binary::ZDocBuilder::from_value(&val);
        crate::binary::ValueView::new(&temp_zdoc)
    };

    extract_sort_keys_from_view(view, sort)
}

fn buffered_sort_page(
    snap: &SnapshotHandle,
    spec: &FindSpec,
    path: &AccessPath,
    doc_prefix: &[u8],
    offset: usize,
    limit: usize,
    max_sort_buffer: usize,
) -> DocResult<QueryPage> {
    let prefix_len = doc_prefix.len().saturating_sub(1 + 4);
    // Buffer (id, sort_keys) only — page bodies are re-fetched from the same
    // pinned snapshot after sort + windowing.
    let mut all: Vec<(Vec<u8>, Vec<Vec<u8>>)> = Vec::new();
    let mut overflow = false;

    for_each_match(
        snap,
        &spec.filter,
        path,
        doc_prefix,
        prefix_len,
        |doc_id, stored| {
            if all.len() >= max_sort_buffer {
                overflow = true;
                return Ok(false);
            }
            let keys = extract_sort_keys(stored, &spec.sort);
            all.push((doc_id, keys));
            Ok(true)
        },
    )?;

    if overflow {
        return Err(DocError::BadFilter(format!(
            "sorted result exceeds {max_sort_buffer} documents; add an index or a tighter filter"
        )));
    }

    let sort = spec.sort.clone();
    all.sort_by(|a, b| compare_sort_keys(&a.1, &b.1, &sort));

    let total = all.len();
    let end = offset.saturating_add(limit).min(total);
    let slice_start = offset.min(total);
    let mut rows = Vec::with_capacity(end - slice_start);
    for (doc_id, _) in &all[slice_start..end] {
        let mut dk = doc_prefix.to_vec();
        dk.extend_from_slice(doc_id);
        if let Some(stored) = snap.get(&dk)? {
            if let Some(row) = row_from_stored(doc_id.clone(), &stored, &spec.projection)? {
                rows.push(row);
            }
        }
    }
    let next_cursor = (end < total).then(|| encode_offset_cursor(snap.seq_upper(), end));
    Ok(QueryPage { rows, next_cursor })
}

pub(crate) fn compare_sort_keys(a: &[Vec<u8>], b: &[Vec<u8>], sort: &[(String, bool)]) -> Ordering {
    for (i, (_, asc)) in sort.iter().enumerate() {
        let ord = a[i].cmp(&b[i]);
        let ord = if *asc { ord } else { ord.reverse() };
        if ord != Ordering::Equal {
            return ord;
        }
    }
    Ordering::Equal
}

// --- Projection ------------------------------------------------------------

pub(crate) fn apply_projection(body: &Value, proj: &Option<Projection>) -> Value {
    match proj {
        None => body.clone(),
        Some(Projection::Exclude(paths)) => {
            let mut out = body.clone();
            for p in paths {
                remove_path(&mut out, p);
            }
            out
        }
        Some(Projection::Include(paths)) => {
            let mut out = Value::Object(Map::new());
            // `_id` is included by default unless the caller used an exclude.
            copy_path(body, &mut out, planner::ID_FIELD);
            for p in paths {
                copy_path(body, &mut out, p);
            }
            out
        }
    }
}

fn remove_path(v: &mut Value, path: &str) {
    let segs: Vec<&str> = path.split('.').collect();
    let mut cur = v;
    for seg in &segs[..segs.len() - 1] {
        match cur {
            Value::Object(m) => match m.get_mut(*seg) {
                Some(next) => cur = next,
                None => return,
            },
            _ => return,
        }
    }
    if let Value::Object(m) = cur {
        m.remove(segs[segs.len() - 1]);
    }
}

fn copy_path(src: &Value, dst: &mut Value, path: &str) {
    let segs: Vec<&str> = path.split('.').collect();
    let mut s = src;
    for seg in &segs {
        match s {
            Value::Object(m) => match m.get(*seg) {
                Some(next) => s = next,
                None => return,
            },
            _ => return,
        }
    }
    let mut d = dst;
    for seg in &segs[..segs.len() - 1] {
        let map = match d {
            Value::Object(m) => m,
            _ => return,
        };
        d = map
            .entry((*seg).to_string())
            .or_insert_with(|| Value::Object(Map::new()));
    }
    if let Value::Object(m) = d {
        m.insert(segs[segs.len() - 1].to_string(), s.clone());
    }
}

#[cfg(test)]
mod raw_json_has_id_tests {
    use super::raw_json_has_id;

    #[test]
    fn detects_top_level_id() {
        assert!(raw_json_has_id(br#"{"_id":1}"#));
        assert!(raw_json_has_id(br#"{ "_id" : 1 }"#));
        assert!(raw_json_has_id(br#"{"a":1,"_id":"x"}"#));
    }

    #[test]
    fn ignores_nested_id() {
        assert!(!raw_json_has_id(br#"{"a":{"_id":1}}"#));
        assert!(!raw_json_has_id(br#"{"items":[{"_id":1}]}"#));
    }

    #[test]
    fn rejects_non_objects_and_garbage() {
        assert!(!raw_json_has_id(br#""_id""#));
        assert!(!raw_json_has_id(br#"[1,2]"#));
        assert!(!raw_json_has_id(br#"{"x":1}"#));
        assert!(!raw_json_has_id(b""));
        assert!(!raw_json_has_id(br#"{"_id"#)); // torn
    }

    #[test]
    fn handles_escaped_quotes_in_keys() {
        // Key is literally `_id` via escape — still matches.
        assert!(raw_json_has_id(br#"{"\u005fid":1}"#));
        // Nested string with `_id` text must not false-positive.
        assert!(!raw_json_has_id(br#"{"a":"\"_id\":1"}"#));
    }
}
