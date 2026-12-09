//! Query planner: choose an access path from a filter and a collection's
//! indexes.
//!
//! The planner only affects **speed, never correctness**: every query
//! re-evaluates the full filter against the materialized document (the
//! "residual" check in [`crate::query::execute_find`]). An access path only
//! narrows the candidate set, so any chosen range is a safe *superset* of the
//! matching documents and a [`AccessPath::CollectionScan`] is always valid.
//!
//! Selection order:
//! 1. `_id` equality (string) -> [`AccessPath::ById`] (a direct doc-key get;
//!    `_id` behaves as a virtual always-present index).
//! 2. Otherwise, the index with the longest leading equality-prefix match
//!    (plus an optional range on the next field); ties resolve to the
//!    first-defined index.
//! 3. No usable index -> [`AccessPath::CollectionScan`].

use crate::catalog::{CollectionMeta, IndexMeta, PartialCond};
use crate::encoding;
use crate::error::{DocError, DocResult};
use crate::filter::{Atom, Filter};
use crate::keys;
use serde_json::Value;
use std::collections::HashMap;

/// The virtual field whose value is the document id (its storage key).
pub const ID_FIELD: &str = "_id";

/// A resolved access path. Index/by-id paths carry full key material so the
/// executor can scan or fetch directly.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AccessPath {
    /// Direct document-key lookup by id bytes.
    ById(Vec<u8>),
    /// Range scan over one index: `[lo, hi)` full index keys.
    IndexScan {
        lo: Vec<u8>,
        hi: Vec<u8>,
        /// Index field paths, in order — lets the executor decide whether the
        /// scan order already satisfies a requested sort (key-cursor mode).
        fields: Vec<String>,
        /// Per-field ascending flags matching `fields`.
        directions: Vec<bool>,
        /// Equality-prefix length used for this scan (sort matching may elide
        /// these leading fields).
        eq_prefix_len: usize,
    },
    /// Full scan over the collection's document range.
    CollectionScan,
}

/// Per-field constraints distilled from the top-level conjunction.
#[derive(Default)]
struct Constraint {
    eq: Option<Value>,
    lo: Option<Value>,
    hi: Option<Value>,
    /// True when the filter provably excludes `null` / missing for this field.
    not_null: bool,
}

impl Constraint {
    fn has_range(&self) -> bool {
        self.lo.is_some() || self.hi.is_some()
    }
}

fn is_scalar(v: &Value) -> bool {
    matches!(
        v,
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_)
    )
}

/// Collect equality/range constraints for fields ANDed at the top level.
fn collect_constraints(filter: &Filter) -> HashMap<String, Constraint> {
    let mut map: HashMap<String, Constraint> = HashMap::new();
    for fp in filter.top_level_fields() {
        let c = map.entry(fp.path.clone()).or_default();
        for atom in &fp.atoms {
            match atom {
                Atom::Eq(v) if is_scalar(v) => {
                    if !v.is_null() {
                        c.not_null = true;
                    }
                    c.eq = Some(v.clone());
                }
                Atom::Ne(Value::Null) => {
                    c.not_null = true;
                }
                Atom::Gt(v) if is_scalar(v) => {
                    // null is the minimum value in cross-type order, so > anything excludes null.
                    c.not_null = true;
                    c.lo = Some(v.clone());
                }
                Atom::Gte(v) if is_scalar(v) => {
                    if !v.is_null() {
                        c.not_null = true;
                    }
                    c.lo = Some(v.clone());
                }
                Atom::Lt(v) | Atom::Lte(v) if is_scalar(v) => c.hi = Some(v.clone()),
                _ => {}
            }
        }
    }
    map
}

/// Soundness gate for partial/sparse indexes: an index with a `partial_filter`
/// may only be used by the planner if the query's top-level conjunction
/// provably implies every condition in `partial_filter`.
fn partial_filter_implied(idx: &IndexMeta, constraints: &HashMap<String, Constraint>) -> bool {
    let Some(conds) = &idx.partial_filter else {
        return true;
    };
    conds.iter().all(|cond| match cond {
        PartialCond::Eq { field, value } => {
            let Some(eq) = constraints.get(field).and_then(|c| c.eq.as_ref()) else {
                return false;
            };
            let mut a = Vec::new();
            let mut b = Vec::new();
            encoding::encode_value(eq, &mut a);
            encoding::encode_value(value, &mut b);
            a == b
        }
        PartialCond::NotNull { field } => {
            constraints.get(field).is_some_and(|c| c.not_null)
        }
    })
}

/// Plan an access path for `filter` over `coll`'s indexes.
pub fn plan(filter: &Filter, prefix: &[u8], coll: &CollectionMeta) -> AccessPath {
    let constraints = collect_constraints(filter);

    // 1. `_id` equality fast path (string ids only).
    if let Some(c) = constraints.get(ID_FIELD) {
        if let Some(Value::String(s)) = &c.eq {
            return AccessPath::ById(s.as_bytes().to_vec());
        }
    }

    // 2. Best index by longest equality prefix, then by having a range.
    let mut best: Option<(usize, bool, &crate::catalog::IndexMeta)> = None;
    for idx in &coll.indexes {
        if !partial_filter_implied(idx, &constraints) {
            continue;
        }
        let mut eq_len = 0usize;
        while eq_len < idx.fields.len() {
            match constraints.get(&idx.fields[eq_len]) {
                Some(c) if c.eq.is_some() => eq_len += 1,
                _ => break,
            }
        }
        let has_range = idx
            .fields
            .get(eq_len)
            .and_then(|f| constraints.get(f))
            .map(Constraint::has_range)
            .unwrap_or(false);
        let usable = eq_len + has_range as usize;
        if usable == 0 {
            continue;
        }
        let better = match best {
            None => true,
            Some((be, br, _)) => (eq_len, has_range) > (be, br),
        };
        if better {
            best = Some((eq_len, has_range, idx));
        }
    }

    match best {
        Some((eq_len, _, idx)) => build_index_scan(prefix, coll.id, idx, eq_len, &constraints),
        None => AccessPath::CollectionScan,
    }
}

/// Value-independent: does `field` have a usable equality-probe index?
///
/// True for the virtual `_id` index, or any index whose **leading** field is
/// `field` (a compound index on `[field, …]` counts; one on `[other, field]`
/// does not). Used by `$lookup` strategy selection before any outer document
/// is examined.
pub fn has_equality_index(coll: &CollectionMeta, field: &str) -> bool {
    field == ID_FIELD || equality_index(coll, field).is_some()
}

fn equality_index<'a>(
    coll: &'a CollectionMeta,
    field: &str,
) -> Option<&'a crate::catalog::IndexMeta> {
    coll.indexes
        .iter()
        .find(|i| i.partial_filter.is_none() && i.fields.first().map(String::as_str) == Some(field))
}

/// Bind an equality probe `field == value` to an [`AccessPath`].
///
/// Unlike [`plan`], this NEVER falls back to a collection scan: without a
/// usable index the join would degenerate into a full-scan-per-outer-
/// document. Callers that want a hash join instead must consult
/// [`has_equality_index`] first and not call this. `value` must be scalar;
/// callers handle missing/non-scalar local values before probing (left-outer
/// empty array).
pub fn plan_equality(
    prefix: &[u8],
    coll: &CollectionMeta,
    field: &str,
    value: &Value,
) -> DocResult<AccessPath> {
    if field == ID_FIELD {
        if let Value::String(s) = value {
            return Ok(AccessPath::ById(s.as_bytes().to_vec()));
        }
        return Err(DocError::BadFilter(
            "lookup: '_id' join value must be a string".into(),
        ));
    }
    if !is_scalar(value) {
        return Err(DocError::BadFilter(
            "lookup: join value must be scalar".into(),
        ));
    }
    let Some(idx) = equality_index(coll, field) else {
        return Err(DocError::BadFilter(format!(
            "lookup: no index on '{field}' for collection '{}'; create an index with '{field}' as the leading field",
            coll.name
        )));
    };
    let mut constraints: HashMap<String, Constraint> = HashMap::new();
    constraints.insert(
        field.to_string(),
        Constraint {
            eq: Some(value.clone()),
            lo: None,
            hi: None,
            not_null: !value.is_null(),
        },
    );
    Ok(build_index_scan(prefix, coll.id, idx, 1, &constraints))
}

fn build_index_scan(
    prefix: &[u8],
    collection_id: u32,
    idx: &crate::catalog::IndexMeta,
    eq_len: usize,
    constraints: &HashMap<String, Constraint>,
) -> AccessPath {
    let iprefix = keys::index_prefix(prefix, collection_id, idx.id);
    let directions = idx.ascending();

    // base = iprefix + encode(eq values for the leading fields)
    let eq_vals: Vec<Value> = idx.fields[..eq_len]
        .iter()
        .map(|f| constraints[f].eq.clone().unwrap())
        .collect();
    let mut base = iprefix.clone();
    base.extend_from_slice(&encoding::encode_fields_with_directions(
        &eq_vals,
        &directions[..eq_len],
    ));

    let range = idx.fields.get(eq_len).and_then(|f| constraints.get(f));
    let field_asc = directions.get(eq_len).copied().unwrap_or(true);

    let (lo, hi) = match range {
        Some(c) if c.has_range() => {
            if field_asc {
                let mut lo = base.clone();
                if let Some(lv) = &c.lo {
                    encoding::encode_value(lv, &mut lo);
                }
                let hi = match &c.hi {
                    Some(hv) => {
                        let mut h = base.clone();
                        encoding::encode_value(hv, &mut h);
                        keys::prefix_upper_bound(&h)
                    }
                    None => keys::prefix_upper_bound(&base),
                };
                (lo, hi)
            } else {
                // DESC field: logical lower/upper bounds swap in byte space.
                let mut lo = base.clone();
                if let Some(hv) = &c.hi {
                    encoding::encode_value_desc(hv, &mut lo);
                }
                let hi = match &c.lo {
                    Some(lv) => {
                        let mut h = base.clone();
                        encoding::encode_value_desc(lv, &mut h);
                        keys::prefix_upper_bound(&h)
                    }
                    None => keys::prefix_upper_bound(&base),
                };
                (lo, hi)
            }
        }
        _ => (base.clone(), keys::prefix_upper_bound(&base)),
    };

    AccessPath::IndexScan {
        lo,
        hi,
        fields: idx.fields.clone(),
        directions,
        eq_prefix_len: eq_len,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::{CollectionMeta, IndexMeta};
    use serde_json::json;

    fn coll_with(indexes: Vec<IndexMeta>) -> CollectionMeta {
        CollectionMeta {
            id: 1,
            prefix: b"\x01".to_vec(),
            name: "users".into(),
            indexes,
            doc_count: 0,
        }
    }

    fn idx(id: u32, name: &str, fields: &[&str]) -> IndexMeta {
        IndexMeta {
            id,
            name: name.into(),
            fields: fields.iter().map(|s| s.to_string()).collect(),
            directions: vec![true; fields.len()],
            unique: false,
            expire_after_seconds: None,
            partial_filter: None,
            entry_count: 0,
        }
    }

    fn plan_for(v: serde_json::Value, coll: &CollectionMeta) -> AccessPath {
        plan(&Filter::parse(&v).unwrap(), b"\x01", coll)
    }

    #[test]
    fn id_equality_uses_by_id() {
        let coll = coll_with(vec![]);
        assert_eq!(
            plan_for(json!({"_id": "abc"}), &coll),
            AccessPath::ById(b"abc".to_vec())
        );
    }

    #[test]
    fn no_index_falls_back_to_scan() {
        let coll = coll_with(vec![]);
        assert_eq!(
            plan_for(json!({"name": "x"}), &coll),
            AccessPath::CollectionScan
        );
    }

    #[test]
    fn single_field_equality_uses_index() {
        let coll = coll_with(vec![idx(0, "by_age", &["age"])]);
        match plan_for(json!({"age": 30}), &coll) {
            AccessPath::IndexScan { lo, hi, fields, .. } => {
                assert!(lo < hi);
                assert_eq!(fields, vec!["age".to_string()]);
            }
            other => panic!("expected index scan, got {other:?}"),
        }
    }

    #[test]
    fn range_query_uses_index() {
        let coll = coll_with(vec![idx(0, "by_age", &["age"])]);
        match plan_for(json!({"age": {"$gte": 18, "$lt": 65}}), &coll) {
            AccessPath::IndexScan { lo, hi, .. } => assert!(lo < hi),
            other => panic!("expected index scan, got {other:?}"),
        }
    }

    #[test]
    fn compound_prefix_match_prefers_longer_equality() {
        let coll = coll_with(vec![
            idx(0, "by_city", &["city"]),
            idx(1, "by_city_age", &["city", "age"]),
        ]);
        // Both city and age constrained by equality -> the 2-field index wins.
        match plan_for(json!({"city": "NOLA", "age": 30}), &coll) {
            AccessPath::IndexScan { fields, .. } => {
                assert_eq!(fields, vec!["city".to_string(), "age".to_string()]);
            }
            other => panic!("expected index scan, got {other:?}"),
        }
    }

    #[test]
    fn index_not_leading_filter_falls_back() {
        // Index is on `age`, but the filter only constrains `name`.
        let coll = coll_with(vec![idx(0, "by_age", &["age"])]);
        assert_eq!(
            plan_for(json!({"name": "x"}), &coll),
            AccessPath::CollectionScan
        );
    }

    #[test]
    fn or_rooted_filter_falls_back() {
        let coll = coll_with(vec![idx(0, "by_age", &["age"])]);
        assert_eq!(
            plan_for(json!({"$or": [{"age": 1}, {"age": 2}]}), &coll),
            AccessPath::CollectionScan
        );
    }

    #[test]
    fn equality_index_resolution_is_value_independent() {
        let empty = coll_with(vec![]);
        assert!(has_equality_index(&empty, ID_FIELD));
        assert!(!has_equality_index(&empty, "age"));

        let leading = coll_with(vec![idx(0, "by_age", &["age"])]);
        assert!(has_equality_index(&leading, "age"));
        assert!(!has_equality_index(&leading, "name"));

        let compound = coll_with(vec![idx(0, "by_city_age", &["city", "age"])]);
        assert!(has_equality_index(&compound, "city"));
        assert!(!has_equality_index(&compound, "age"));
    }

    #[test]
    fn partial_index_requires_implied_predicate_and_skipped_by_lookup() {
        let mut partial_eq = idx(0, "uniq_pending", &["track_id"]);
        partial_eq.partial_filter =
            Some(crate::catalog::parse_partial_filter(br#"{"status":"pending"}"#).unwrap());

        let mut sparse = idx(1, "by_stripe", &["stripe_id"]);
        sparse.partial_filter =
            Some(crate::catalog::parse_partial_filter(br#"{"stripe_id":{"$ne":null}}"#).unwrap());

        let coll = coll_with(vec![partial_eq, sparse]);

        // Partial eq index: skipped when query does not constrain status == "pending".
        assert_eq!(
            plan_for(json!({"track_id": "t1"}), &coll),
            AccessPath::CollectionScan
        );
        assert_eq!(
            plan_for(json!({"track_id": "t1", "status": "complete"}), &coll),
            AccessPath::CollectionScan
        );
        // Used when query implies status == "pending".
        assert!(matches!(
            plan_for(json!({"track_id": "t1", "status": "pending"}), &coll),
            AccessPath::IndexScan { .. }
        ));

        // Sparse index: skipped when querying for null or $exists:true or <= bound.
        assert_eq!(
            plan_for(json!({"stripe_id": null}), &coll),
            AccessPath::CollectionScan
        );
        assert_eq!(
            plan_for(json!({"stripe_id": {"$lte": "cus_z"}}), &coll),
            AccessPath::CollectionScan
        );
        // Used when querying for non-null equality or > / >= non-null.
        assert!(matches!(
            plan_for(json!({"stripe_id": "cus_123"}), &coll),
            AccessPath::IndexScan { .. }
        ));
        assert!(matches!(
            plan_for(json!({"stripe_id": {"$gte": "cus_1"}}), &coll),
            AccessPath::IndexScan { .. }
        ));

        // $lookup equality_index skips partial/sparse indexes.
        assert!(!has_equality_index(&coll, "track_id"));
        assert!(!has_equality_index(&coll, "stripe_id"));
    }
}
