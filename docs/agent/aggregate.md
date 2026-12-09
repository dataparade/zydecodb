zydecodb-agent-docs: 1
zydecodb: 1.5.0
topic: aggregate
next: query, pitfalls

# Aggregation

Bounded, deterministic rollups plus one equality `$lookup`. **Not Mongo
aggregation.** `collection.aggregate(pipeline)` (Python / TypeScript) /
`Aggregate` (Go). Authenticated read. Illegal inside a transaction.

## Pipeline grammar (up to 8 stages)

Strict stage order (every stage at most once; at least one stage beyond a bare `$match`):

`[$match?]` -> `[$lookup?]` -> `[post-join $match?]` -> `[$group?]` -> `[$sort?]` -> `[$skip?]` -> `[$limit?]`

`$project` may appear once anywhere after `$lookup`/`$group` (applied in declared order). A `$match` directly after `$lookup` filters the JOINED documents (outer plus the `as` array).

## `$lookup` (equality left-outer)

Required keys: `from`, `localField`, `foreignField`, `as`.
Optional keys (applied to inner documents BEFORE attaching):
- `filter`: normal filter object
- `projection`: `{"field": 1}` (include) or `{"field": 0}` (exclude); strips large blobs before memory/hash accounting
- `sort`: `{"created_at": -1}` (1 = ASC, -1 = DESC, up to 64 fields)
- `limit`: positive integer (bounded by `max_matches_per_outer`)

No `pipeline:`, no `let:`. Same tenant, one snapshot.

```python
users.aggregate([
    {"$lookup": {
        "from": "orders", "localField": "_id", "foreignField": "user_id",
        "as": "orders", "filter": {"total": {"$gte": 10}},
        "projection": {"raw_json": 0}, "sort": {"created_at": -1}, "limit": 5,
    }},
    {"$match": {"orders": {"$ne": []}}},          # post-join: has children
    {"$group": {"_id": "$_id",
                "spend": {"$sum": "$orders.total"},
                "n": {"$size": "$orders"}}},
    {"$sort": {"spend": -1}},
    {"$limit": 20},
])
```

## Post-stages (`$project`, `$sort`, `$skip`, `$limit`)

- `$project`: top-level include (`1`/`true`) or exclude (`0`/`false`) map (no computed expressions; `_id: 0` allowed with includes)
- `$sort`: `{"field": 1 | -1}` bounded by `max_sort_buffer` and `max_memory_bytes`
- `$skip`: non-negative integer; `$limit`: positive integer

## `$group`

- `_id` is JSON `null` (one bucket) or `"$dotted.path"` (must resolve to a
  scalar or null; group-key paths do NOT walk arrays)
- Accumulators: `{"$sum":"$path"}`, `{"$size":"$path"}`, `{"$count":{}}`
- At most 16 accumulators
- `$sum` / `$size` paths walk into arrays at EVERY segment, including the
  last: `$sum` adds every numeric leaf reachable; `$size` adds the length
  of each array found at the path. Non-numeric / non-array / missing
  inputs contribute 0.

## Filter paths do NOT walk arrays (asymmetry)

Filters (`$match`, `$lookup filter`) keep the shipped `find` semantics: a
path matches the value AT that path. To test elements of a joined array,
use `$elemMatch` (`{"orders": {"$elemMatch": {"total": {"$gt": 500}}}}`),
`{"orders": []}` for "no children", `{"orders": {"$ne": []}}` for "at
least one". Accumulator paths are the ones that fan out over arrays.

## Rejected

`$unwind`, multi-`$lookup`, `pipeline:` / `let:` `$lookup`, `$facet`,
computed `$project` expressions, window functions, `$match` after `$group`,
stages out of order.

Hard ceilings: pipeline JSON ≤ 64 KiB; server `[aggregation]` caps scan /
groups / memory / matches-per-outer / hash bytes. If `$lookup` has no
usable inner index and the inner collection is too large, the server
errors — it will not nest a collection scan per outer row.
