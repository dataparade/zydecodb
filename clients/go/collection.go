package zydecodb

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
)

// Document is a JSON document: a map keyed by field name. The "_id" field is
// the document's string primary key.
type Document = map[string]any

// Collection is the product surface: a collection of JSON
// documents over the binary client. Filters and updates use the familiar
// $-operators; the server plans the access path and re-checks the full filter.
type Collection struct {
	client *Client
	name   string
}

// Name returns the collection name.
func (c *Collection) Name() string { return c.name }

// IndexField is a dotted path plus ascending/descending direction for
// CreateIndexFields. Ascending defaults to true when using CreateIndex.
type IndexField struct {
	Path      string
	Ascending bool
}

// CreateIndex creates a secondary index over one or more dotted field paths
// (all ascending). It returns false if the index already existed.
// expireAfterSeconds marks a TTL index (field = unix millis); 0 means not TTL.
func (c *Collection) CreateIndex(ctx context.Context, fields []string, unique bool, expireAfterSeconds uint64) (bool, error) {
	specs := make([]IndexField, len(fields))
	for i, f := range fields {
		specs[i] = IndexField{Path: f, Ascending: true}
	}
	return c.CreateIndexFields(ctx, specs, unique, expireAfterSeconds)
}

// CreateIndexOptions configures optional index properties.
type CreateIndexOptions struct {
	Name               string
	Unique             bool
	Sparse             bool     // compiles to {"$ne": null} on every indexed field
	PartialFilter      Document // top-level scalar equality / {"$ne": null} conditions
	ExpireAfterSeconds uint64
}

// CreateIndexWithOptions creates a secondary index with per-field directions,
// optional uniqueness, sparse/partial filter, and TTL.
func (c *Collection) CreateIndexWithOptions(ctx context.Context, fields []IndexField, opts CreateIndexOptions) (bool, error) {
	paths := make([]string, len(fields))
	dirs := make([]bool, len(fields))
	parts := make([]string, len(fields))
	for i, f := range fields {
		paths[i] = f.Path
		dirs[i] = f.Ascending
		parts[i] = strings.ReplaceAll(f.Path, ".", "_")
	}
	name := opts.Name
	if name == "" {
		name = "by_" + strings.Join(parts, "_")
	}
	var partialBytes []byte
	if opts.Sparse || len(opts.PartialFilter) > 0 {
		pf := make(Document, len(opts.PartialFilter)+len(fields))
		if opts.Sparse {
			for _, f := range fields {
				pf[f.Path] = Document{"$ne": nil}
			}
		}
		for k, v := range opts.PartialFilter {
			pf[k] = v
		}
		b, err := json.Marshal(pf)
		if err != nil {
			return false, fmt.Errorf("zydecodb: marshal partial filter: %w", err)
		}
		partialBytes = b
	}
	return c.client.DefineIndexFull(ctx, c.name, name, paths, dirs, opts.Unique, true, opts.ExpireAfterSeconds, partialBytes)
}

// CreateIndexFields creates an index with per-field directions.
func (c *Collection) CreateIndexFields(ctx context.Context, fields []IndexField, unique bool, expireAfterSeconds uint64) (bool, error) {
	return c.CreateIndexWithOptions(ctx, fields, CreateIndexOptions{
		Unique:             unique,
		ExpireAfterSeconds: expireAfterSeconds,
	})
}

// InsertOne inserts a document, generating "_id" if absent, and returns the id.
// It returns an error (see IsConflict) if a unique index would be violated.
// expiresAt is absolute unix millis; 0 means never expires.
func (c *Collection) InsertOne(ctx context.Context, doc Document, relaxed bool, expiresAt uint64) (string, error) {
	id, _ := doc["_id"].(string)
	if id == "" {
		id = GenerateID()
	}
	cp := make(Document, len(doc)+1)
	for k, v := range doc {
		cp[k] = v
	}
	cp["_id"] = id
	body, err := json.Marshal(cp)
	if err != nil {
		return "", fmt.Errorf("zydecodb: marshal document: %w", err)
	}
	if _, err := c.client.PutDocument(ctx, c.name, id, body, relaxed, expiresAt); err != nil {
		return "", err
	}
	return id, nil
}

// InsertMany inserts each document in order, returning the assigned ids.
func (c *Collection) InsertMany(ctx context.Context, docs []Document) ([]string, error) {
	ids := make([]string, 0, len(docs))
	for _, d := range docs {
		id, err := c.InsertOne(ctx, d, false, 0)
		if err != nil {
			return ids, err
		}
		ids = append(ids, id)
	}
	return ids, nil
}

// ReplaceOne inserts or fully replaces the document at docID.
// expiresAt is absolute unix millis; 0 means never expires.
func (c *Collection) ReplaceOne(ctx context.Context, docID string, doc Document, relaxed bool, expiresAt uint64) (uint64, error) {
	cp := make(Document, len(doc)+1)
	for k, v := range doc {
		cp[k] = v
	}
	cp["_id"] = docID
	body, err := json.Marshal(cp)
	if err != nil {
		return 0, fmt.Errorf("zydecodb: marshal document: %w", err)
	}
	return c.client.PutDocument(ctx, c.name, docID, body, relaxed, expiresAt)
}

// ReplaceOneIfMatch replaces the document only when ifMatch equals the current
// revision. Stale or missing documents return a Conflict error. Returns the new
// revision. Against older servers this fails with ProtocolError rather than
// silently becoming an unconditional write.
func (c *Collection) ReplaceOneIfMatch(ctx context.Context, docID string, doc Document, relaxed bool, ifMatch, expiresAt uint64) (uint64, error) {
	cp := make(Document, len(doc)+1)
	for k, v := range doc {
		cp[k] = v
	}
	cp["_id"] = docID
	body, err := json.Marshal(cp)
	if err != nil {
		return 0, fmt.Errorf("zydecodb: marshal document: %w", err)
	}
	return c.client.PutDocumentIfMatch(ctx, c.name, docID, body, relaxed, ifMatch, expiresAt)
}

// UpdateByIDIfMatch applies a partial update to one document by id when ifMatch
// equals the current revision. Returns the new revision on success.
func (c *Collection) UpdateByIDIfMatch(ctx context.Context, docID string, update Document, relaxed bool, ifMatch uint64) (uint64, error) {
	ub, err := json.Marshal(update)
	if err != nil {
		return 0, fmt.Errorf("zydecodb: marshal update: %w", err)
	}
	return c.client.UpdateDocumentIfMatch(ctx, c.name, docID, ub, relaxed, ifMatch)
}

// InsertOneIfAbsent inserts doc at docID only if it does not already exist;
// returns Conflict otherwise. Accepts any JSON-marshalable struct or map.
func (c *Collection) InsertOneIfAbsent(ctx context.Context, docID string, doc any, relaxed bool, expiresAt uint64) (uint64, error) {
	body, err := marshalWithID(doc, docID)
	if err != nil {
		return 0, err
	}
	return c.client.PutDocumentIfAbsent(ctx, c.name, docID, body, relaxed, expiresAt)
}

// InsertStruct marshals a typed Go struct (or map) via encoding/json, injects
// a generated "_id" if missing, and inserts it with if_absent semantics.
func (c *Collection) InsertStruct(ctx context.Context, v any, relaxed bool, expiresAt uint64) (string, error) {
	raw, err := json.Marshal(v)
	if err != nil {
		return "", fmt.Errorf("zydecodb: marshal document: %w", err)
	}
	var m Document
	if err := json.Unmarshal(raw, &m); err != nil {
		return "", fmt.Errorf("zydecodb: document must marshal to a JSON object: %w", err)
	}
	id, _ := m["_id"].(string)
	if id == "" {
		id = GenerateID()
		m["_id"] = id
	}
	body, err := json.Marshal(m)
	if err != nil {
		return "", fmt.Errorf("zydecodb: marshal document: %w", err)
	}
	if _, err := c.client.PutDocumentIfAbsent(ctx, c.name, id, body, relaxed, expiresAt); err != nil {
		return "", err
	}
	return id, nil
}

func marshalWithID(doc any, docID string) ([]byte, error) {
	raw, err := json.Marshal(doc)
	if err != nil {
		return nil, fmt.Errorf("zydecodb: marshal document: %w", err)
	}
	var m Document
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil, fmt.Errorf("zydecodb: document must marshal to a JSON object: %w", err)
	}
	m["_id"] = docID
	body, err := json.Marshal(m)
	if err != nil {
		return nil, fmt.Errorf("zydecodb: marshal document: %w", err)
	}
	return body, nil
}

// UpdateResult summarizes an update operation.
type UpdateResult struct {
	Matched    int64    `json:"matched"`
	Modified   int64    `json:"modified"`
	UpsertedID string   `json:"upserted_id,omitempty"`
	Document   Document `json:"document,omitempty"`
}

func (c *Collection) update(ctx context.Context, filter, update Document, multi, relaxed, upsert, returnAfter bool) (UpdateResult, error) {
	var res UpdateResult
	fb, err := marshalFilter(filter)
	if err != nil {
		return res, err
	}
	ub, err := json.Marshal(update)
	if err != nil {
		return res, fmt.Errorf("zydecodb: marshal update: %w", err)
	}
	body, err := c.client.UpdateWithOptions(ctx, c.name, fb, ub, multi, relaxed, upsert, returnAfter)
	if err != nil {
		return res, err
	}
	if err := json.Unmarshal(body, &res); err != nil {
		return res, fmt.Errorf("zydecodb: decode update result: %w", err)
	}
	return res, nil
}

// UpdateOne applies update to the first matching document.
func (c *Collection) UpdateOne(ctx context.Context, filter, update Document, relaxed, upsert bool) (UpdateResult, error) {
	return c.update(ctx, filter, update, false, relaxed, upsert, false)
}

// UpdateOneReturnAfter applies update to the first matching document and
// returns the post-update document in UpdateResult.Document.
func (c *Collection) UpdateOneReturnAfter(ctx context.Context, filter, update Document, relaxed, upsert bool) (UpdateResult, error) {
	return c.update(ctx, filter, update, false, relaxed, upsert, true)
}

// UpdateMany applies update to all matching documents.
func (c *Collection) UpdateMany(ctx context.Context, filter, update Document, relaxed, upsert bool) (UpdateResult, error) {
	return c.update(ctx, filter, update, true, relaxed, upsert, false)
}

// DeleteOne deletes the first matching document and returns the deleted count.
func (c *Collection) DeleteOne(ctx context.Context, filter Document, relaxed bool) (int64, error) {
	fb, err := marshalFilter(filter)
	if err != nil {
		return 0, err
	}
	return c.client.DeleteByFilter(ctx, c.name, fb, false, relaxed)
}

// DeleteMany deletes all matching documents and returns the deleted count.
func (c *Collection) DeleteMany(ctx context.Context, filter Document, relaxed bool) (int64, error) {
	fb, err := marshalFilter(filter)
	if err != nil {
		return 0, err
	}
	return c.client.DeleteByFilter(ctx, c.name, fb, true, relaxed)
}

// QueryOptions tunes a Find at the collection level.
type QueryOptions struct {
	Sort     []SortKey
	Include  []string // include only these fields (mutually exclusive with Exclude)
	Exclude  []string // exclude these fields
	Skip     uint32
	Limit    uint32
	PageSize uint32
}

func (q QueryOptions) projection() (Projection, error) {
	if len(q.Include) > 0 && len(q.Exclude) > 0 {
		return Projection{}, fmt.Errorf("zydecodb: projection cannot mix include and exclude fields")
	}
	if len(q.Include) > 0 {
		return Projection{Mode: ProjInclude, Fields: q.Include}, nil
	}
	if len(q.Exclude) > 0 {
		return Projection{Mode: ProjExclude, Fields: q.Exclude}, nil
	}
	return Projection{Mode: ProjNone}, nil
}

// Find returns all matching documents, decoded as Documents.
func (c *Collection) Find(ctx context.Context, filter Document, opts QueryOptions) ([]Document, error) {
	fb, err := marshalFilter(filter)
	if err != nil {
		return nil, err
	}
	proj, err := opts.projection()
	if err != nil {
		return nil, err
	}
	bodies, err := c.client.Find(ctx, c.name, fb, FindOptions{
		Sort:       opts.Sort,
		Projection: proj,
		Skip:       opts.Skip,
		Limit:      opts.Limit,
		PageSize:   opts.PageSize,
	})
	if err != nil {
		return nil, err
	}
	out := make([]Document, 0, len(bodies))
	for _, b := range bodies {
		doc := Document{}
		if len(b) > 0 {
			if err := json.Unmarshal(b, &doc); err != nil {
				return nil, fmt.Errorf("zydecodb: decode document: %w", err)
			}
		}
		out = append(out, doc)
	}
	return out, nil
}

// FindOne returns the first matching document, or (nil, nil) if none match.
func (c *Collection) FindOne(ctx context.Context, filter Document, opts QueryOptions) (Document, error) {
	opts.Limit = 1
	docs, err := c.Find(ctx, filter, opts)
	if err != nil || len(docs) == 0 {
		return nil, err
	}
	return docs[0], nil
}

// Get fetches one document directly by id (fast path), or (nil, nil) if absent.
func (c *Collection) Get(ctx context.Context, docID string) (Document, error) {
	body, err := c.client.GetDocument(ctx, c.name, docID)
	if err != nil || body == nil {
		return nil, err
	}
	doc := Document{}
	if err := json.Unmarshal(body, &doc); err != nil {
		return nil, fmt.Errorf("zydecodb: decode document: %w", err)
	}
	return doc, nil
}

// GetInto fetches one document by id and unmarshals it into dst (pointer to a
// Go struct or map using standard encoding/json tags). Returns (false, nil) if absent.
func (c *Collection) GetInto(ctx context.Context, docID string, dst any) (bool, error) {
	body, err := c.client.GetDocument(ctx, c.name, docID)
	if err != nil || body == nil {
		return false, err
	}
	if err := json.Unmarshal(body, dst); err != nil {
		return false, fmt.Errorf("zydecodb: decode document: %w", err)
	}
	return true, nil
}

// FindOneInto finds the first matching document and unmarshals it into dst.
// Returns (false, nil) if no document matches.
func (c *Collection) FindOneInto(ctx context.Context, filter Document, opts QueryOptions, dst any) (bool, error) {
	fb, err := marshalFilter(filter)
	if err != nil {
		return false, err
	}
	proj, err := opts.projection()
	if err != nil {
		return false, err
	}
	bodies, err := c.client.Find(ctx, c.name, fb, FindOptions{
		Sort:       opts.Sort,
		Projection: proj,
		Skip:       opts.Skip,
		Limit:      1,
		PageSize:   1,
	})
	if err != nil || len(bodies) == 0 {
		return false, err
	}
	if err := json.Unmarshal(bodies[0], dst); err != nil {
		return false, fmt.Errorf("zydecodb: decode document: %w", err)
	}
	return true, nil
}

// Decode unmarshals a raw JSON document (such as from Tx.GetDocumentWithRevision)
// into dst using standard encoding/json tags.
func Decode(raw json.RawMessage, dst any) error {
	if err := json.Unmarshal(raw, dst); err != nil {
		return fmt.Errorf("zydecodb: decode document: %w", err)
	}
	return nil
}

// VersionedDocument is a document plus its opaque revision for optimistic concurrency.
type VersionedDocument struct {
	Doc      Document
	Revision uint64
}

// GetWithRevision fetches one document and its opaque revision, or (zero, nil) if absent.
func (c *Collection) GetWithRevision(ctx context.Context, docID string) (VersionedDocument, error) {
	var out VersionedDocument
	body, rev, err := c.client.GetDocumentWithRevision(ctx, c.name, docID)
	if err != nil || body == nil {
		return out, err
	}
	doc := Document{}
	if err := json.Unmarshal(body, &doc); err != nil {
		return out, fmt.Errorf("zydecodb: decode document: %w", err)
	}
	out.Doc = doc
	out.Revision = rev
	return out, nil
}

// FindWithRevision is like Find but each result includes its opaque revision.
func (c *Collection) FindWithRevision(ctx context.Context, filter Document, opts QueryOptions) ([]VersionedDocument, error) {
	fb, err := marshalFilter(filter)
	if err != nil {
		return nil, err
	}
	proj, err := opts.projection()
	if err != nil {
		return nil, err
	}
	rows, err := c.client.FindWithRevision(ctx, c.name, fb, FindOptions{
		Sort:       opts.Sort,
		Projection: proj,
		Skip:       opts.Skip,
		Limit:      opts.Limit,
		PageSize:   opts.PageSize,
	})
	if err != nil {
		return nil, err
	}
	out := make([]VersionedDocument, 0, len(rows))
	for _, r := range rows {
		doc := Document{}
		if len(r.Body) > 0 {
			if err := json.Unmarshal(r.Body, &doc); err != nil {
				return nil, fmt.Errorf("zydecodb: decode document: %w", err)
			}
		}
		out = append(out, VersionedDocument{Doc: doc, Revision: r.Revision})
	}
	return out, nil
}

// CountDocuments returns the number of documents matching filter (nil = all).
func (c *Collection) CountDocuments(ctx context.Context, filter Document) (int64, error) {
	fb, err := marshalFilter(filter)
	if err != nil {
		return 0, err
	}
	return c.client.Count(ctx, c.name, fb)
}

// Distinct returns the distinct values of field across matching documents.
func (c *Collection) Distinct(ctx context.Context, field string, filter Document) ([]any, error) {
	fb, err := marshalFilter(filter)
	if err != nil {
		return nil, err
	}
	return c.client.Distinct(ctx, c.name, field, fb)
}

// Aggregate runs a bounded aggregation pipeline and returns result documents.
func (c *Collection) Aggregate(ctx context.Context, pipeline []any) ([]Document, error) {
	pb, err := json.Marshal(pipeline)
	if err != nil {
		return nil, fmt.Errorf("zydecodb: encode pipeline: %w", err)
	}
	return c.client.Aggregate(ctx, c.name, pb)
}

// marshalFilter serializes a filter, treating a nil/empty filter as "match all"
// (empty bytes on the wire).
func marshalFilter(filter Document) ([]byte, error) {
	if len(filter) == 0 {
		return nil, nil
	}
	b, err := json.Marshal(filter)
	if err != nil {
		return nil, fmt.Errorf("zydecodb: marshal filter: %w", err)
	}
	return b, nil
}
