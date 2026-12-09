import type { Client, UpdateResult } from "./client.ts";
import { generateId } from "./client.ts";
import { ChangeStream } from "./watch.ts";
import { ZydecoError } from "./errors.ts";
import { Proj, type Projection, type SortKey } from "./protocol.ts";

/** A JSON document. The "_id" field is the document's string primary key. */
export type Document = Record<string, unknown>;

export interface QueryOptions {
  sort?: SortKey[];
  /** Include only these fields (mutually exclusive with `exclude`). */
  include?: string[];
  /** Exclude these fields. */
  exclude?: string[];
  skip?: number;
  limit?: number;
  pageSize?: number;
}

export interface CreateIndexOptions {
  unique?: boolean;
  name?: string;
  expireAfterSeconds?: number | bigint;
  sparse?: boolean;
  partialFilter?: Document;
}

export interface UpdateOneOptions {
  relaxed?: boolean;
  upsert?: boolean;
  returnAfter?: boolean;
}

const EMPTY = Buffer.alloc(0);

/**
 * The product surface: a collection of JSON documents over the
 * binary client. Filters and updates use the familiar $-operators; the server
 * plans the access path and re-checks the full filter.
 */
export class Collection {
  private readonly client: Client;
  readonly name: string;

  constructor(client: Client, name: string) {
    this.client = client;
    this.name = name;
  }

  /**
   * Create a secondary index over one or more dotted field paths. Returns false
   * if the index already existed.
   */
  /**
   * Create a secondary index. `fields` may be `string[]` (all ascending) or
   * `{ path: string; ascending?: boolean }[]` (`ascending` defaults true).
   * `expireAfterSeconds` marks a TTL index (field = unix millis); 0 = not TTL.
   */
  createIndex(
    fields: string[] | { path: string; ascending?: boolean }[],
    uniqueOrOpts: boolean | CreateIndexOptions = false,
    expireAfterSeconds: number | bigint = 0,
  ): Promise<boolean> {
    const paths: string[] = [];
    const directions: boolean[] = [];
    for (const f of fields) {
      if (typeof f === "string") {
        paths.push(f);
        directions.push(true);
      } else {
        paths.push(f.path);
        directions.push(f.ascending !== false);
      }
    }
    const opts: CreateIndexOptions =
      typeof uniqueOrOpts === "boolean"
        ? { unique: uniqueOrOpts, expireAfterSeconds }
        : uniqueOrOpts;
    const indexName =
      opts.name || "by_" + paths.map((p) => p.replaceAll(".", "_")).join("_");
    let partialBytes: Buffer | undefined;
    if (opts.sparse || opts.partialFilter) {
      const pf: Document = {};
      if (opts.sparse) {
        for (const p of paths) pf[p] = { $ne: null };
      }
      if (opts.partialFilter) {
        Object.assign(pf, opts.partialFilter);
      }
      partialBytes = jsonBytes(pf);
    }
    return this.client.defineIndex(
      this.name,
      indexName,
      paths,
      opts.unique ?? false,
      true,
      opts.expireAfterSeconds ?? 0,
      directions,
      partialBytes,
    );
  }

  /** Insert a document, generating "_id" if absent. Returns the id.
   * `expiresAt` is absolute unix millis; 0 means never expires.
   * When `ifAbsent` is true, fails with ConflictError if `_id` already exists. */
  async insertOne(
    document: Document,
    relaxed = false,
    expiresAt: number | bigint = 0,
    ifAbsent = false,
  ): Promise<string> {
    const id = typeof document._id === "string" && document._id ? document._id : generateId();
    const doc = { ...document, _id: id };
    await this.client.putDocument(this.name, id, jsonBytes(doc), relaxed, expiresAt, ifAbsent);
    return id;
  }

  async insertMany(documents: Document[]): Promise<string[]> {
    const ids: string[] = [];
    for (const d of documents) ids.push(await this.insertOne(d));
    return ids;
  }

  /** Insert or fully replace the document at docId.
   * `expiresAt` is absolute unix millis; 0 means never expires. */
  replaceOne(
    docId: string,
    document: Document,
    relaxed = false,
    expiresAt: number | bigint = 0,
  ): Promise<bigint> {
    const doc = { ...document, _id: docId };
    return this.client.putDocument(this.name, docId, jsonBytes(doc), relaxed, expiresAt);
  }

  /**
   * Replace only when `ifMatch` equals the current revision. Stale/missing →
   * Conflict. Against older servers this fails with ProtocolError rather than
   * becoming an unconditional write.
   */
  replaceOneIfMatch(
    docId: string,
    document: Document,
    ifMatch: bigint | number,
    relaxed = false,
    expiresAt: number | bigint = 0,
  ): Promise<bigint> {
    const doc = { ...document, _id: docId };
    return this.client.putDocumentIfMatch(
      this.name,
      docId,
      jsonBytes(doc),
      relaxed,
      ifMatch,
      expiresAt,
    );
  }

  /** Partial update by id when `ifMatch` equals the current revision. */
  updateByIdIfMatch(
    docId: string,
    update: Document,
    ifMatch: bigint | number,
    relaxed = false,
  ): Promise<bigint> {
    return this.client.updateDocumentIfMatch(
      this.name,
      docId,
      jsonBytes(update),
      relaxed,
      ifMatch,
    );
  }

  updateOne(
    filter: Document,
    update: Document,
    relaxedOrOpts: boolean | UpdateOneOptions = false,
    upsert = false,
  ): Promise<UpdateResult> {
    const opts: UpdateOneOptions =
      typeof relaxedOrOpts === "boolean"
        ? { relaxed: relaxedOrOpts, upsert }
        : relaxedOrOpts;
    return this.client.update(
      this.name,
      filterBytes(filter),
      jsonBytes(update),
      false,
      opts.relaxed ?? false,
      opts.upsert ?? false,
      opts.returnAfter ?? false,
    );
  }

  updateMany(
    filter: Document,
    update: Document,
    relaxed = false,
    upsert = false,
  ): Promise<UpdateResult> {
    return this.client.update(
      this.name,
      filterBytes(filter),
      jsonBytes(update),
      true,
      relaxed,
      upsert,
    );
  }

  deleteOne(filter: Document, relaxed = false): Promise<number> {
    return this.client.deleteByFilter(this.name, filterBytes(filter), false, relaxed);
  }

  deleteMany(filter: Document, relaxed = false): Promise<number> {
    return this.client.deleteByFilter(this.name, filterBytes(filter), true, relaxed);
  }

  /** Return all matching documents, decoded as objects. */
  async find(filter: Document | null, opts: QueryOptions = {}): Promise<Document[]> {
    const bodies = await this.client.find(this.name, filterBytes(filter), {
      sort: opts.sort,
      projection: projection(opts),
      skip: opts.skip,
      limit: opts.limit,
      pageSize: opts.pageSize,
    });
    return bodies.map((b) => (b.length ? (JSON.parse(b.toString("utf8")) as Document) : {}));
  }

  /** Return the first matching document, or null if none match. */
  async findOne(filter: Document | null, opts: QueryOptions = {}): Promise<Document | null> {
    const docs = await this.find(filter, { ...opts, limit: 1 });
    return docs.length ? docs[0]! : null;
  }

  /** Fetch one document directly by id (fast path), or null if absent. */
  async get(docId: string): Promise<Document | null> {
    const body = await this.client.getDocument(this.name, docId);
    return body === null ? null : (JSON.parse(body.toString("utf8")) as Document);
  }

  /** Fetch one document and its opaque revision, or null if absent. */
  async getWithRevision(
    docId: string,
  ): Promise<{ doc: Document; revision: bigint } | null> {
    const got = await this.client.getDocumentWithRevision(this.name, docId);
    if (got === null) return null;
    return {
      doc: JSON.parse(got.body.toString("utf8")) as Document,
      revision: got.revision,
    };
  }

  /** Like find, but each result includes its opaque revision. */
  async findWithRevision(
    filter: Document | null,
    opts: QueryOptions = {},
  ): Promise<{ doc: Document; revision: bigint }[]> {
    const rows = await this.client.findWithRevision(this.name, filterBytes(filter), {
      sort: opts.sort,
      projection: projection(opts),
      skip: opts.skip,
      limit: opts.limit,
      pageSize: opts.pageSize,
    });
    return rows.map((r) => ({
      doc: r.body.length ? (JSON.parse(r.body.toString("utf8")) as Document) : {},
      revision: r.revision,
    }));
  }

  countDocuments(filter: Document | null = null): Promise<number> {
    return this.client.count(this.name, filterBytes(filter));
  }

  distinct(field: string, filter: Document | null = null): Promise<unknown[]> {
    return this.client.distinct(this.name, field, filterBytes(filter));
  }

  /** Run a bounded aggregation pipeline and return result documents. */
  async aggregate(pipeline: unknown[]): Promise<Document[]> {
    const rows = await this.client.aggregate(this.name, jsonBytes(pipeline));
    return rows.map((b) => (b.length ? (JSON.parse(b.toString("utf8")) as Document) : {}));
  }

  /** Open a dedicated change stream on this collection. */
  watch(resumeToken?: Buffer, signal?: AbortSignal): ChangeStream {
    return this.client.watch(this.name, resumeToken, signal);
  }
}

function projection(opts: QueryOptions): Projection {
  if (opts.include?.length && opts.exclude?.length) {
    throw new ZydecoError("projection cannot mix include and exclude fields");
  }
  if (opts.include?.length) return { mode: Proj.Include, fields: opts.include };
  if (opts.exclude?.length) return { mode: Proj.Exclude, fields: opts.exclude };
  return { mode: Proj.None, fields: [] };
}

function jsonBytes(value: unknown): Buffer {
  return Buffer.from(JSON.stringify(value), "utf8");
}

/** A nil/empty filter is "match all" (empty bytes on the wire). */
function filterBytes(filter: Document | null): Buffer {
  if (!filter || Object.keys(filter).length === 0) return EMPTY;
  return jsonBytes(filter);
}
