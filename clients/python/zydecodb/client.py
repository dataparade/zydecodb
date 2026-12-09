"""The top-level client: pooled, retrying request execution plus the document API.

`Client` owns a `ConnectionPool` and is safe to share across threads. Transient
transport failures (and server `EngineBusy`) are retried with exponential
backoff for operations that are safe to repeat; non-idempotent operations
(operator updates, deletes) are never retried automatically.
"""

from __future__ import annotations

import json
import os
import random
import ssl
import time
from typing import Any, Iterator, List, Optional, Tuple, Union

from . import _protocol as proto
from .change_stream import ChangeStream
from .collection import Collection
from .errors import ConnectionError as ZConnectionError
from .errors import ConfigError, ServerBusyError, ZydecoError, from_status
from .pool import ConnectionPool
from .transaction import transaction as _transaction_cm

# True enables system-default TLS; pass an SSLContext for custom roots/SNI.
TlsOption = Union[bool, ssl.SSLContext]


def generate_id() -> str:
    """A time-ordered id (UUIDv7-style): 48-bit ms timestamp + 80 random bits,
    hex-encoded. Lexicographically sortable by creation time."""
    ts_ms = int(time.time() * 1000) & ((1 << 48) - 1)
    return ts_ms.to_bytes(6, "big").hex() + os.urandom(10).hex()


class Client:
    def __init__(
        self,
        host: str = "127.0.0.1",
        port: int = 9470,
        *,
        api_key: Optional[str] = None,
        timeout: float = 5.0,
        pool_size: int = 8,
        max_retries: int = 2,
        backoff_base: float = 0.05,
        backoff_cap: float = 2.0,
        tls: Optional[TlsOption] = None,
        watch_idle_timeout: float = 45.0,
    ):
        """
        `timeout` is the per-request socket timeout. `watch_idle_timeout` is
        the socket timeout of the dedicated connection behind `watch()`: how
        long a change stream may stay silent before the driver gives up. It
        must exceed the server's `change_streams.heartbeat_ms` (default 15s),
        otherwise an idle stream dies between heartbeats.
        """
        if watch_idle_timeout <= 0:
            raise ConfigError("watch_idle_timeout must be > 0")
        self._pool = ConnectionPool(
            host,
            port,
            api_key=api_key,
            timeout=timeout,
            max_size=pool_size,
            tls=tls,
        )
        self._max_retries = max(0, max_retries)
        self._backoff_base = backoff_base
        self._backoff_cap = backoff_cap
        self._watch_idle_timeout = watch_idle_timeout

    # --- lifecycle ---

    def close(self) -> None:
        self._pool.close()

    def __enter__(self) -> "Client":
        return self

    def __exit__(self, *_) -> None:
        self.close()

    def transaction(self):
        """Open a pinned-connection bounded transaction (context manager)."""
        return _transaction_cm(self)

    # --- core request execution ---

    def _backoff(self, attempt: int) -> float:
        # Full-jitter exponential backoff.
        ceiling = min(self._backoff_cap, self._backoff_base * (2 ** attempt))
        return random.uniform(0, ceiling)

    def _execute(
        self,
        command: int,
        payload: bytes,
        op: str,
        *,
        retryable: bool,
        not_found_none: bool = False,
    ) -> Optional[bytes]:
        last_exc: Optional[ZydecoError] = None
        for attempt in range(self._max_retries + 1):
            conn = self._pool.acquire()
            try:
                status, body = conn.request(command, payload)
            except ZConnectionError as exc:
                self._pool.discard(conn)
                last_exc = exc
                if retryable and attempt < self._max_retries:
                    time.sleep(self._backoff(attempt))
                    continue
                raise
            self._pool.release(conn)

            if status == proto.STATUS_OK:
                return body
            if not_found_none and status == proto.STATUS_NOT_FOUND:
                return None
            if (
                status == proto.STATUS_ENGINE_BUSY
                and retryable
                and attempt < self._max_retries
            ):
                last_exc = ServerBusyError(f"{op}: server busy", status=status)
                time.sleep(self._backoff(attempt))
                continue
            raise from_status(status, op, body)
        assert last_exc is not None
        raise last_exc

    # --- health / introspection ---

    def ping(self) -> None:
        self._execute(proto.CMD_PING, b"", "Ping", retryable=True)

    def stats(self) -> dict:
        body = self._execute(proto.CMD_STATS, b"", "Stats", retryable=True)
        return json.loads(body.decode("utf-8"))

    # --- raw key/value (idempotent set/get) ---

    def put(self, key: bytes, value: bytes, *, expires_at: int = 0) -> int:
        body = self._execute(
            proto.CMD_PUT,
            proto.encode_put(key, value, expires_at=expires_at),
            "Put",
            retryable=True,
        )
        return _u64(body, "Put")

    def get(self, key: bytes) -> Optional[bytes]:
        return self._execute(
            proto.CMD_GET,
            proto.encode_key(key),
            "Get",
            retryable=True,
            not_found_none=True,
        )

    def delete(self, key: bytes) -> bool:
        body = self._execute(
            proto.CMD_DEL, proto.encode_key(key), "Delete", retryable=False
        )
        return bool(body and body[0] != 0)

    # --- document layer (used by Collection) ---

    def define_index(
        self,
        collection: str,
        index: str,
        fields: List[str],
        *,
        unique: bool = False,
        if_not_exists: bool = True,
        expire_after_seconds: int = 0,
        directions: Optional[List[bool]] = None,
        partial_filter: Optional[Any] = None,
    ) -> bool:
        payload = proto.encode_index_def(
            collection,
            index,
            fields,
            unique=unique,
            expire_after_seconds=expire_after_seconds,
            directions=directions,
            partial_filter=partial_filter,
        )
        conn = self._pool.acquire()
        try:
            status, body = conn.request(proto.CMD_INDEX_DEF, payload)
        except ZConnectionError:
            self._pool.discard(conn)
            raise
        self._pool.release(conn)
        if if_not_exists and status == proto.STATUS_CONFLICT:
            return False
        if status != proto.STATUS_OK:
            raise from_status(status, "IndexDef", body)
        return True

    def put_document(
        self,
        collection: str,
        doc_id: str,
        document: Any,
        *,
        relaxed: bool = False,
        expires_at: int = 0,
        if_absent: bool = False,
    ) -> int:
        body = self._execute(
            proto.CMD_DOC_PUT,
            proto.encode_doc_put(
                collection,
                doc_id,
                document,
                relaxed=relaxed,
                expires_at=expires_at,
                if_absent=if_absent,
            ),
            "DocPut",
            retryable=not if_absent,
        )
        return _u64(body, "DocPut")

    def delete_document(self, collection: str, doc_id: str) -> bool:
        body = self._execute(
            proto.CMD_DOC_DEL,
            proto.encode_doc_del(collection, doc_id),
            "DocDel",
            retryable=False,
        )
        return bool(body and body[0] != 0)

    def get_document(self, collection: str, doc_id: str) -> Optional[Any]:
        body = self._execute(
            proto.CMD_QUERY,
            proto.encode_query_by_id(collection, doc_id),
            "Query",
            retryable=True,
            not_found_none=True,
        )
        return None if body is None else json.loads(body.decode("utf-8"))

    def get_document_with_revision(
        self, collection: str, doc_id: str
    ) -> Optional[Tuple[Any, int]]:
        """Return ``(document, revision)`` or ``None`` if absent."""
        body = self._execute(
            proto.CMD_DOC_GET_REV,
            proto.encode_query_by_id(collection, doc_id),
            "DocGetRev",
            retryable=True,
            not_found_none=True,
        )
        if body is None:
            return None
        raw, revision = proto.decode_doc_get_rev_response(body)
        return json.loads(raw.decode("utf-8")), revision

    def put_document_if_match(
        self,
        collection: str,
        doc_id: str,
        document: Any,
        *,
        if_match: int,
        relaxed: bool = False,
        expires_at: int = 0,
    ) -> int:
        body = self._execute(
            proto.CMD_DOC_PUT_IF_MATCH,
            proto.encode_doc_put_if_match(
                collection,
                doc_id,
                document,
                relaxed=relaxed,
                if_match=if_match,
                expires_at=expires_at,
            ),
            "DocPutIfMatch",
            retryable=False,
        )
        return _u64(body, "DocPutIfMatch")

    def update_document_if_match(
        self,
        collection: str,
        doc_id: str,
        update_doc: dict,
        *,
        if_match: int,
        relaxed: bool = False,
    ) -> int:
        body = self._execute(
            proto.CMD_DOC_UPDATE_IF_MATCH,
            proto.encode_doc_update_if_match(
                collection, doc_id, update_doc, relaxed=relaxed, if_match=if_match
            ),
            "DocUpdateIfMatch",
            retryable=False,
        )
        return _u64(body, "DocUpdateIfMatch")

    def find(
        self,
        collection: str,
        filt: Optional[dict] = None,
        *,
        sort: Optional[List[Tuple[str, bool]]] = None,
        projection: Optional[Tuple[int, List[str]]] = None,
        skip: int = 0,
        limit: int = 0,
        page_size: int = 100,
    ) -> Iterator[dict]:
        for doc, _rev in self._find_rows(
            collection,
            filt,
            sort=sort,
            projection=projection,
            skip=skip,
            limit=limit,
            page_size=page_size,
            with_revision=False,
        ):
            yield doc

    def find_with_revision(
        self,
        collection: str,
        filt: Optional[dict] = None,
        *,
        sort: Optional[List[Tuple[str, bool]]] = None,
        projection: Optional[Tuple[int, List[str]]] = None,
        skip: int = 0,
        limit: int = 0,
        page_size: int = 100,
    ) -> Iterator[Tuple[dict, int]]:
        """Yield ``(document, revision)`` pairs via FindRev."""
        yield from self._find_rows(
            collection,
            filt,
            sort=sort,
            projection=projection,
            skip=skip,
            limit=limit,
            page_size=page_size,
            with_revision=True,
        )

    def _find_rows(
        self,
        collection: str,
        filt: Optional[dict] = None,
        *,
        sort: Optional[List[Tuple[str, bool]]] = None,
        projection: Optional[Tuple[int, List[str]]] = None,
        skip: int = 0,
        limit: int = 0,
        page_size: int = 100,
        with_revision: bool = False,
    ) -> Iterator[Tuple[dict, Optional[int]]]:
        cursor = b""
        yielded = 0
        cmd = proto.CMD_FIND_REV if with_revision else proto.CMD_FIND
        op = "FindRev" if with_revision else "Find"
        while True:
            want = page_size if limit == 0 else min(page_size, limit - yielded)
            if want <= 0:
                return
            payload = proto.encode_find(
                collection, filt, sort, projection, skip, want, cursor
            )
            body = self._execute(cmd, payload, op, retryable=True)
            if with_revision:
                rows, cursor = proto.decode_page_with_revision(body, with_revision=True)
            else:
                plain, cursor = proto.decode_page(body)
                rows = [(doc_id, raw, None) for doc_id, raw in plain]
            skip = 0  # applied on the first page; the cursor carries it onward
            for _doc_id, raw, rev in rows:
                doc = json.loads(raw.decode("utf-8")) if raw else {}
                yield doc, rev
                yielded += 1
                if limit and yielded >= limit:
                    return
            if not cursor:
                return

    def update(
        self,
        collection: str,
        filt: dict,
        update_doc: dict,
        *,
        multi: bool,
        relaxed: bool = False,
        upsert: bool = False,
        return_after: bool = False,
    ) -> dict:
        body = self._execute(
            proto.CMD_UPDATE,
            proto.encode_update(
                collection,
                filt,
                update_doc,
                multi=multi,
                relaxed=relaxed,
                upsert=upsert,
                return_after=return_after,
            ),
            "Update",
            retryable=False,
        )
        return json.loads(body.decode("utf-8"))

    def delete_by_filter(
        self, collection: str, filt: dict, *, multi: bool, relaxed: bool = False
    ) -> int:
        body = self._execute(
            proto.CMD_DELETE,
            proto.encode_delete(collection, filt, multi=multi, relaxed=relaxed),
            "Delete",
            retryable=False,
        )
        return json.loads(body.decode("utf-8"))["deleted"]

    def count(self, collection: str, filt: Optional[dict] = None) -> int:
        body = self._execute(
            proto.CMD_COUNT, proto.encode_count(collection, filt), "Count", retryable=True
        )
        return int(body.decode("utf-8"))

    def distinct(
        self, collection: str, field: str, filt: Optional[dict] = None
    ) -> List[Any]:
        body = self._execute(
            proto.CMD_COUNT,
            proto.encode_distinct(collection, field, filt),
            "Distinct",
            retryable=True,
        )
        return json.loads(body.decode("utf-8"))

    def aggregate(self, collection: str, pipeline: list) -> List[Any]:
        body = self._execute(
            proto.CMD_AGGREGATE,
            proto.encode_aggregate(collection, pipeline),
            "Aggregate",
            retryable=True,
        )
        return [
            json.loads(row.decode("utf-8"))
            for row in proto.decode_aggregate_response(body)
        ]

    def watch(self, collection: str, resume_token: Optional[bytes] = None) -> ChangeStream:
        """Open a dedicated change stream on *collection*."""
        return ChangeStream(self, collection, resume_token=resume_token)

    # --- handle factory ---

    def collection(self, name: str) -> Collection:
        return Collection(self, name)


def _u64(body: Optional[bytes], op: str) -> int:
    import struct

    if body is None or len(body) != 8:
        raise ZydecoError(f"{op}: expected 8-byte sequence, got {len(body or b'')}")
    return struct.unpack(">Q", body)[0]
