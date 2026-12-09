"""Integration tests against a live ZydecoDB server.

Set ZYDECODB_TEST_HOST / ZYDECODB_TEST_PORT (and optionally ZYDECODB_TEST_API_KEY)
to point at a running server. The whole module is skipped when the server is not
reachable, so a plain `pytest` run stays green offline; CI starts a server first.
"""

import os
import socket
import threading
import time
import uuid

import pytest

from zydecodb import Client, ConflictError
from zydecodb.errors import ServerError

HOST = os.environ.get("ZYDECODB_TEST_HOST", "127.0.0.1")
PORT = int(os.environ.get("ZYDECODB_TEST_PORT", "9470"))
API_KEY = os.environ.get("ZYDECODB_TEST_API_KEY") or None


def _server_up() -> bool:
    try:
        with socket.create_connection((HOST, PORT), timeout=1.0):
            return True
    except OSError:
        return False


pytestmark = pytest.mark.skipif(
    not _server_up(), reason=f"no ZydecoDB server at {HOST}:{PORT}"
)


@pytest.fixture()
def db():
    client = Client(HOST, PORT, api_key=API_KEY)
    yield client
    client.close()


@pytest.fixture()
def coll(db):
    # A unique collection per test keeps runs isolated.
    return db.collection(f"pytest_{uuid.uuid4().hex[:12]}")


def test_ping(db):
    db.ping()


def test_insert_find_update_delete(coll):
    coll.create_index(["age"])
    ids = coll.insert_many(
        [
            {"name": "Ada", "age": 30, "city": "London"},
            {"name": "Bo", "age": 25, "city": "NOLA"},
            {"name": "Cy", "age": 40, "city": "NOLA"},
        ]
    )
    assert len(ids) == 3

    got = list(coll.find({"age": {"$gte": 30}}, sort=[("age", True)]))
    assert [d["name"] for d in got] == ["Ada", "Cy"]

    res = coll.update_one({"name": "Bo"}, {"$inc": {"age": 10}})
    assert res["matched"] == 1 and res["modified"] == 1
    assert coll.find_one({"name": "Bo"})["age"] == 35

    assert coll.count_documents() == 3
    assert sorted(coll.distinct("city")) == ["London", "NOLA"]

    assert coll.delete_many({"city": "NOLA"}) == 2
    assert coll.count_documents() == 1


def test_unique_index_conflict(coll):
    coll.create_index(["email"], unique=True)
    coll.insert_one({"email": "a@b.com"})
    with pytest.raises(ConflictError):
        coll.insert_one({"email": "a@b.com"})


def test_pagination_is_stable(coll):
    coll.create_index(["n"])
    coll.insert_many([{"n": i} for i in range(25)])
    seen = [d["n"] for d in coll.find({"n": {"$gte": 0}}, page_size=10)]
    assert sorted(seen) == list(range(25))
    assert len(seen) == 25  # no duplicates across pages


def test_get_by_id(coll):
    doc_id = coll.insert_one({"name": "Zee"})
    fetched = coll.get(doc_id)
    assert fetched["name"] == "Zee"
    assert coll.get("does-not-exist") is None


def test_upsert_set_on_insert(coll):
    miss = coll.update_one(
        {"email": "soi@example.com"},
        {"$set": {"email": "soi@example.com", "n": 1}, "$setOnInsert": {"created": True}},
        upsert=True,
    )
    assert miss["matched"] == 0 and miss["modified"] == 0
    assert miss.get("upserted_id")
    doc = coll.find_one({"email": "soi@example.com"})
    assert doc["created"] is True
    assert doc["n"] == 1

    hit = coll.update_one(
        {"email": "soi@example.com"},
        {"$set": {"n": 2}, "$setOnInsert": {"created": False, "extra": 1}},
        upsert=True,
    )
    assert hit["matched"] == 1 and hit["modified"] == 1
    assert "upserted_id" not in hit
    doc = coll.find_one({"email": "soi@example.com"})
    assert doc["n"] == 2
    assert doc["created"] is True
    assert "extra" not in doc


def test_optimistic_concurrency(coll):
    from zydecodb.errors import ConflictError

    doc_id = coll.insert_one({"n": 1})
    got = coll.get_with_revision(doc_id)
    assert got is not None
    doc, rev = got
    assert doc["n"] == 1
    assert rev > 0
    new_rev = coll.replace_one_if_match(doc_id, {"n": 2}, if_match=rev)
    assert new_rev > rev
    try:
        coll.replace_one_if_match(doc_id, {"n": 3}, if_match=rev)
        assert False, "expected ConflictError"
    except ConflictError:
        pass
    after = coll.update_by_id_if_match(doc_id, {"$inc": {"n": 1}}, if_match=new_rev)
    assert after > new_rev


def test_bounded_transaction(db, coll):
    # Collection must exist before Begin.
    coll.insert_one({"_seed": True})
    key = f"tx-py-{coll.name}".encode("utf-8")
    with db.transaction() as tx:
        tx.put(key, b"v1")
        tx.put_document(coll.name, "u1", {"n": 1})
        assert tx.get(key) == b"v1"
    assert db.get(key) == b"v1"

    from zydecodb.transaction import Transaction

    conn = db._pool.acquire()
    tx = Transaction(db, conn)
    tx._begin()
    tx.put(b"tx-rollback", b"nope")
    tx.rollback()
    assert db.get(b"tx-rollback") is None


def test_watch_idle_timeout_is_decoupled_from_request_timeout():
    # A 1s request timeout must not apply to the dedicated Watch connection:
    # an idle stream only carries a server heartbeat every heartbeat_ms (3s in
    # CI), so with the request timeout the blocking read below would die.
    client = Client(HOST, PORT, api_key=API_KEY, timeout=1.0)
    try:
        coll = client.collection(f"pytest_{uuid.uuid4().hex[:12]}")
        coll.insert_one({"_seed": True})  # Watch requires an existing collection.
        stream = coll.watch()
        try:
            stream.__enter__()
        except ServerError as e:
            stream.close()
            if "change stream" in str(e):
                pytest.skip(f"change streams not enabled on server: {e}")
            raise

        got = []
        failed = []

        def consume():
            try:
                for event in stream:
                    got.append(event)
                    return
            except Exception as e:  # noqa: BLE001 - surfaced via `failed`
                failed.append(e)

        reader = threading.Thread(target=consume, daemon=True)
        reader.start()
        # Several request-timeout windows with no events; only heartbeats flow.
        time.sleep(5.0)
        assert not failed, f"idle watch died: {failed[0]!r}"
        assert reader.is_alive(), "watch reader exited without an event"

        doc_id = coll.insert_one({"n": 1})
        reader.join(10.0)
        assert not failed, f"watch failed after write: {failed[0]!r}"
        assert got, "no change event received"
        assert got[0].op == "upsert"
        assert got[0].doc_id == doc_id
        assert got[0].document["n"] == 1
        stream.close()
    finally:
        client.close()


def test_v15_partial_index_return_after_and_if_absent(db, coll):
    coll.create_index(
        ["email"],
        unique=True,
        name="uniq_active_email",
        partial_filter={"status": "active"},
    )
    coll.create_index(["stripe_id"], unique=True, name="uniq_stripe_sparse", sparse=True)

    coll.insert_one({"_id": "u1", "email": "a@x.com", "status": "active", "credits": 5})
    coll.insert_one({"_id": "u2", "email": "a@x.com", "status": "inactive", "credits": 1})
    with pytest.raises(ConflictError):
        coll.insert_one({"_id": "u3", "email": "a@x.com", "status": "active", "credits": 1})

    res = coll.update_one(
        {"_id": "u1"},
        {"$inc": {"credits": 10}},
        return_after=True,
    )
    assert res["matched"] == 1 and res["modified"] == 1
    assert res["document"]["credits"] == 15

    with pytest.raises(ConflictError):
        coll.insert_one({"_id": "u1", "email": "dup@x.com"}, if_absent=True)
    coll.insert_one({"_id": "u4", "email": "u4@x.com", "status": "inactive"}, if_absent=True)

    with pytest.raises(ConflictError):
        with db.transaction() as tx:
            tx.insert_document(coll.name, "u4", {"_id": "u4", "email": "x@x.com"})

    with db.transaction() as tx:
        tx.insert_document(
            coll.name, "u5", {"_id": "u5", "email": "u5@x.com", "status": "inactive"}
        )
    assert coll.get("u5")["email"] == "u5@x.com"
