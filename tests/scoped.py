import json
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Event, Thread
from uuid import UUID, uuid4

import psycopg2

import chat


PATH = "/search/scoped"
V2 = "/v2/search"
QUERY = "The heron flies across the lake at dawn."


class VectorProxy(BaseHTTPRequestHandler):
    """Forward real Qdrant requests, optionally pausing a score or an upsert."""

    gate = None
    clone_gate = None
    fail_query = False
    calls = None

    @classmethod
    def pause_clone(cls, *, canceled=False):
        received, release = Event(), Event()
        cls.clone_gate = received, release, canceled
        return received, release

    def log_message(self, *args):
        pass

    def forward(self):
        body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        if self.fail_query and self.path.endswith("/points/query"):
            self.send_error(503, "private-vector-provider-detail")
            return
        if (calls := self.calls) is not None:
            calls.append((self.command, self.path, body))
        gate = self.clone_gate
        canceled = False
        if gate and self.command == "PUT" and self.path.endswith("/points?wait=true"):
            received, release, canceled = gate
            received.set()
            assert release.wait(90), "copy mutation timed out"
        connection = HTTPConnection("qdrant", 6333, timeout=100)
        try:
            connection.request(self.command, self.path, body, {"Content-Type": "application/json"})
            response = connection.getresponse()
            data = response.read()
        finally:
            connection.close()
        if canceled:
            # The worker already dropped its HTTP future. The late PUT must
            # reach Qdrant, but there is no longer a recipient for its reply.
            assert response.status == 200
            self.close_connection = True
            return
        gate = self.gate
        if gate and self.path.endswith("/points/query") and response.status == 200:
            assert json.loads(data)["result"]["points"]
            scored, release = gate
            scored.set()
            assert release.wait(90), "scoped race mutation timed out"
        self.send_response(response.status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    do_GET = do_PUT = do_POST = forward


def start_vector_proxy():
    proxy = ThreadingHTTPServer(("0.0.0.0", 6333), VectorProxy)
    Thread(target=proxy.serve_forever, daemon=True).start()


def race(reader, roots, mutate, status=200, *, path=PATH, **fields):
    scored, release = VectorProxy.gate = Event(), Event()
    with ThreadPoolExecutor(max_workers=1) as pool:
        search = pool.submit(reader.post, path, status, query=QUERY, node_ids=roots, **fields)
        try:
            assert scored.wait(60), "no scored response to pause"
            mutate()
        finally:
            VectorProxy.gate = None
            release.set()
        return search.result()


def check_disabled(client, file_id):
    client.request("POST", PATH, {"query": QUERY, "node_ids": [file_id]}, status=503)
    assert client.post(V2, 503, query=QUERY, node_ids=[file_id])["code"] == "ai_disabled"


def check_expansion(owner, root):
    # Include the root in the bound. Selecting children twice via an overlapping
    # subtree must not spuriously cross it. Only create metadata-only folders.
    with psycopg2.connect(host="postgres", dbname="integration", user="postgres",
                          password="integration") as db, db.cursor() as cursor:
        cursor.execute("""
            INSERT INTO nodes(id, owner_id, parent_id, name, kind, complete)
            SELECT gen_random_uuid(), owner_id, id, 'scope-' || i, 'folder', true
            FROM nodes CROSS JOIN generate_series(1, 4095) i WHERE id = %s
            RETURNING id
        """, (root,))
        children = [row[0] for row in cursor.fetchmany(99)]
        db.commit()
        assert owner.post(PATH, query=QUERY, node_ids=[root, children[0]]) == []
        assert owner.post(V2, query="é" * 2048, node_ids=[root, *children]) == {
            "hits": [], "next_cursor": None,
        }
        extra = owner.post("/folders", 201, name="overflow", parent_id=root)["id"]
        error = owner.post(PATH, 400, query=QUERY, node_ids=[root])
        assert error == {"error": "search scope too large"}
        owner.request("POST", V2, {"query": QUERY, "node_ids": [root]}, status=400)
        owner.request("POST", PATH, {"query": QUERY, "node_ids": [root, str(uuid4())]}, status=404)
        owner.request("DELETE", f"/nodes/{extra}", status=204)
        cursor.execute("DELETE FROM nodes WHERE parent_id = %s", (root,))


def check_scoped(guest, owner, reader, grantee, chunk, wait_ready):
    def folder(name, parent=None):
        return owner.post("/folders", 201, name=name, parent_id=parent)["id"]

    def upload(parent, text, index=True):
        data = text.encode()
        node = owner.post("/files", (200, 201), name="notes.txt", size=len(data),
                          parent_id=parent, index=index)
        chunk(owner, f"/files/{node['id']}/content", 0, data)
        if index:
            wait_ready(owner, node["id"])
        return node["id"]

    boundary = folder("expansion")
    check_expansion(owner, boundary)
    root = folder("selected")
    nested = folder("nested", root)
    empty = folder("empty", root)
    outside = folder("outside")
    unused = upload(empty, "Only unindexed content", False)
    first = upload(root, "A copper pot hangs above the stove.")
    second = upload(nested, "A fox ran through the meadow.")
    excluded = upload(outside, QUERY)
    for node in [root, second, excluded]:
        owner.post(f"/nodes/{node}/shares", (200, 201), username=grantee["username"])

    request = {"query": QUERY, "node_ids": [root]}
    guest.request("POST", PATH, request, status=401)
    for fields in [
        {"query": "  "}, {"query": "é" * 2049}, {"limit": 0}, {"limit": 21},
        {"limit": None}, {"node_ids": []}, {"node_ids": [root, root]},
        {"node_ids": [str(uuid4()) for _ in range(101)]}, {"node_ids": ["bad"]},
        {"file_id": second}, {"extra": True},
    ]:
        reader.request("POST", PATH, {**request, **fields}, status=(400, 422))
    for missing in [outside, str(uuid4())]:
        error = reader.post(PATH, 404, query=QUERY, node_ids=[root, missing])
        assert error == {"error": "not found"}
    assert reader.post(PATH, query=QUERY, node_ids=[empty, unused]) == []
    assert reader.post("/search", query=QUERY, limit=1)[0]["file_id"] == excluded
    selected = reader.post(PATH, query=QUERY, node_ids=[root, nested, second], limit=20)
    assert len(selected) == 2 and {h["file_id"] for h in selected} == {first, second}
    assert all(h["name"] == "notes.txt" and set(h) == {"name", "file_id", "text", "score"}
               for h in selected)
    assert selected[0]["score"] >= selected[1]["score"]
    best, = reader.post(PATH, **request, limit=1)
    assert best["file_id"] == selected[0]["file_id"]
    assert reader.post("/search", query=QUERY, file_id=second)[0]["file_id"] == second

    # A direct grant keeps the hit readable after it leaves the selected folder.
    moved = race(reader, [nested], lambda: owner.request(
        "PATCH", f"/nodes/{second}", {"parent_id": None}, status=200))
    assert moved == []
    assert reader.post(PATH, query=QUERY, node_ids=[second])[0]["file_id"] == second
    owner.request("PATCH", f"/nodes/{second}", {"parent_id": nested})

    def reindex():
        owner.request("POST", f"/files/{second}/index", status=202)
        wait_ready(owner, second)

    remaining = race(reader, [root], reindex)
    assert [h["file_id"] for h in remaining] == [first]
    assert reader.post(PATH, query=QUERY, node_ids=[nested])[0]["file_id"] == second

    # Losing even one explicit root must fail the whole search, not return
    # hits from the still-readable file.
    def revoke(node):
        owner.request("DELETE", f"/nodes/{node}/shares/{grantee['user_id']}", status=204)

    assert race(reader, [root, second], lambda: revoke(root), 404) == {"error": "not found"}
    revoke(second)
    revoke(excluded)

    # Exercise both the default and maximum with more than 20 real passages.
    long = upload(boundary, "".join(f"Observation {i}: {QUERY} " for i in range(220)))
    assert len(owner.post(PATH, query=QUERY, node_ids=[long])) == 5
    assert len(owner.post(PATH, query=QUERY, node_ids=[long, root], limit=20)) == 20
    for node in [first, second, excluded, unused, empty, nested, root, outside, long, boundary]:
        owner.request("DELETE", f"/nodes/{node}", status=204)
    print("Scoped ranking, expansion, concurrent moves, reindexing and revocation passed")


def _pages(reader, **scope):
    hits = []
    seen = set()
    fields = {"query": QUERY, **scope}
    while True:
        page = reader.post(V2, **fields)
        assert set(page) == {"hits", "next_cursor"}
        batch = page["hits"]
        assert isinstance(batch, list) and 1 <= len(batch) <= 20
        for hit in batch:
            assert set(hit) == {"rank", "file_id", "name", "text", "score"}
            assert hit["rank"] == len(hits) + 1
            assert isinstance(hit["score"], (float, int))
            assert not hits or hit["score"] <= hits[-1]["score"]
            # Every passage in this fixture is unique within its file.
            key = hit["file_id"], hit["text"]
            assert key not in seen
            seen.add(key)
            hits.append(hit)
        cursor = page["next_cursor"]
        if cursor is None:
            return hits
        assert len(batch) == 20 and str(UUID(cursor)) == cursor
        fields["cursor"] = cursor


def _invalid_searches(guest, reader, root, file_id):
    guest.request("POST", V2, {"query": QUERY}, status=401)
    for fields in [
        {"query": " "}, {"query": "é" * 2049}, {"limit": 1}, {"history": []},
        {"extra": True}, {"node_ids": []}, {"node_ids": [root, root]},
        {"node_ids": [str(uuid4()) for _ in range(101)]}, {"node_ids": ["bad"]},
        {"file_id": file_id, "node_ids": [root]}, {"cursor": "not-a-uuid"},
        {"file_id": None}, {"node_ids": None}, {"cursor": None},
        *({"source_limit": value} for value in [None, 0, -1, 21, 1.5, True, "2"]),
    ]:
        reader.request("POST", V2, {"query": QUERY, **fields}, status=(400, 422))
    reader.request("POST", V2, {"query": "a" * 65536}, status=413)
    for fields in [{"node_ids": [root, str(uuid4())]}, {"file_id": root}]:
        assert reader.post(V2, 404, query=QUERY, **fields) == {
            "code": "scope_unavailable", "error": "not found",
        }


def _check_cursors(owner, reader, root, nested, long, other, grantee, wait_ready):
    def begin(**scope):
        request = {"query": QUERY, **scope}
        cursor = reader.post(V2, **request)["next_cursor"]
        assert cursor
        return {**request, "cursor": cursor}

    default = begin(node_ids=[root])
    assert reader.post(V2, **default, source_limit=5)["hits"][0]["rank"] == 21
    reader.request("POST", V2, {**default, "source_limit": 20}, status=409)
    request = begin(node_ids=[root], source_limit=2)
    # Both accounts can read precisely the same subtree.
    owner.request("POST", V2, request, status=409)
    for changes in [
        {"query": "Another question"}, {"node_ids": [nested]}, {"source_limit": 1},
        {"cursor": str(uuid4())},
    ]:
        reader.request("POST", V2, {**request, **changes}, status=409)
    reader.request("POST", V2, {**begin(file_id=long), "file_id": other}, status=409)

    expired = begin(node_ids=[root])
    with psycopg2.connect(host="postgres", dbname="integration", user="postgres",
                          password="integration") as db, db.cursor() as cursor:
        cursor.execute("""
            UPDATE search_cursors SET expires_at = now() - interval '1 second'
            WHERE id = %s
        """, (expired["cursor"],))
        assert cursor.rowcount == 1
    assert reader.post(V2, 409, **expired)["code"] == "search_restart"

    # Replacing a generation matters even if the bytes and file ID stay identical.
    pending = begin(node_ids=[root])
    owner.request("POST", f"/files/{other}/index", status=202)
    wait_ready(owner, other)
    reader.request("POST", V2, pending, status=409)

    pending = begin(node_ids=[nested])
    owner.request("PATCH", f"/nodes/{other}", {"parent_id": root})
    reader.request("POST", V2, pending, status=409)

    pending = begin(node_ids=[root])
    owner.request("DELETE", f"/nodes/{other}", status=204)
    reader.request("POST", V2, pending, status=409)

    # Keep one explicit selection readable after the inherited grant goes away.
    owner.post(f"/nodes/{nested}/shares", (200, 201), username=grantee["username"])
    explicit = begin(node_ids=[root, nested])
    global_page = begin()

    def revoke(node):
        owner.request("DELETE", f"/nodes/{node}/shares/{grantee['user_id']}", status=204)

    revoke(root)
    assert reader.post(V2, 404, **explicit)["code"] == "scope_unavailable"
    assert reader.post(V2, 409, **global_page)["code"] == "search_restart"
    reader.request("POST", V2, {"query": QUERY, "file_id": long}, status=404)
    # The second page has already been scored when the final grant disappears.
    pending = begin(node_ids=[nested])
    assert race(reader, [nested], lambda: revoke(nested), 404, path=V2,
                cursor=pending["cursor"]) == {"error": "not found", "code": "scope_unavailable"}


def check_v2(guest, owner, reader, grantee, chunk, wait_ready):
    def folder(name, parent=None):
        return owner.post("/folders", 201, name=name, parent_id=parent)["id"]

    def upload(parent, name, text):
        data = text.encode()
        node = owner.post("/files", (200, 201), name=name, size=len(data),
                          parent_id=parent, index=True)
        chunk(owner, f"/files/{node['id']}/content", 0, data)
        return node["id"]

    root = folder("paged-search")
    nested = folder("tied", root)
    name = "études-0.txt"
    long = upload(root, name, "".join(f"Observation {i}: {QUERY} " for i in range(220)))
    excerpt = "Café déjà vu — 東京\nПривет, мир!"
    # Five distinct passages per file keep even the default nested scope paged.
    # The short exact match leaves room in chat for evidence past rank 20.
    paragraphs = [
        f"Recipe {i}: " + "Peel the potatoes and mash with butter. " * 11 + "Serve immediately."
        for i in range(4)
    ] + [excerpt]
    text = "\n\n".join(paragraphs)
    tied = [upload(nested, f"études-{i}.txt", text) for i in range(22)]
    for file_id in [long, *tied]:
        wait_ready(owner, file_id)
    owner.post(f"/nodes/{root}/shares", (200, 201), username=grantee["username"])
    _invalid_searches(guest, reader, root, long)
    VectorProxy.fail_query = True
    try:
        assert reader.post(V2, 502, query=QUERY, file_id=long) == {
            "code": "provider_unavailable", "error": "Bad Gateway",
        }
    finally:
        VectorProxy.fail_query = False

    # Compare passages, not just ranks: a repeated page can still have fresh ranks.
    with psycopg2.connect(host="postgres", dbname="integration", user="postgres",
                          password="integration") as db, db.cursor() as cursor:
        cursor.execute("SELECT content FROM file_chunks WHERE file_id = %s", (long,))
        passages = Counter(text for text, in cursor)
    assert sum(passages.values()) > 20

    def check_long(hits):
        assert all(hit["file_id"] == long and hit["name"] == name for hit in hits)
        assert Counter(hit["text"] for hit in hits) == passages

    check_long(_pages(reader, file_id=long))
    check_long(_pages(reader, node_ids=[root], source_limit=1))
    pair = _pages(reader, node_ids=[long, tied[0]], source_limit=2)
    assert all(hit["file_id"] == long for hit in pair[:3])
    check_long([hit for hit in pair if hit["file_id"] == long])
    other = [hit for hit in pair if hit["file_id"] != long]
    assert all(hit["file_id"] == tied[0] and hit["name"] == name for hit in other)
    assert Counter(hit["text"] for hit in other) == Counter(paragraphs)

    def check_selection(hits, limit):
        check_long([hit for hit in hits if hit["file_id"] == long])
        rest = [hit for hit in hits if hit["file_id"] != long]
        selected = {hit["file_id"] for hit in rest}
        assert len(selected) == limit - 1 and selected <= set(tied)
        assert Counter((hit["file_id"], hit["text"]) for hit in rest) == Counter(
            (file_id, paragraph) for file_id in selected for paragraph in paragraphs
        )

    # Equal scores at the group cutoff allow any tied file. Compare the exact
    # passage order against a search constrained to the chosen IDs.
    roots = [root, nested, tied[0]]
    default = _pages(reader, node_ids=roots)
    check_selection(default, 5)
    check_selection(_pages(reader, node_ids=roots, source_limit=5), 5)
    check_selection(_pages(reader), 5)
    check_selection(_pages(reader, node_ids=roots, source_limit=2), 2)
    capped = _pages(reader, node_ids=roots, source_limit=20)
    check_selection(capped, 20)
    chosen = sorted({hit["file_id"] for hit in capped})
    assert _pages(reader, node_ids=chosen, source_limit=20) == capped
    assert any(capped[i - 1]["score"] == capped[i]["score"] for i in range(20, len(capped), 20))

    evidence = chat.complete(reader, query=excerpt, source_limit=20, limited=True)
    assert len(evidence) > 20
    assert len({hit["file_id"] for hit in evidence[:20]}) == 20
    assert all(hit["text"] == excerpt for hit in evidence[:20])

    legacy = reader.post("/search", query=QUERY, file_id=long)
    assert len(legacy) == 5
    assert all(set(hit) == {"file_id", "name", "text", "score"} for hit in legacy)
    _check_cursors(owner, reader, root, nested, long, tied.pop(), grantee, wait_ready)
    for node in [*tied, long, nested, root]:
        owner.request("DELETE", f"/nodes/{node}", status=204)
    print("File-aware search, Unicode, tied pages, cursor expiry and reauthorization passed")
