import json
from concurrent.futures import ThreadPoolExecutor
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Event, Thread
from uuid import uuid4

import psycopg2


PATH = "/search/scoped"
QUERY = "The heron flies across the lake at dawn."


class VectorProxy(BaseHTTPRequestHandler):
    """Forward real Qdrant requests, optionally pausing a scored response."""

    gate = None

    def log_message(self, *args):
        pass

    def forward(self):
        body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        connection = HTTPConnection("qdrant", 6333, timeout=100)
        try:
            connection.request(self.command, self.path, body, {"Content-Type": "application/json"})
            response = connection.getresponse()
            data = response.read()
        finally:
            connection.close()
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


def race(reader, roots, mutate, status=200):
    scored, release = VectorProxy.gate = Event(), Event()
    with ThreadPoolExecutor(max_workers=1) as pool:
        search = pool.submit(reader.post, PATH, status, query=QUERY, node_ids=roots)
        try:
            assert scored.wait(60), "no scored response to pause"
            mutate()
        finally:
            VectorProxy.gate = None
            release.set()
        return search.result()


def check_disabled(client, file_id):
    client.request("POST", PATH, {"query": QUERY, "node_ids": [file_id]}, status=503)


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
        child = cursor.fetchone()[0]
        db.commit()
        assert owner.post(PATH, query=QUERY, node_ids=[root, child]) == []
        extra = owner.post("/folders", 201, name="overflow", parent_id=root)["id"]
        error = owner.post(PATH, 400, query=QUERY, node_ids=[root])
        assert error == {"error": "search scope too large"}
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
