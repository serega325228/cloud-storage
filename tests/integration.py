import base64
import hashlib
import json
import secrets
import time
from concurrent.futures import ThreadPoolExecutor
from http.client import HTTPConnection, HTTPException
from http.cookies import SimpleCookie
from io import BytesIO
from threading import Barrier
from zipfile import ZipFile

import chat
import copies
import links
import scoped
import psycopg2
from docx import Document
from PIL import Image, ImageDraw, ImageFont
from reportlab.pdfgen.canvas import Canvas


CREATED = (200, 201)
UPDATED = (200, 204)
DENIED = (403, 404)
QUERY = "Where is the silver lantern?"


def wait_for_services():
    deadline = time.monotonic() + 120
    for host, path in (
        ("api:3000", "/health"),
        ("storage-only:3000", "/health"),
        ("no-links:3000", "/health"),
        ("qdrant:6333", "/readyz"),
        ("embeddings:8080", "/health"),
        ("chat:8080", "/health"),
    ):
        error = "deadline expired"
        while (remaining := deadline - time.monotonic()) > 0:
            connection = HTTPConnection(host, timeout=min(remaining, 2))
            try:
                connection.request("GET", path)
                response = connection.getresponse()
                if response.status == 200:
                    break
                error = f"HTTP {response.status}"
            except (OSError, HTTPException) as exc:
                error = str(exc)
            finally:
                connection.close()
            time.sleep(min(0.5, max(0, deadline - time.monotonic())))
        else:
            raise TimeoutError(f"{host}{path} not ready: {error}")


class Client:
    def __init__(self, token=None, host="api"):
        self.token = token
        self.host = host

    def request(self, method, path, body=None, *, status=200, **headers):
        if self.token:
            headers["Authorization"] = f"Bearer {self.token}"
        if isinstance(body, dict):
            headers["Content-Type"] = "application/json"
            body = json.dumps(body).encode()
        elif isinstance(body, bytes):
            headers["Content-Type"] = "application/octet-stream"

        connection = HTTPConnection(self.host, 3000, timeout=180)
        try:
            connection.request(method, path, body, headers)
            response = connection.getresponse()
            expected = (status,) if isinstance(status, int) else status
            assert response.status in expected, (
                f"{method}: expected {expected}, got {response.status}"
            )
            return response.headers, response.read()
        finally:
            connection.close()

    def get(self, path):
        return json.loads(self.request("GET", path)[1])

    def post(self, path, status=200, **fields):
        return json.loads(self.request("POST", path, fields, status=status)[1])


def register(guest, username):
    credentials = {"username": username, "password": secrets.token_hex(10)}
    session = guest.post("/auth/register", 201, **credentials)
    assert session["username"] == username and session["user_id"]
    assert session["token_type"] == "Bearer" and session["expires_in"] == 600
    client = Client(session["access_token"], guest.host)
    client.request("POST", "/auth/logout", status=204)
    client.request("GET", "/nodes", status=401)
    guest.request("POST", "/auth/refresh", {"refresh_token": session["refresh_token"]}, status=401)
    guest.request("POST", "/auth/login", {**credentials, "password": "wrong-password"}, status=401)
    login = guest.post("/auth/login", **credentials)
    assert login["username"] == username and login["user_id"] == session["user_id"]
    assert login["access_token"] != session["access_token"]
    return Client(login["access_token"], guest.host), login["user_id"], credentials


def check_registration(guest):
    for length in (11, 21):
        guest.request("POST", "/auth/register", {
            "username": "invalid-length", "password": "e\u0301" * length,
        }, status=400)
    for length in (12, 20):
        name = "unicode-" + secrets.token_hex(5)
        password = " " + "e\u0301" * (length - 2) + "\U0001f469\u200d\U0001f4bb"
        account = guest.post("/auth/register", 201, username=name, password=password)
        assert guest.post("/auth/login", username=name, password=password)["user_id"] == account["user_id"]
        guest.request("POST", "/auth/login", {
            "username": name, "password": password.replace("e\u0301", "é"),
        }, status=401)

    # A pre-upgrade Argon2id hash for 24 multibyte graphemes.
    name = "legacy-" + secrets.token_hex(5)
    with psycopg2.connect(host="no-links-db", dbname="integration", user="postgres",
                          password="integration") as db, db.cursor() as cursor:
        cursor.execute("INSERT INTO users VALUES (gen_random_uuid(), %s, %s)", (
            name, "$argon2id$v=19$m=19456,t=2,p=1$bGVnYWN5LXBhc3N3b3JkIQ$"
                  "YTTWX/LDsi0h17OwLeCxrprQj7mEKOZ4N1uQcahJQm4",
        ))
    assert guest.post("/auth/login", username=name, password="界" * 24)["username"] == name
    guest.request("POST", "/auth/login", {"username": name, "password": "界" * 20}, status=401)


def restart(saved, identity):
    # No bearer credential or cookie survives the native process.
    headers, raw = Client().request("POST", "/auth/refresh", {"refresh_token": saved})
    assert "no-store" in headers["Cache-Control"] and "Set-Cookie" not in headers
    restored = json.loads(raw)
    assert all(restored[key] == value for key, value in identity.items())
    assert restored["refresh_token"] and restored["refresh_token"] != saved
    assert Client(restored["access_token"]).get("/nodes") is not None
    return restored


def check_tokens(guest, owner, reader, credentials):
    current, = owner.get("/auth/sessions")
    assert current["current"]
    assert set(current) == {"session_id", "current", "created_at", "expires_at"}
    reader.request("DELETE", "/auth/sessions/" + current["session_id"], status=404)
    device = guest.post("/auth/login", **credentials)
    token = device["access_token"]
    # Neither a modified signature nor a refresh token authenticates a file request.
    prefix, signature = token.rsplit(".", 1)
    wrong = "A" if signature[0] != "A" else "B"
    Client(prefix + "." + wrong + signature[1:]).request("GET", "/nodes", status=401)
    Client(device["refresh_token"]).request("GET", "/nodes", status=401)
    guest.request("POST", "/auth/refresh", {"refresh_token": token}, status=401)

    identity = {key: device[key] for key in ("username", "user_id", "session_id")}
    first = restart(device["refresh_token"], identity)
    second = restart(first["refresh_token"], identity)
    assert second["session_id"] == first["session_id"] == device["session_id"]
    assert len({pair["refresh_token"] for pair in (device, first, second)}) == 3
    assert len({pair["access_token"] for pair in (device, first, second)}) == 3
    rotated = Client(second["access_token"])
    assert {s["session_id"] for s in rotated.get("/auth/sessions")} == {
        current["session_id"], device["session_id"]
    }
    # Even replay of an older ancestor must invalidate this family, not the user.
    guest.request("POST", "/auth/refresh", {"refresh_token": device["refresh_token"]}, status=401)
    rotated.request("GET", "/nodes", status=401)
    guest.request("POST", "/auth/refresh", {"refresh_token": second["refresh_token"]}, status=401)
    assert owner.get("/auth/sessions") == [current]

    device = guest.post("/auth/login", **credentials)
    owner.request("DELETE", "/auth/sessions/" + device["session_id"], status=204)
    Client(device["access_token"]).request("GET", "/nodes", status=401)
    guest.request("POST", "/auth/refresh", {"refresh_token": device["refresh_token"]}, status=401)

    pair = guest.post("/auth/login", **credentials)
    restored = restart(pair["refresh_token"], {**identity, "session_id": pair["session_id"]})
    Client(restored["access_token"]).request("POST", "/auth/logout", status=204)
    guest.request("POST", "/auth/refresh", {"refresh_token": restored["refresh_token"]}, status=401)
    assert owner.get("/auth/sessions") == [current]

    pair = guest.post("/auth/login", **credentials)
    barrier = Barrier(2)

    def rotate():
        barrier.wait(timeout=5)
        return guest.post("/auth/refresh", (200, 401), refresh_token=pair["refresh_token"])

    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(rotate) for _ in range(2)]
        replies = [future.result() for future in futures]
        winner, = [reply for reply in replies if "access_token" in reply]
    Client(winner["access_token"]).request("GET", "/nodes", status=401)
    assert owner.get("/auth/sessions") == [current]


def check_expiry(guest, owner, credentials):
    device = guest.post("/auth/login", **credentials)
    rotated = guest.post("/auth/refresh", refresh_token=device["refresh_token"])
    with psycopg2.connect(host="postgres", dbname="integration", user="postgres",
                          password="integration") as db, db.cursor() as cursor:
        cursor.execute("""
            SELECT token_hash, used_at IS NOT NULL, expires_at - created_at
            FROM refresh_tokens t JOIN refresh_sessions s ON s.id = t.session_id
            WHERE session_id = %s ORDER BY used_at NULLS LAST
        """, (device["session_id"],))
        rows = cursor.fetchall()
        assert len(rows) == 2
        for (digest, spent, duration), pair in zip(rows, (device, rotated)):
            assert bytes(digest) == hashlib.sha256(pair["refresh_token"].encode()).digest()
            assert spent == (pair == device)
            assert duration.total_seconds() == 30 * 86400
        # Expire only this disposable device while its access JWT is still valid.
        cursor.execute("UPDATE refresh_sessions SET expires_at = now() WHERE id = %s",
                       (device["session_id"],))
    Client(rotated["access_token"]).request("GET", "/nodes", status=401)
    guest.request("POST", "/auth/refresh", {"refresh_token": rotated["refresh_token"]}, status=401)
    assert all(s["session_id"] != device["session_id"] for s in owner.get("/auth/sessions"))


def check_browser(guest, credentials):
    mode = {"X-Refresh-Mode": "cookie"}
    headers, raw = guest.request("POST", "/auth/login", credentials, **mode)
    reply = json.loads(raw)
    assert "refresh_token" not in reply and "no-store" in headers["Cache-Control"]
    cookie = SimpleCookie(headers["Set-Cookie"])["refresh_token"]
    assert cookie["httponly"] and cookie["secure"] and cookie["path"] == "/auth"
    assert cookie["samesite"].lower() == "strict"
    value = f"{cookie.key}={cookie.value}"
    guest.request("POST", "/auth/refresh", {}, status=401, Cookie=value)
    guest.request("POST", "/auth/refresh", {"refresh_token": cookie.value},
                  status=400, Cookie=value, **mode)
    headers, raw = guest.request("POST", "/auth/refresh", {}, Cookie=value, **mode)
    renewed = json.loads(raw)
    replacement = SimpleCookie(headers["Set-Cookie"])["refresh_token"]
    assert cookie.value != replacement.value and "refresh_token" not in renewed
    headers, _ = Client(renewed["access_token"]).request("POST", "/auth/logout", status=204)
    assert not SimpleCookie(headers["Set-Cookie"])["refresh_token"].value
    guest.request("POST", "/auth/refresh", {}, status=401,
                  Cookie=f"{cookie.key}={replacement.value}", **mode)


def check_rate_limit(guest):
    # Invalid names fail cheaply. Spoofed forwarding headers cannot reset quotas.
    for i in range(25):
        headers, _ = guest.request("POST", "/auth/register", {"username": "/", "password": "bad"},
                                   status=(400, 429), **{"X-Forwarded-For": f"192.0.2.{i}"})
        if headers.get("Retry-After"):
            return
    raise AssertionError("registration rate limit did not send Retry-After")


def children(client, parent=None):
    nodes = client.get(f"/nodes?parent_id={parent}" if parent else "/nodes")
    return {node["id"] for node in nodes}


def check_view(client, node, parent, username, total):
    path = f"/nodes?parent_id={parent}" if parent else "/nodes"
    row, = [item for item in client.get(path) if item["id"] == node]
    assert row == client.get(f"/nodes/{node}")
    assert row["owner_username"] and row["owner_username"] == username
    assert row["folder_size_bytes"] == total
    assert (row["size"] is None) == (total is not None)
    return row


def check_folder_sizes(owner, reader, username, grantee, root, nested):
    check_view(owner, nested, root, username, 0)
    check_view(owner, root, None, username, 0)
    check_folder_transfer(owner, reader, username, grantee, root, nested)
    leaf = owner.post("/folders", 201, name="leaf", parent_id=nested)["id"]
    empty = owner.post("/files", 201, name="empty", size=0, parent_id=leaf)["id"]
    check_view(owner, root, None, username, 0)
    name = "Résumé 世界.txt"
    data = "First line\n世界".encode()
    file = owner.post("/files", 201, name=name, size=len(data), parent_id=leaf)["id"]
    path = f"/files/{file}/content"
    chunk(owner, path, 0, data[:3])
    owner.post(f"/nodes/{nested}/shares", username=grantee["username"])
    reader.request("GET", f"/nodes/{file}", status=404)
    check_view(reader, nested, None, username, 0)
    check_view(owner, root, None, username, 0)
    owner.request("POST", "/files", {"parent_id": leaf, "name": name, "size": 0}, status=409)
    owner.request("POST", "/files", {"parent_id": leaf, "name": "/tmp/source.txt", "size": 0}, status=400)
    check_offset(owner, path, 3, len(data))
    chunk(owner, path, 3, data[3:])
    assert reader.request("GET", path)[1] == data
    assert check_view(reader, file, leaf, username, None)["size"] == len(data)
    owner.post(f"/nodes/{file}/shares", username=grantee["username"])
    mine = reader.post("/files", 201, name=name, size=0)["id"]
    check_view(reader, mine, None, grantee["username"], None)
    check_view(reader, file, None, username, None)
    check_view(reader, nested, None, username, len(data))
    check_view(owner, root, None, username, len(data))
    # Logical sizes only: no multi-GiB payload is needed to exercise the aggregate.
    with psycopg2.connect(host="postgres", dbname="integration", user="postgres",
                          password="integration") as db, db.cursor() as cursor:
        cursor.execute("""
            INSERT INTO nodes(id,owner_id,parent_id,name,kind,size,complete)
            SELECT gen_random_uuid(),owner_id,id,'large-' || i,'file',2147483648,true
            FROM nodes CROSS JOIN generate_series(1,2) i WHERE id=%s RETURNING id
        """, (root,))
        siblings = [row[0] for row in cursor.fetchall()]
        db.commit()
        check_view(owner, root, None, username, 2**32 + len(data))
        check_view(reader, nested, None, username, len(data))
        for hidden_id in [root, *siblings]:
            reader.request("GET", f"/nodes/{hidden_id}", status=404)
        reader.request("GET", f"/nodes?parent_id={root}", status=404)
        cursor.execute("DELETE FROM nodes WHERE id = ANY(%s::uuid[])", (siblings,))
    owner.request("PATCH", f"/nodes/{file}", {"parent_id": root})
    check_view(reader, nested, None, username, 0)
    check_view(owner, root, None, username, len(data))
    owner.request("DELETE", f"/nodes/{nested}/shares/{grantee['user_id']}", status=204)
    reader.request("GET", f"/nodes/{nested}", status=404)
    assert children(reader) == {mine, file}
    owner.request("DELETE", f"/nodes/{file}", status=204)
    check_view(owner, root, None, username, 0)
    reader.request("DELETE", f"/nodes/{mine}", status=204)
    for item in (empty, leaf):
        owner.request("DELETE", f"/nodes/{item}", status=204)


def check_folder_transfer(owner, reader, username, grantee, root, nested):
    def create(parent, name, size):
        return owner.post("/files", 201, parent_id=parent, name=name, size=size)["id"]

    name = "同名.txt"
    empty = owner.post("/folders", 201, name="Empty", parent_id=nested)["id"]
    owner.request("POST", "/folders", {"name": "Empty", "parent_id": nested}, status=409)
    owner.request("POST", "/folders", {"name": "bad/path", "parent_id": root}, status=400)
    direct, deep = create(root, name, 3), create(nested, name, 7)
    zero, partial = create(nested, "zero", 0), create(root, "unfinished", 1024)
    path = f"/files/{deep}/content"
    chunk(owner, f"/files/{direct}/content", 0, b"abc")
    chunk(owner, path, 0, b"12")
    chunk(owner, f"/files/{partial}/content", 0, b"paused")
    check_view(owner, root, None, username, 3)
    check_offset(owner, path, 2, 7)
    chunk(owner, path, 2, b"34567")
    check_view(owner, root, None, username, 10)
    owner.post(f"/nodes/{root}/shares", username=grantee["username"])
    check_view(reader, root, None, username, 10)
    check_view(reader, nested, root, username, 7)
    check_view(reader, empty, nested, username, 0)

    def export(client, folder):
        result = {}
        for node in client.get(f"/nodes?parent_id={folder}"):
            if node["kind"] == "folder":
                result[node["name"]] = export(client, node["id"])
            elif node["complete"]:
                body = client.request("GET", f"/files/{node['id']}/content")[1]
                assert len(body) == node["size"]
                result[node["name"]] = body
        return result

    tree = {name: b"abc", "nested": {"Empty": {}, name: b"1234567", "zero": b""}}
    assert export(reader, root) == tree
    assert reader.request("GET", path, status=206, Range="bytes=0-1")[1] == b"12"
    owner.request("DELETE", f"/nodes/{root}/shares/{grantee['user_id']}", status=204)
    reader.request("GET", path, status=404, Range="bytes=2-")
    reader.request("HEAD", path, status=404)
    reader.request("GET", f"/nodes?parent_id={nested}", status=404)
    assert export(owner, root) == tree
    check_offset(owner, f"/files/{partial}/content", 6, 1024)
    owner.request("PATCH", f"/nodes/{root}", {"parent_id": empty}, status=409)
    owner.request("PATCH", f"/nodes/{nested}", {"parent_id": None})
    check_view(owner, root, None, username, 3)
    check_view(owner, nested, None, username, 7)
    assert export(owner, nested) == tree["nested"]
    owner.request("PATCH", f"/nodes/{nested}", {"parent_id": root})
    owner.request("DELETE", f"/nodes/{nested}", status=409)
    for item in (partial, direct, deep, zero, empty):
        owner.request("DELETE", f"/nodes/{item}", status=204)
    check_view(owner, root, None, username, 0)


def check_offset(owner, path, offset, length):
    headers, _ = owner.request("HEAD", path)
    assert int(headers["Upload-Offset"]) == offset
    assert int(headers["Upload-Length"]) == length


def chunk(owner, path, offset, data, status=204, *, corrupt=False):
    digest = hashlib.sha256(b"incorrect" if corrupt else data).digest()
    headers, _ = owner.request("PATCH", path, data, status=status, **{
        "Upload-Offset": str(offset),
        "Upload-Checksum": "sha256 " + base64.b64encode(digest).decode(),
    })
    if status == 204:
        assert int(headers["Upload-Offset"]) == offset + len(data)


def check_transfers(owner, reader, folder):
    empty = owner.post("/files", CREATED, name="empty.bin", size=0)
    assert empty["complete"] and empty["size"] == 0
    empty_path = f"/files/{empty['id']}/content"
    assert owner.request("GET", empty_path)[1] == b""
    headers, _ = owner.request("GET", empty_path, status=416, Range="bytes=0-")
    assert headers["Content-Range"] == "bytes */0"
    owner.request("DELETE", f"/nodes/{empty['id']}", status=UPDATED)

    step = 1024 * 1024
    data = secrets.token_bytes(3 * step + 137)
    node = owner.post("/files", CREATED, name="data.bin", size=len(data), parent_id=folder)
    assert node["kind"] == "file" and not node["complete"]
    assert node["size"] == len(data) and node["index_status"] == "disabled"
    file_id = node["id"]
    path = f"/files/{file_id}/content"
    check_offset(owner, path, 0, len(data))
    chunk(reader, path, 0, b"other user", DENIED)
    chunk(owner, path, 0, data[:step])
    chunk(owner, path, 0, b"stale offset", 409)
    chunk(owner, path, step, b"bad checksum", 422, corrupt=True)
    check_offset(owner, path, step, len(data))
    for offset in range(step, len(data), step):
        part = data[offset:offset + step]
        if offset + len(part) == len(data):
            chunk(owner, path, offset, part, 422, corrupt=True)
            assert not owner.get(f"/nodes/{file_id}")["complete"]
            check_offset(owner, path, offset, len(data))
        chunk(owner, path, offset, part)
    check_offset(owner, path, len(data), len(data))
    assert owner.get(f"/nodes/{file_id}")["complete"]
    downloaded = owner.request("GET", path)[1]
    assert hashlib.sha256(downloaded).digest() == hashlib.sha256(data).digest()
    start, end = step - 123, step + 456
    headers, partial = owner.request("GET", path, status=206, Range=f"bytes={start}-{end}")
    assert headers["Content-Range"] == f"bytes {start}-{end}/{len(data)}"
    assert partial == data[start:end + 1]
    for request, start, end in (
        ("bytes=0-0", 0, 0),
        ("bytes=-7", len(data) - 7, len(data) - 1),
        (f"bytes={len(data) - 1}-", len(data) - 1, len(data) - 1),
        (f"bytes={len(data) - 2}-{len(data) + 10}", len(data) - 2, len(data) - 1),
    ):
        headers, part = owner.request("GET", path, status=206, Range=request)
        assert headers["Content-Range"] == f"bytes {start}-{end}/{len(data)}"
        assert int(headers["Content-Length"]) == end - start + 1
        assert part == data[start:end + 1]
    headers, _ = owner.request("GET", path, status=416, Range=f"bytes={len(data)}-")
    assert headers["Content-Range"] == f"bytes */{len(data)}"

    owner.request("PATCH", f"/nodes/{file_id}", {"name": "renamed.bin"}, status=UPDATED)
    assert owner.get(f"/nodes/{file_id}")["name"] == "renamed.bin"
    owner.request("DELETE", f"/nodes/{file_id}", status=UPDATED)
    owner.request("GET", path, status=404)


def fixture(extension, sentence):
    if extension == "txt":
        return sentence.encode()
    if extension == "md":
        return f"# Field notes\n\n{sentence}\n".encode()
    output = BytesIO()
    if extension == "docx":
        doc = Document()
        paragraph = doc.add_paragraph()
        paragraph.add_run(sentence[:7]).bold = True
        paragraph.add_run(sentence[7:] + " Café & 世界")
        doc.save(output)
    elif extension == "pdf":
        page = Canvas(output)
        page.drawString(72, 720, sentence)
        page.save()
    else:
        assert extension == "jpg"
        font = ImageFont.truetype("/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf", 56)
        image = Image.new("RGB", (1400, 290), "white")
        ImageDraw.Draw(image).multiline_text(
            (64, 48), f"Field notes\n{sentence}", font=font, fill="black", spacing=28
        )
        image.save(output, "JPEG", quality=96)
    return output.getvalue()


def wait_ready(owner, file_id):
    deadline = time.monotonic() + 180
    while True:
        node = owner.get(f"/nodes/{file_id}")
        if node["index_status"] == "ready":
            return
        assert node["index_status"] in ("pending", "queued", "processing"), node
        assert time.monotonic() < deadline, f"Indexing timed out: {node}"
        time.sleep(0.3)


def check_hits(hits, node, marker):
    assert hits, f"No results for {node['name']}"
    for hit in hits:
        assert hit["file_id"] == node["id"] and hit["name"] == node["name"], hit
        assert isinstance(hit["score"], (float, int)), hit
    assert any(marker in " ".join(hit["text"].lower().split()) for hit in hits), hits


def check_indexing(owner, folder):
    # All documents match the same query. Only one goes in the shared subtree.
    locations = {
        "txt": ("garden", "kitchen"),
        "md": ("studio", "cellar"),
        "docx": ("hall", "library"),
        "pdf": ("attic", "office"),
        "jpg": ("castle", "tower"),
    }
    automatic, deferred = [], []
    for extension, places in locations.items():
        method = "ocr" if extension == "jpg" else "text"
        suggestion = owner.get(f"/files/index-method?name=notes.{extension}")
        assert suggestion["index_method"] == method, suggestion
        for index_now, place in zip((True, False), places):
            marker = f"silver lantern is in the {place}"
            data = fixture(extension, f"The {marker}.")
            parent = folder if method == "ocr" and not index_now else None
            node = owner.post("/files", CREATED, name=f"{place}.{extension}",
                              size=len(data), parent_id=parent, index=index_now)
            assert node["index_method"] == method, node
            file_id = node["id"]
            chunk(owner, f"/files/{file_id}/content", 0, data)
            uploaded = owner.get(f"/nodes/{file_id}")
            assert uploaded["complete"] and uploaded["parent_id"] == parent, uploaded
            assert (uploaded["index_status"] != "disabled") == index_now, uploaded
            documents = automatic if index_now else deferred
            documents.append((uploaded, marker))
            if parent:
                shared = uploaded, marker, data

    for batch in (automatic, deferred):
        if batch is deferred:
            hits = owner.post("/search", query=QUERY, limit=20)
            assert {hit["file_id"] for hit in hits} == {node["id"] for node, _ in automatic}, hits
            for node, _ in deferred:
                owner.request("POST", f"/files/{node['id']}/index", status=202)
        for node, marker in batch:
            file_id = node["id"]
            wait_ready(owner, file_id)
            hits = owner.post("/search", query=QUERY, file_id=file_id)
            check_hits(hits, node, marker)
            if node["name"].endswith(".docx"):
                assert any("Café & 世界" in hit["text"] for hit in hits), hits
            print(f"Indexed and retrieved {node['name']}")

    node, marker, data = shared
    owner.request("POST", f"/files/{node['id']}/index", status=202)
    wait_ready(owner, node["id"])
    check_hits(owner.post("/search", query=QUERY, file_id=node["id"]), node, marker)
    return node, marker, data


def check_index_edges(owner):
    content = ("A gardener planted flowers at noon. " * 64 +
               "The telescope records the rings of Saturn. " * 17).encode()
    node = owner.post("/files", CREATED, name="long.txt", size=len(content), index=True)
    file_id = node["id"]
    chunk(owner, f"/files/{file_id}/content", 0, content)
    wait_ready(owner, file_id)
    hits = owner.post("/search", query="What does the telescope record?", file_id=file_id, limit=20)
    assert len(hits) > 4 and "Saturn" in hits[0]["text"], hits
    assert any("gardener" in hit["text"] for hit in hits)

    wrong = BytesIO()
    with ZipFile(wrong, "w") as archive:
        archive.writestr("../word/document.xml", "<t>unrelated</t>")
    for name, data in (
        ("broken.docx", wrong.getvalue()),
        ("not_an_image.png", b"/data/something-else.png\n"),
        ("blank.txt", b" \t   \n "),
        ("oversize.txt", b"x" * (1024 * 1024 + 1)),
    ):
        node = owner.post("/files", CREATED, name=name, size=len(data), index=True)
        path = f"/files/{node['id']}/content"
        chunk(owner, path, 0, data)
        deadline = time.monotonic() + 90
        while True:
            status = owner.get(f"/nodes/{node['id']}")["index_status"]
            if status == "failed":
                break
            assert status in ("queued", "processing") and time.monotonic() < deadline, (name, status)
            time.sleep(0.2)
        assert owner.request("GET", path)[1] == data
        assert owner.post("/search", query=QUERY, file_id=node["id"]) == []
    print("Batched embeddings and extraction error handling passed")


def check_preview_and_moves(owner, reader, grantee):
    def folder(name, parent=None):
        return owner.post("/folders", 201, name=name, parent_id=parent)["id"]

    source, target = folder("source"), folder("target")
    nested = folder("nested", source)
    foreign = reader.post("/folders", 201, name="foreign")["id"]
    owner.post(f"/nodes/{target}/shares", username=grantee["username"])
    samples = [b"<script>not a page</script>", b"x" * 262143 + "世界".encode(), b"", b"\xff\xfe"]
    files = []
    for i, data in enumerate(samples):
        item = owner.post("/files", 201, parent_id=source, name=f"{i}.html", size=len(data))["id"]
        files.append(item)
        path = f"/files/{item}/content"
        if data:
            chunk(owner, path, 0, data[:1])
            owner.request("GET", path, status=409, Range="bytes=0-262143")
            chunk(owner, path, 1, data[1:])
        headers, full = owner.request("GET", path)
        assert full == data and int(headers["Content-Length"]) == len(data)
        owner.request("PATCH", f"/nodes/{item}", {"parent_id": target})
        headers, part = reader.request(
            "GET", path, status=206 if data else 416, Range="bytes=0-262143"
        )
        if not data:
            assert headers["Content-Range"] == "bytes */0"
            continue
        assert part == data[:262144] and int(headers["Content-Length"]) == len(part)
        assert headers["Content-Range"] == f"bytes 0-{len(part) - 1}/{len(data)}"
        assert headers["Content-Type"] == "application/octet-stream"
        assert headers["Content-Disposition"].startswith("attachment;")
        assert headers["X-Content-Type-Options"] == "nosniff"
        assert headers["Cache-Control"] == "private, no-store"

    def move(item, parent, status=200):
        owner.request("PATCH", f"/nodes/{item}", {"parent_id": parent}, status=status)

    move(nested, target)
    duplicate = folder("nested", source)
    move(duplicate, target, 409)
    move(duplicate, files[0], 404)
    move(duplicate, foreign, 404)
    assert children(owner, source) == {duplicate}
    assert children(reader, target) == {nested, *files}
    reader.request("PATCH", f"/nodes/{nested}", {"parent_id": foreign}, status=404)
    move(target, nested, 409)
    owner.post(f"/nodes/{files[0]}/shares", username=grantee["username"])
    for item in (nested, files[0]):
        move(item, None)
        assert item in children(owner) and item not in children(reader, target)
    reader.request("GET", f"/nodes/{nested}", status=404)
    assert reader.request("GET", f"/files/{files[0]}/content")[1] == samples[0]
    owner.request("DELETE", f"/nodes/{target}/shares/{grantee['user_id']}", status=204)
    reader.request("GET", f"/files/{files[1]}/content", status=404, Range="bytes=0-262143")
    barrier = Barrier(2)

    def race(pair):
        a, b = pair
        barrier.wait(timeout=5)
        return json.loads(
            owner.request("PATCH", f"/nodes/{a}", {"parent_id": b}, status=(200, 409))[1]
        )

    with ThreadPoolExecutor(2) as pool:
        results = list(pool.map(race, [(source, target), (target, source)]))
    assert sum("error" in result for result in results) == 1
    assert len({source, target} & children(owner)) == 1


def check_capabilities(client, enabled, prefix=""):
    headers, body = client.request("GET", prefix + "/capabilities")
    assert "no-store" in headers["Cache-Control"]
    assert json.loads(body) == {
        "search_v2": True, "chat_v2": True, "node_metadata": True, "ai_enabled": enabled,
    }
    missing = client.post(prefix + "/unmatched-private-probe", 404, query=QUERY)
    assert missing["code"] == "route_not_found"


def check_private_proxy(reader, root, nested, file_id, owner_name, size):
    proxy = Client(reader.token, "downloads")
    check_capabilities(proxy, True, "/private")
    for path in ("/nodes", f"/nodes?parent_id={root}", f"/nodes?parent_id={nested}",
                 f"/nodes/{root}", f"/nodes/{nested}", f"/nodes/{file_id}"):
        headers, body = proxy.request("GET", "/private" + path)
        assert "no-store" in headers["Cache-Control"]
        assert json.loads(body) == reader.get(path)
    check_view(reader, root, None, owner_name, size)
    check_view(reader, nested, root, owner_name, size)
    check_view(reader, file_id, nested, owner_name, None)
    for client, prefix in ((reader, ""), (proxy, "/private")):
        for route, key in (("/v2/search", "hits"), ("/v2/chat", "sources")):
            headers, raw = client.request("POST", prefix + route, {"query": QUERY, "source_limit": 5})
            assert headers["Content-Type"].startswith("application/json")
            result = json.loads(raw)
            assert {hit["file_id"] for hit in result[key]} == {file_id}
            if key == "sources":
                assert result["answer"].strip()
            error = client.post(prefix + route, 404, query=QUERY, file_id=root)
            assert error["code"] == "scope_unavailable"


def check_storage_only():
    guest = Client(host="storage-only")
    client, _, _ = register(guest, "offline-" + secrets.token_hex(6))
    check_capabilities(client, False)
    name = "reader-" + secrets.token_hex(6)
    reader, reader_id, _ = register(guest, name)
    grantee = {"username": name, "user_id": reader_id}
    check_preview_and_moves(client, reader, grantee)
    copies.check_copies(client, reader, grantee, chunk)
    links.check_links(client, reader, grantee, chunk)
    assert client.get("/files/index-method?name=image.png")["index_method"] is None
    data = b"Store without AI"
    fields = {"name": "offline.txt", "size": len(data)}
    client.request("POST", "/files", {**fields, "index": True}, status=503)
    node = client.post("/files", CREATED, **fields)
    path = f"/files/{node['id']}/content"
    chunk(client, path, 0, data)
    assert client.request("GET", path)[1] == data
    client.request("POST", f"/files/{node['id']}/index", status=503)
    scoped.check_disabled(client, node["id"])
    chat.check_disabled(client)
    for endpoint in ("/search", "/chat"):
        client.request("POST", endpoint, {"query": QUERY}, status=503)
    with psycopg2.connect(host="offline-db", dbname="integration", user="postgres",
                          password="integration") as db, db.cursor() as cursor:
        cursor.execute("SELECT publication FROM fileloft_uploads WHERE id = %s", (node["id"],))
        assert cursor.fetchone() == ("published",)
        client.request("DELETE", f"/nodes/{node['id']}", status=204)
        client.request("GET", path, status=404)
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            cursor.execute("""
                SELECT EXISTS (SELECT FROM fileloft_uploads WHERE id = %s),
                       EXISTS (SELECT FROM purge_queue WHERE file_id = %s)
            """, (node["id"], node["id"]))
            if cursor.fetchone() == (False, False):
                break
            time.sleep(0.1)
        else:
            raise TimeoutError("storage-only deletion did not reclaim the payload")
    print("Network-isolated storage without AI passed")


def hidden(reader, file_id):
    reader.request("GET", f"/nodes/{file_id}", status=DENIED)
    reader.request("GET", f"/files/{file_id}/content", status=DENIED)
    reader.request("HEAD", f"/files/{file_id}/content", status=DENIED)
    for endpoint in ("/search", "/chat"):
        reader.request("POST", endpoint, {"query": QUERY, "file_id": file_id}, status=404)
    assert reader.post("/search", query=QUERY, limit=20) == []
    assert reader.post("/chat", query=QUERY)["sources"] == []


def visible(reader, node, marker, data):
    file_id = node["id"]
    assert reader.get(f"/nodes/{file_id}")["owner_id"] == node["owner_id"]
    assert reader.request("GET", f"/files/{file_id}/content")[1] == data
    check_hits(reader.post("/search", query=QUERY, limit=20), node, marker)
    chat = reader.post("/chat", query=QUERY)
    check_hits(chat["sources"], node, marker)
    assert isinstance(chat["answer"], str) and marker.split()[-1] in chat["answer"].lower(), chat


def read_only(reader, file_id, owner_name):
    path = f"/nodes/{file_id}"
    reader.request("PATCH", path, {"name": "stolen.jpg"}, status=DENIED)
    reader.request("DELETE", path, status=DENIED)
    reader.request("POST", f"/files/{file_id}/index", status=DENIED)
    reader.request("POST", f"{path}/shares", {"username": owner_name}, status=DENIED)


def check_sharing(owner, reader, owner_name, grantee, root, nested, shared):
    node, marker, data = shared
    file_id = node["id"]
    assert children(reader) == set()
    reader.request("GET", f"/nodes?parent_id={root}", status=DENIED)
    hidden(reader, file_id)
    reader.request("GET", f"/nodes/{file_id}/shares", status=DENIED)
    read_only(reader, file_id, owner_name)

    for target in (file_id, root):
        grants = f"/nodes/{target}/shares"
        grant = owner.post(grants, CREATED, username=grantee["username"])
        assert grant == grantee and owner.get(grants) == [grantee]
        visible(reader, node, marker, data)
        read_only(reader, file_id, owner_name)
        if target == file_id:
            reader.request("GET", f"/nodes?parent_id={nested}", status=DENIED)
        else:
            check_private_proxy(reader, root, nested, file_id, owner_name, len(data))
            assert children(reader, root) == {nested}
            assert children(reader, nested) == {file_id}
            reader.request("POST", "/folders", {"name": "new", "parent_id": root}, status=DENIED)
            reader.request("POST", "/files", {"name": "new", "parent_id": nested, "size": 1}, status=DENIED)
            path = f"/nodes/{file_id}"
            owner.request("PATCH", path, {"parent_id": None}, status=UPDATED)
            assert file_id in children(owner) and not children(reader, nested)
            hidden(reader, file_id)
            owner.request("PATCH", path, {"parent_id": nested}, status=UPDATED)
            check_hits(reader.post("/search", query=QUERY), node, marker)

        owner.request("DELETE", f"{grants}/{grantee['user_id']}", status=UPDATED)
        assert owner.get(grants) == []
        hidden(reader, file_id)
        reader.request("GET", f"/nodes?parent_id={nested}", status=DENIED)
        assert children(reader) == set()


def main():
    scoped.start_vector_proxy()
    chat.start_chat_proxy()
    wait_for_services()
    guest = Client()
    guest.request("GET", "/nodes", status=401)
    guest.request("GET", "/capabilities", status=401)
    suffix = secrets.token_hex(5)
    owner_name, reader_name = "a" + suffix, "b" + suffix
    owner, owner_id, credentials = register(guest, owner_name)
    reader, reader_id, _ = register(guest, reader_name)
    assert owner_id != reader_id
    check_capabilities(owner, True)
    check_tokens(guest, owner, reader, credentials)
    check_expiry(guest, owner, credentials)
    check_browser(guest, credentials)
    print("Authentication, token rotation, replay, device revocation and cookie mode passed")
    check_storage_only()
    no_links = Client(host="no-links")
    check_registration(no_links)
    links.check_disabled(no_links, register)

    folder = owner.post("/folders", CREATED, name="notes")
    root = folder["id"]
    assert folder["kind"] == "folder" and folder["owner_id"] == owner_id
    assert children(owner) == {root}
    owner.request("PATCH", f"/nodes/{root}", {"name": "archive"}, status=UPDATED)
    assert owner.get(f"/nodes/{root}")["name"] == "archive"
    nested = owner.post("/folders", CREATED, name="nested", parent_id=root)["id"]
    assert children(owner, root) == {nested}
    owner.request("PATCH", f"/nodes/{root}", {"parent_id": nested}, status=409)
    owner.request("DELETE", f"/nodes/{root}", status=409)
    grantee = {"user_id": reader_id, "username": reader_name}
    check_folder_sizes(owner, reader, owner_name, grantee, root, nested)
    check_transfers(owner, reader, nested)
    print("Folder operations and resumable binary transfers passed")

    shared = check_indexing(owner, nested)
    check_index_edges(owner)
    check_sharing(owner, reader, owner_name, grantee, root, nested, shared)
    for node_id in (shared[0]["id"], nested, root):
        owner.request("DELETE", f"/nodes/{node_id}", status=UPDATED)
        owner.request("GET", f"/nodes/{node_id}", status=404)
    print("Direct and inherited access, revocation, search and chat passed")
    scoped.check_scoped(guest, owner, reader, grantee, chunk, wait_ready)
    chat.check_chat(guest, owner, reader, grantee, chunk, wait_ready)
    scoped.check_v2(guest, owner, reader, grantee, chunk, wait_ready)
    copies.check_copies(owner, reader, grantee, chunk, wait_ready)
    links.check_links(owner, reader, grantee, chunk)
    with open("/certs/status.log", encoding="ascii") as log:
        records = log.read().splitlines()
        assert {"401", "404", "206", "200"} <= set(records)
        assert all(len(line) == 3 and line.isdigit() for line in records)
    check_rate_limit(guest)
    print("Rate limiting passed")


if __name__ == "__main__":
    main()
