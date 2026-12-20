import base64
import hashlib
import json
import secrets
import time
from http.client import HTTPConnection, HTTPException
from io import BytesIO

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
    def __init__(self, token=None):
        self.token = token

    def request(self, method, path, body=None, *, status=200, **headers):
        if self.token:
            headers["Authorization"] = f"Bearer {self.token}"
        if isinstance(body, dict):
            headers["Content-Type"] = "application/json"
            body = json.dumps(body).encode()
        elif isinstance(body, bytes):
            headers["Content-Type"] = "application/octet-stream"

        connection = HTTPConnection("api", 3000, timeout=180)
        try:
            connection.request(method, path, body, headers)
            response = connection.getresponse()
            expected = (status,) if isinstance(status, int) else status
            assert response.status in expected, (
                f"{method} {path}: expected {expected}, got {response.status}: "
                f"{response.read(512)!r}"
            )
            return response.headers, response.read()
        finally:
            connection.close()

    def get(self, path):
        return json.loads(self.request("GET", path)[1])

    def post(self, path, status=200, **fields):
        return json.loads(self.request("POST", path, fields, status=status)[1])


def register(guest, username):
    credentials = {"username": username, "password": secrets.token_hex(16)}
    session = guest.post("/auth/register", CREATED, **credentials)
    assert session["username"] == username and session["user_id"] and session["token"]
    client = Client(session["token"])
    client.request("POST", "/auth/logout", status=204)
    client.request("GET", "/nodes", status=401)
    guest.request("POST", "/auth/login", {**credentials, "password": "wrong-password"}, status=401)
    login = guest.post("/auth/login", **credentials)
    assert login["username"] == username and login["user_id"] == session["user_id"]
    assert login["token"] and login["token"] != session["token"]
    return Client(login["token"]), login["user_id"]


def children(client, parent=None):
    nodes = client.get(f"/nodes?parent_id={parent}" if parent else "/nodes")
    return {node["id"] for node in nodes}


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
    assert owner.request("GET", f"/files/{empty['id']}/content")[1] == b""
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
        chunk(owner, path, offset, data[offset:offset + step])
    check_offset(owner, path, len(data), len(data))
    assert owner.get(f"/nodes/{file_id}")["complete"]
    downloaded = owner.request("GET", path)[1]
    assert hashlib.sha256(downloaded).digest() == hashlib.sha256(data).digest()
    start, end = step - 123, step + 456
    headers, partial = owner.request("GET", path, status=206, Range=f"bytes={start}-{end}")
    assert headers["Content-Range"] == f"bytes {start}-{end}/{len(data)}"
    assert partial == data[start:end + 1]
    owner.request("GET", path, status=416, Range=f"bytes={len(data)}-")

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
        doc.add_paragraph(sentence)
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
            check_hits(owner.post("/search", query=QUERY, file_id=file_id), node, marker)
            print(f"Indexed and retrieved {node['name']}")

    node, marker, data = shared
    owner.request("POST", f"/files/{node['id']}/index", status=202)
    wait_ready(owner, node["id"])
    check_hits(owner.post("/search", query=QUERY, file_id=node["id"]), node, marker)
    return node, marker, data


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
    wait_for_services()
    guest = Client()
    guest.request("GET", "/nodes", status=401)
    suffix = secrets.token_hex(5)
    owner_name, reader_name = "a" + suffix, "b" + suffix
    owner, owner_id = register(guest, owner_name)
    reader, reader_id = register(guest, reader_name)
    assert owner_id != reader_id
    print("Authentication passed")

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
    check_transfers(owner, reader, nested)
    print("Folder operations and resumable binary transfers passed")

    shared = check_indexing(owner, nested)
    grantee = {"user_id": reader_id, "username": reader_name}
    check_sharing(owner, reader, owner_name, grantee, root, nested, shared)
    for node_id in (shared[0]["id"], nested, root):
        owner.request("DELETE", f"/nodes/{node_id}", status=UPDATED)
        owner.request("GET", f"/nodes/{node_id}", status=404)
    print("Direct and inherited access, revocation, search and chat passed")


if __name__ == "__main__":
    main()
