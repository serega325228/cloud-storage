import base64
import hashlib
import json
import secrets
import ssl
from contextlib import closing
from datetime import datetime
from http.client import HTTPSConnection, IncompleteRead
from io import BytesIO
from urllib.parse import urlsplit
from uuid import uuid4
from zipfile import ZipFile

import psycopg2


def check_disabled(guest, register):
    owner, _, _ = register(guest, "owner" + secrets.token_hex(4))
    reader, _, _ = register(guest, "reader" + secrets.token_hex(4))
    folder = owner.post("/folders", 201, name="Private")["id"]
    file = owner.post("/files", 201, name="empty", size=0, parent_id=folder)["id"]
    with psycopg2.connect(host="no-links-db", dbname="integration", user="postgres",
                          password="integration") as db, db.cursor() as cursor:
        for node in (folder, file):
            path = f"/nodes/{node}/links"
            headers, body = owner.request("GET", path)
            assert headers["Public-Link-Creation"] == "disabled" and json.loads(body) == []
            guest.request("POST", path, {}, status=401)
            for options in ({}, {"password": secrets.token_hex(16)}):
                assert owner.post(path, 403, **options) == {
                    "code": "public_links_disabled",
                    "error": "Public link creation is disabled on this server",
                }
            cursor.execute("SELECT count(*) FROM share_links WHERE node_id = %s", (node,))
            assert cursor.fetchone() == (0,)

        # Simulate a link issued before the download origin was removed.
        link_id = str(uuid4())
        cursor.execute("""
            INSERT INTO share_links(id, node_id, token_digest, expires_at)
            VALUES (%s, %s, %s, now() + interval '1 day')
        """, (link_id, file, secrets.token_bytes(32)))

    path = f"/nodes/{file}/links"
    reader.request("GET", path, status=404)
    reader.request("DELETE", f"{path}/{link_id}", status=404)
    headers, body = owner.request("GET", path)
    assert headers["Public-Link-Creation"] == "disabled"
    existing, = json.loads(body)
    assert existing["id"] == link_id
    owner.request("DELETE", f"{path}/{link_id}", status=204)
    assert owner.get(path) == []
    print("Disabled public link creation, owner listing and revocation passed")


def check_links(owner, reader, grantee, chunk):
    host, db_host = {
        "api": ("ai-links.test", "postgres"),
        "storage-only": ("links.test", "offline-db"),
    }[owner.host]
    tls = ssl.create_default_context(cafile="/certs/ca.crt")
    password = secrets.token_hex(16) + ":é"
    management = type(owner)(owner.token, "downloads") if owner.host == "api" else owner

    def issue(node, **options):
        headers, body = management.request("POST", f"/nodes/{node}/links", options,
                                      status=201, Host="untrusted.example")
        assert "no-store" in headers["Cache-Control"]
        metadata = json.loads(body)
        target = urlsplit(metadata.pop("url"))
        assert target.scheme == "https" and target.netloc == host
        assert not target.query and not target.fragment
        empty, prefix, key, action = target.path.split("/")
        assert (empty, prefix, action) == ("", "s", "download")
        assert len(base64.urlsafe_b64decode(key + "=")) == 32
        assert set(metadata) == {"id", "created_at", "expires_at", "password_required"}
        assert metadata["password_required"] == ("password" in options)
        duration = datetime.fromisoformat(metadata["expires_at"]) - datetime.fromisoformat(metadata["created_at"])
        assert duration.total_seconds() == 86400 * options.get("expires_in_days", 7)
        headers, body = management.request("GET", f"/nodes/{node}/links")
        assert headers["Public-Link-Creation"] == "enabled"
        assert metadata in json.loads(body)
        return metadata["id"], target.path

    def request(path, status=200, *, user="guest", secret=None, **headers):
        if secret is not None:
            encoded = base64.b64encode(f"{user}:{secret}".encode()).decode()
            headers["Authorization"] = "Basic " + encoded
        # Never pass the private client (or its request-target diagnostics) a public URL.
        with closing(HTTPSConnection(host, context=tls, timeout=30)) as conn:
            conn.request("GET", path, headers=headers)
            response = conn.getresponse()
            assert response.status == status, (status, response.status)
            h = response.headers
            assert "Set-Cookie" not in h and "Location" not in h
            assert h["Cache-Control"] == "private, no-store"
            assert h["Referrer-Policy"] == "no-referrer"
            assert h["X-Content-Type-Options"] == "nosniff"
            if status in (200, 206):
                assert h["Content-Disposition"].startswith("attachment;")
            payload = response.read()
            for identity in (root_view["owner_id"], root_view["owner_username"]):
                assert identity not in str(h) and identity.encode() not in payload
            return h, payload

    def folder(name, parent=None):
        return owner.post("/folders", 201, name=name, parent_id=parent)["id"]

    def file(name, parent, size):
        return owner.post("/files", 201, name=name, parent_id=parent, size=size)["id"]

    def delete(node):
        owner.request("DELETE", f"/nodes/{node}", status=(200, 204))

    def archive(expected):
        headers, data = request(zip_path, Range="bytes=0-4")
        assert headers["Content-Type"] == "application/zip"
        assert headers["Accept-Ranges"] == "none" and "Content-Range" not in headers
        with ZipFile(BytesIO(data)) as z:
            assert sorted(z.namelist()) == sorted(expected)
            for name, value in expected.items():
                assert z.read(name) == value
                assert z.getinfo(name).is_dir() == name.endswith("/")

    root = folder("Public")
    root_view = owner.get(f"/nodes/{root}")
    nested = folder("Café", root)
    empty = folder("Empty", nested)
    zero = file("zero", nested, 0)
    data = secrets.token_bytes(272145)
    node = file("example.html", nested, len(data))
    links = f"/nodes/{node}/links"
    chunk(owner, f"/files/{node}/content", 0, data[:100])
    owner.request("POST", links, {}, status=409)
    zip_id, zip_path = issue(root)
    tree = {"Public/": b"", "Public/Café/": b"", "Public/Café/Empty/": b"", "Public/Café/zero": b""}
    archive(tree)
    chunk(owner, f"/files/{node}/content", 100, data[100:])
    archive({**tree, "Public/Café/example.html": data})
    for invalid in ({"expires_in_days": days} for days in (0, 2, 31, None)):
        owner.request("POST", links, invalid, status=400)
    for invalid in ({"password": None}, {"password": "   "}, {"password": "x" * 1025}, {"typo": True}):
        owner.request("POST", links, invalid, status=400)
    assert owner.get(links) == []
    link_id, path = issue(node, expires_in_days=1, password=password)
    second_id, second_path = issue(node, expires_in_days=30, password=password)
    challenge = request(path, 401)[0]["WWW-Authenticate"]
    assert challenge.startswith('Basic realm="')
    assert request(second_path, 401)[0]["WWW-Authenticate"] != challenge
    request(path, 401, user=grantee["username"], secret=password)
    request(path, 401, secret="incorrect")
    headers, payload = request(path, secret=password)
    assert headers["Content-Type"] == "application/octet-stream" and payload == data
    headers, payload = request(path, 206, secret=password, Range="bytes=19-999999")
    assert payload == data[19:] and int(headers["Content-Length"]) == len(payload)
    assert headers["Content-Range"] == f"bytes 19-{len(data)-1}/{len(data)}"
    headers, _ = request(path, 416, secret=password, Range=f"bytes={len(data)}-")
    assert headers["Content-Range"] == f"bytes */{len(data)}"
    request("/s/invalid/download", 404)
    request("/nodes", 404)
    key = path.split("/")[2]
    type(owner)(key, owner.host).request("GET", f"/files/{node}/content", status=401)
    owner.request("DELETE", f"/nodes/{root}/links/{link_id}", status=404)
    owner.request("DELETE", f"{links}/{zip_id}", status=404)
    owner.post(f"/nodes/{root}/shares", (200, 201), username=grantee["username"])
    assert reader.request("GET", f"/files/{node}/content")[1] == data
    reader.request("GET", links, status=404)
    reader.request("POST", links, {}, status=404)
    missing = f"/nodes/{uuid4()}/links"
    owner.request("GET", missing, status=404)
    owner.request("POST", missing, {}, status=404)
    reader.request("DELETE", f"{links}/{link_id}", status=404)
    owner.request("DELETE", f"/nodes/{root}/shares/{grantee['user_id']}", status=204)
    reader.request("GET", f"/files/{node}/content", status=404)
    assert request(path, secret=password)[1] == data

    # Expire the row directly; the request must not wait for periodic cleanup.
    with psycopg2.connect(host=db_host, dbname="integration", user="postgres",
                          password="integration") as db, db.cursor() as cursor:
        cursor.execute("SELECT token_digest, password_hash FROM share_links WHERE id = %s", (link_id,))
        digest, hashed = cursor.fetchone()
        assert bytes(digest) == hashlib.sha256(key.encode()).digest()
        assert hashed.startswith("$argon2id$")
        cursor.execute("SELECT password_hash FROM share_links WHERE id = %s", (second_id,))
        assert cursor.fetchone()[0] != hashed
        cursor.execute("UPDATE share_links SET expires_at = now() WHERE id = %s", (link_id,))
    request(path, 404, secret=password)
    assert [row["id"] for row in owner.get(links)] == [second_id]
    owner.request("DELETE", f"{links}/{second_id}", status=204)
    request(second_path, 404)
    assert not owner.get(links)

    _, plain = issue(node)
    owner.request("PATCH", f"/nodes/{node}", {"parent_id": None}, status=(200, 204))
    archive(tree)
    assert request(plain)[1] == data
    delete(node)
    request(plain, 404)
    delete(zero)
    delete(empty)
    delete(nested)
    unsafe = folder("CON", root)
    request(zip_path, 409)
    delete(unsafe)
    archive({"Public/": b""})

    # Larger than the socket buffers: while the client stops reading the first
    # entry, revoke the link. A second entry must not be sent afterwards.
    block = bytes(12 * 1024 * 1024)
    large = []
    for name in ("first", "second"):
        item = file(name, root, len(block))
        large.append(item)
        chunk(owner, f"/files/{item}/content", 0, block)
    with closing(HTTPSConnection(host, context=tls, timeout=30)) as conn:
        conn.request("GET", zip_path)
        response = conn.getresponse()
        assert response.status == 200 and response.read(4) == b"PK\x03\x04"
        owner.request("DELETE", f"/nodes/{root}/links/{zip_id}", status=204)
        try:
            rest = response.read()
        except IncompleteRead as interrupted:
            rest = interrupted.partial
        assert len(rest) < len(block) + 4096
    request(zip_path, 404)
    for item in large:
        delete(item)
    _, final = issue(root)
    delete(root)
    request(final, 404)
    print("HTTPS public downloads, protected links, expiry, ZIP membership and revocation passed")
