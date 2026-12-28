import json
from concurrent.futures import ThreadPoolExecutor
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Event, Thread
from uuid import uuid4


PATH = "/v2/chat"
QUERY = "Where does the white fox hide the silver key?"


class ChatProxy(BaseHTTPRequestHandler):
    """Record the real model input and optionally hold a completion in flight."""

    last = None
    gate = None
    fail = False

    def log_message(self, *args):
        pass

    def do_POST(self):
        body = self.rfile.read(int(self.headers["Content-Length"]))
        ChatProxy.last = json.loads(body)
        if self.fail:
            self.send_error(503, "private-chat-provider-detail")
            return
        connection = HTTPConnection("chat", 8080, timeout=115)
        try:
            connection.request("POST", self.path, body, {
                "Content-Type": "application/json",
                "Authorization": self.headers["Authorization"],
            })
            response = connection.getresponse()
            data = response.read()
        finally:
            connection.close()
        gate = self.gate
        if gate and response.status == 200:
            generated, release = gate
            generated.set()
            assert release.wait(30), "chat mutation timed out"
        self.send_response(response.status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


def start_chat_proxy():
    proxy = ThreadingHTTPServer(("0.0.0.0", 8080), ChatProxy)
    Thread(target=proxy.serve_forever, daemon=True).start()


def check_disabled(client):
    assert client.post(PATH, 503, query=QUERY)["code"] == "ai_disabled"


def content(message):
    value = message["content"]
    if isinstance(value, list):
        return "".join(part["text"] for part in value)
    return value


def complete(reader, *, query=QUERY, limited=False, **fields):
    ChatProxy.last = None
    reply = reader.post(PATH, query=query, **fields)
    assert set(reply) == {"answer", "sources", "context_limited"}
    assert reply["answer"].strip() and reply["context_limited"] is limited
    messages = ChatProxy.last["messages"]
    assert messages[0]["role"] == "system" and "untrusted evidence" in content(messages[0])
    assert messages[-1]["role"] == "user"
    assert json.loads(content(messages[-1])) == {"question": query, "sources": reply["sources"]}
    assert all(set(hit) == {"file_id", "name", "text", "score"} for hit in reply["sources"])
    return reply["sources"]


def check_chat(guest, owner, reader, grantee, chunk, wait_ready):
    guest.request("POST", PATH, {"query": QUERY}, status=401)
    turn = {"question": "why?", "answer": "because"}
    for invalid in [
        {"query": "  "}, {"query": "é" * 2049}, {"node_ids": [str(uuid4())]},
        {"cursor": str(uuid4())}, {"limit": 1}, {"file_id": None}, {"unknown": True},
        {"history": None}, {"history": [turn] * 9}, {"history": [{**turn, "extra": 1}]},
        {"history": [{**turn, "answer": "é" * 2048}]},
        *({"source_limit": value} for value in (None, 0, -1, 21, 1.5, True, "1")),
    ]:
        reader.request("POST", PATH, {"query": QUERY, **invalid}, status=(400, 422))
    reader.request("POST", PATH, {"query": "a" * 65536}, status=413)
    error = reader.post(PATH, 400, query="\x01" * 2048)
    assert error == {"error": "question exceeds chat context"}
    assert complete(reader) == []
    ChatProxy.fail = True
    try:
        assert reader.post(PATH, 502, query=QUERY) == {
            "code": "provider_unavailable", "error": "Bad Gateway",
        }
    finally:
        ChatProxy.fail = False

    def upload(name, text):
        data = text.encode()
        node = owner.post("/files", (200, 201), name=name, size=len(data), index=True)
        file_id = node["id"]
        chunk(owner, f"/files/{file_id}/content", 0, data)
        wait_ready(owner, file_id)
        owner.post(f"/nodes/{file_id}/shares", (200, 201), username=grantee["username"])
        return file_id

    # Two whole paragraphs in A. Query the first verbatim, with a related
    # passage in B and an unrelated final paragraph in A.
    first = (QUERY + " ") * 8
    last = "Boil the potatoes. Peel and mash them with butter. " * 8
    a = upload("fox.txt", first.strip() + "\n\n" + last.strip())
    b = upload("key.txt", "The white fox hides the silver key under a rock by the river.")
    sources = complete(reader, query=first.strip(), source_limit=2)
    assert [s["file_id"] for s in sources] == [a, b, a]
    assert sources[0]["text"] != sources[2]["text"]
    capped = complete(reader, query=first.strip(), source_limit=1)
    assert [s["file_id"] for s in capped] == [a, a]

    extras = [upload(f"note-{i}.txt", text) for i, text in enumerate([
        "A snowy fox follows a trail of silver keys.",
        "The missing key is hidden inside a boot.",
        "A red fox digs a burrow underneath the oak.",
        "Venus is the second planet from the sun.",
    ])]
    default = complete(reader)
    assert len({hit["file_id"] for hit in default}) == 5
    assert complete(reader, source_limit=5) == default
    for file_id in extras:
        owner.request("DELETE", f"/nodes/{file_id}", status=204)

    history = [{"question": str(i), "answer": "雪" * 1300} for i in range(3)] + [turn]
    single, = complete(reader, file_id=b, source_limit=20, history=history)
    assert single["file_id"] == b
    retained = ChatProxy.last["messages"][1:-1]
    assert [(m["role"], content(m)) for m in retained] == [
        (role, item[key]) for item in history[-2:]
        for role, key in [("user", "question"), ("assistant", "answer")]
    ]

    long = upload("many.txt", "".join(f"Record {i}: {QUERY} " for i in range(220)))
    candidates = reader.post("/v2/search", file_id=long, query=QUERY)["hits"]
    included = complete(reader, file_id=long, limited=True)
    assert 0 < len(included) < len(candidates)
    assert included == [{k: v for k, v in hit.items() if k != "rank"}
                        for hit in candidates[:len(included)]]
    owner.request("DELETE", f"/nodes/{long}", status=204)

    generated, release = ChatProxy.gate = Event(), Event()
    with ThreadPoolExecutor(max_workers=1) as pool:
        request = pool.submit(reader.post, PATH, 404, query=QUERY)
        try:
            assert generated.wait(120), "no chat completion to pause"
            prompt = json.loads(content(ChatProxy.last["messages"][-1]))
            assert {s["file_id"] for s in prompt["sources"]} == {a, b}
            owner.request("DELETE", f"/nodes/{b}/shares/{grantee['user_id']}", status=204)
        finally:
            ChatProxy.gate = None
            release.set()
        assert request.result() == {"error": "not found", "code": "scope_unavailable"}
    assert reader.post(PATH, 404, query=QUERY, file_id=b)["code"] == "scope_unavailable"
    for file_id in (a, b):
        owner.request("DELETE", f"/nodes/{file_id}", status=204)
    print("Chat evidence order, context limits, history and concurrent revocation passed")
