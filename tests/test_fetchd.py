import json
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

import fetchd

CID = "bafkreibwjuzzns6yf4wytfr5nk6vujb4yja4iejff2k76nshn2z5jkmiy4"


def zpad_hex(n):
    return f"{n:064x}"


def enc_str(s):
    raw = s.encode()
    pad = (32 - len(raw) % 32) % 32
    return zpad_hex(len(raw)) + raw.hex() + "00" * pad


def flap_data(ts=1770000000, token="0x000000000000000000000000000000000000abcd",
              name="Name", symbol="SYM", meta="ipfs://" + CID):
    head_len = 7 * 32
    chunks = [enc_str(name), enc_str(symbol), enc_str(meta)]
    offsets = []
    pos = head_len
    for c in chunks:
        offsets.append(pos)
        pos += len(c) // 2
    words = [
        zpad_hex(ts),
        zpad_hex(0),
        zpad_hex(1),
        zpad_hex(int(token, 16)),
        zpad_hex(offsets[0]),
        zpad_hex(offsets[1]),
        zpad_hex(offsets[2]),
    ]
    return "0x" + "".join(words) + "".join(chunks)


def test_cid_from_ref():
    assert fetchd.cid_from_ref("ipfs://" + CID) == CID
    assert fetchd.cid_from_ref("https://ipfs.io/ipfs/" + CID + "?x=1") == CID
    assert fetchd.cid_from_ref(CID) == CID
    assert fetchd.cid_from_ref("https://cdn.example.com/a.png") == ""
    assert fetchd.cid_from_ref("") == ""
    assert fetchd.split_ipfs_ref("ipfs://" + CID + "/dir/icon.png?x=1") == (CID, "/dir/icon.png")


def test_looks_like_image():
    assert fetchd.looks_like_image(b"\xff\xd8\xff\xe0" + b"0" * 100)
    assert fetchd.looks_like_image(b"\x89PNG\r\n\x1a\n" + b"0" * 100)
    assert fetchd.looks_like_image(b"not really", "image/png")
    assert not fetchd.looks_like_image(b"not an image")
    assert not fetchd.looks_like_image(b"")


def test_flap_log_decode():
    token = "0x000000000000000000000000000000000000abcd"
    ev = {
        "transactionHash": "0xabc",
        "logIndex": "0x2",
        "data": flap_data(token=token),
    }
    cand = fetchd.flap_candidate_from_log(ev)
    assert cand is not None
    assert cand.chain == "bsc"
    assert cand.token.lower() == token
    assert cand.symbol == "SYM"
    assert cand.metadata_ref == "ipfs://" + CID
    assert cand.event_key == "0xabc:0x2"


def test_store_image_and_token_roundtrip(tmp_path):
    store = fetchd.Store(str(tmp_path / "state.sqlite"))
    cand = fetchd.Candidate("test", "solana", "mint", "mint", "SYM", image_ref=CID)
    key = fetchd.image_key(CID)
    store.image_done(key, "ok", cid=CID, nbytes=123, source_url=CID)
    store.token_done(cand, key, "ok", cid=CID, source_url=CID)
    row = store.token_get("solana", "MINT")
    assert row["cid"] == CID
    assert row["status"] == "ok"
    assert store.image_row(key)[0] == "ok"
    assert store.recent_images(1)[0]["cid"] == CID


def test_candidate_dedupe(tmp_path):
    store = fetchd.Store(str(tmp_path / "state.sqlite"))
    assert not store.candidate_seen("a:1")
    assert store.candidate_seen("a:1")


def test_processor_ipfs_pin_smoke(tmp_path):
    import threading
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

    body = b"\xff\xd8\xff\xe0" + b"x" * 100
    pins = []

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            return

        def do_GET(self):
            if self.path.startswith("/ipfs/"):
                self.send_response(200)
                self.send_header("content-type", "image/jpeg")
                self.end_headers()
                self.wfile.write(body)
            else:
                self.send_response(404)
                self.end_headers()

        def do_POST(self):
            if "block/stat" in self.path:
                self.send_response(500)
                self.end_headers()
            elif "pin/add" in self.path:
                pins.append(self.path)
                self.send_response(200)
                self.end_headers()
                self.wfile.write(b"{}")
            else:
                self.send_response(404)
                self.end_headers()

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    base = f"http://127.0.0.1:{server.server_port}"
    try:
        store = fetchd.Store(str(tmp_path / "state.sqlite"))
        args = make_args(base)
        cand = fetchd.Candidate("test", "solana", "mint", "mint", "SYM",
                                image_ref="ipfs://" + CID)
        fetchd.Processor(args, store).process(cand)
        row = store.token_get("solana", "mint")
        assert row["status"] == "ok"
        assert row["cid"] == CID
        assert pins
    finally:
        server.shutdown()


def make_args(base, gateways=()):
    from types import SimpleNamespace
    return SimpleNamespace(ipfs_api=base, ipfs_gateway=base, race_timeout=2, meta_timeout=2,
                           fetch_timeout=2, ipfs_fallback_gateways=list(gateways), pin_wait=2,
                           pin_rescue_wait=0.2, retry_fast=[0.5, 1], retry_max=2, retry_delay=15)


def test_public_url_guard():
    assert fetchd.public_url_error("http://127.0.0.1:8080/x") == "non_public_ip"
    assert fetchd.public_url_error("http://localhost/x") == "non_public_ip"
    assert fetchd.public_url_error("file:///etc/passwd") == "bad_url"
    assert fetchd.http_get("http://127.0.0.1:9/", untrusted=True).error == "non_public_ip"


def test_fetch_ipfs_accepts_mixed_candidate_shapes(tmp_path, monkeypatch):
    from types import SimpleNamespace

    def fake_http_get(url, timeout=1, max_bytes=1024, untrusted=False):
        return fetchd.FetchResult(0, b"", 1, "offline")

    monkeypatch.setattr(fetchd, "http_get", fake_http_get)
    store = fetchd.Store(str(tmp_path / "state.sqlite"))
    args = SimpleNamespace(ipfs_api="", ipfs_gateway="http://node", race_timeout=0.01,
                           fetch_timeout=1, ipfs_fallback_gateways=["http://fallback"])
    proc = fetchd.Processor(args, store)
    result = proc.fetch_ipfs(CID, "https://ipfs.io/ipfs/" + CID, "https://upstream")
    assert result.status == 0
    assert result.error == "offline"


def raw_cid(data):
    import base64
    import hashlib
    raw = b"\x01\x55\x12\x20" + hashlib.sha256(data).digest()
    return "b" + base64.b32encode(raw).decode().lower().rstrip("=")


def car_bytes(blocks):
    def varint(n):
        out = bytearray()
        while True:
            b = n & 0x7F
            n >>= 7
            out.append(b | (0x80 if n else 0))
            if not n:
                return bytes(out)
    header = b"\xa2eroots\x80gversion\x01"
    body = varint(len(header)) + header
    for cid_bin, data in blocks:
        body += varint(len(cid_bin) + len(data)) + cid_bin + data
    return body


def test_decode_cid_kinds():
    assert fetchd.decode_cid("bafkreiafbz2mckys6fnnllcj3bepycoyevx62dngkw5yf7akmli4tsdekq")[0] == fetchd.CODEC_RAW
    assert fetchd.decode_cid("bafybeihjxsrmacxcdfwrpqhkwsyb5dp3qp3tmrw24ao3673fo3o4vmvwbq")[0] == fetchd.CODEC_DAG_PB
    assert fetchd.decode_cid("QmPyiCR3tqeWxco6Ks6yHVWwgFtVXtBePnvqt2hiSpbVWB")[0] == fetchd.CODEC_DAG_PB
    assert fetchd.decode_cid("not-a-cid") is None
    data = b"hello ipfs"
    parsed = fetchd.decode_cid(raw_cid(data))
    assert fetchd.verify_block(parsed, data)
    assert not fetchd.verify_block(parsed, data + b"!")


def test_verify_car():
    import hashlib
    data = b"\x89PNG\r\n\x1a\n" + b"p" * 50
    cid_bin = b"\x01\x55\x12\x20" + hashlib.sha256(data).digest()
    want = fetchd.decode_cid(raw_cid(data))
    assert fetchd.verify_car(car_bytes([(cid_bin, data)]), want) == ""
    assert fetchd.verify_car(car_bytes([(cid_bin, data + b"x")]), want) == "car_bad_block"
    other = b"other"
    other_bin = b"\x01\x55\x12\x20" + hashlib.sha256(other).digest()
    assert fetchd.verify_car(car_bytes([(other_bin, other)]), want) == "car_missing_root"
    assert fetchd.verify_car(b"\x05ab", want).startswith("car_")


def test_shrine_candidate():
    ev = {"type": "new_launch", "protocol": "FLAP", "token": "0xE1537D755e24f4f8C5e055ED26Cd4593a4E1bF88",
          "symbol": "SBAK", "txHash": "0xf818", "timestamp": 1796972618,
          "meta": "bafkreiaewmxkwvkab7ef6fmmojianmz4yawo6sip33bnnl7y2wtk2fclp4"}
    cand = fetchd.shrine_candidate(ev)
    assert cand.chain == "bsc" and cand.token == ev["token"].lower()
    assert cand.metadata_ref == ev["meta"] and cand.upstream_gateway == fetchd.FLAP_GATEWAY
    assert cand.event_ts == 1796972618
    assert fetchd.shrine_candidate({**ev, "meta": "https://example.com/m.json", "metaUri": ""}) is None
    assert fetchd.shrine_candidate({**ev, "type": "graduated"}) is None


def test_cross_source_token_dedupe(tmp_path):
    import queue
    store = fetchd.Store(str(tmp_path / "state.sqlite"))
    q = queue.Queue()
    a = fetchd.Candidate("shrine-bnb", "bsc", "0xabc", "0xABC", "S", metadata_ref=CID, event_key="tx1")
    b = fetchd.Candidate("bsc-flap", "bsc", "0xabc", "0xabc", "S", metadata_ref=CID, event_key="tx1:0x1")
    assert fetchd.emit_candidate(q, store, "shrine-bnb", a)
    assert not fetchd.emit_candidate(q, store, "bsc-flap", b)
    assert q.qsize() == 1 and q.get().seen_ms > 0
    counters = store.snapshot()["counters"]
    assert counters["token_first_shrine-bnb"] == 1 and counters["token_dup_bsc-flap"] == 1
    race = fetchd.source_race(counters)
    assert race["shrine-bnb"]["first"] == 1 and race["bsc-flap"]["dup"] == 1
    # 首个来源失败后，后到来源可以接手
    store.token_done(a, "meta:0xabc", "failed")
    c = fetchd.Candidate("bsc-flap", "bsc", "0xabc", "0xabc", "S", metadata_ref=CID, event_key="tx1:0x2")
    assert fetchd.emit_candidate(q, store, "bsc-flap", c)


def test_retry_delay_fast_then_slow():
    args = make_args("")
    assert [fetchd.retry_delay(args, n, True) for n in range(1, 6)] == [0.5, 1, 15, 30, None]
    assert [fetchd.retry_delay(args, n, False) for n in range(1, 4)] == [15, 30, None]


class FakeKubo:
    """假 kubo + 假上游 gateway：上游按 path 返回字节，kubo 记录 block/put 与 pin。"""

    def __init__(self, files, pin_ok=True):
        import threading
        from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
        self.files = files
        self.local = {}
        self.calls = []
        fake = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                return

            def reply(self, code, body=b"", ctype="application/octet-stream"):
                self.send_response(code)
                self.send_header("content-type", ctype)
                self.end_headers()
                self.wfile.write(body)

            def do_GET(self):
                path = self.path.split("?")[0]
                if path.startswith("/up/ipfs/"):
                    cid = path[len("/up/ipfs/"):]
                    if cid in fake.files:
                        return self.reply(200, fake.files[cid])
                    return self.reply(404)
                if path.startswith("/ipfs/") and path[6:] in fake.local:
                    return self.reply(200, fake.local[path[6:]])
                return self.reply(404)

            def do_POST(self):
                n = int(self.headers.get("content-length") or 0)
                body = self.rfile.read(n)
                fake.calls.append(self.path)
                if "block/stat" in self.path:
                    return self.reply(500)
                if "block/put" in self.path:
                    data = body.split(b"\r\n\r\n", 1)[1].rsplit(b"\r\n--", 1)[0]
                    cid = raw_cid(data)
                    fake.local[cid] = data
                    return self.reply(200, json.dumps({"Key": cid}).encode())
                if "pin/add" in self.path:
                    return self.reply(200, b"{}") if pin_ok else self.reply(500)
                return self.reply(404)

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.base = f"http://127.0.0.1:{self.server.server_port}"


def test_metadata_then_image_raw_import(tmp_path):
    fetchd.PINS.clear()
    img = b"\x89PNG\r\n\x1a\n" + b"i" * 200
    img_cid = raw_cid(img)
    meta = json.dumps({"name": "X", "image": "ipfs://" + img_cid}).encode()
    meta_cid = raw_cid(meta)
    fake = FakeKubo({meta_cid: meta, img_cid: img})
    try:
        store = fetchd.Store(str(tmp_path / "state.sqlite"))
        args = make_args(fake.base, [fake.base + "/up"])
        cand = fetchd.Candidate("test", "bsc", "0xabc", "0xabc", "X", metadata_ref=meta_cid, seen_ms=fetchd.now_ms())
        proc = fetchd.Processor(args, store)
        assert proc.process(cand)
        row = store.token_get("bsc", "0xabc")
        assert row["cid"] == img_cid and row["meta_cid"] == meta_cid
        assert row["meta_status"] == "ok" and row["ready_ms"] is not None
        assert proc.t["meta_via"] == "raw" and proc.t["image_via"] == "raw"
        assert set(fake.local) == {meta_cid, img_cid}
        assert store.snapshot()["counters"]["ipfs_import_raw"] == 2
    finally:
        fake.server.shutdown()


def test_tampered_bytes_not_imported(tmp_path):
    fetchd.PINS.clear()
    img = b"\x89PNG\r\n\x1a\n" + b"t" * 200
    img_cid = raw_cid(img)
    fake = FakeKubo({img_cid: img + b"tampered"}, pin_ok=False)
    try:
        store = fetchd.Store(str(tmp_path / "state.sqlite"))
        args = make_args(fake.base, [fake.base + "/up"])
        cand = fetchd.Candidate("test", "bsc", "0xabc", "0xabc", "X", image_ref=img_cid)
        proc = fetchd.Processor(args, store)
        assert not proc.process(cand)
        assert proc.t["retryable"] is True
        assert not fake.local
        assert store.token_get("bsc", "0xabc")["status"] == "failed"
    finally:
        fake.server.shutdown()
