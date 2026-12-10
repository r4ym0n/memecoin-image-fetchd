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
    from types import SimpleNamespace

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
        args = SimpleNamespace(ipfs_api=base, ipfs_gateway=base, race_timeout=2,
                               fetch_timeout=2, ipfs_fallback_gateways=[], pin_wait=2)
        cand = fetchd.Candidate("test", "solana", "mint", "mint", "SYM",
                                image_ref="ipfs://" + CID)
        fetchd.Processor(args, store).process(cand)
        row = store.token_get("solana", "mint")
        assert row["status"] == "ok"
        assert row["cid"] == CID
        assert pins
    finally:
        server.shutdown()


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
