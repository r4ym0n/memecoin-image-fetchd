#!/usr/bin/env python3
"""meme-image-fetchd：新币图片预热到本地 IPFS。

输入候选（同一 token 多路到达时按 token 去重，先到先处理）：
  - 发射台原生流：Shrine BNB launch WS（Flap）、PumpDev/PumpPortal WS（pump.fun）
  - 链上事件兜底：BSC Flap TokenCreated（WS 订阅或 HTTP 轮询）
  - 榜单兜底：Solana / Robinhood Chain Chord

IPFS 两跳：metadata CID → JSON.image → image CID。每一跳：
  1. 后台立即 pin/add（本地 bitswap 通道）；
  2. 并发向上游 gateway 取可校验的字节：raw CID 直接按 hash 校验后 block/put，
     dag-pb 取 CAR（逐块校验后 dag/import）或取原文件按 CID 参数重算 hash 后 add；
  3. 字节落进 kubo 后 pin 立即完成，不再等 bitswap。
普通 HTTPS 图片：下载校验后 ipfs add，生成我们自己的 CID。

输出：
  - 本地 IPFS repo（预热/缓存本体）
  - sqlite 状态库（去重与结果）
  - JSON health/metrics 端点
"""
import argparse
import base64
import hashlib
import ipaddress
import json
import logging
import os
import queue
import re
import socket
import sqlite3
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import deque
from dataclasses import dataclass, replace
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

log = logging.getLogger("fetchd")
UA = {"User-Agent": "meme-image-fetchd/0.1"}
MAX_IMAGE_BYTES = 5 * 1024 * 1024
CID_RE = re.compile(r"^(Qm[1-9A-HJ-NP-Za-km-z]{44}|baf[a-z2-7]{20,}|bafk[a-z2-7]{20,})")

BSC_RPC = "https://bsc-rpc.publicnode.com"
FLAP_PORTAL = "0xe2cE6ab80874Fa9Fa2aAE65D277Dd6B8e65C9De0"
FLAP_TOPIC0 = "0x504e7f360b2e5fe33cbaaae4c593bc55305328341bf79009e43e0e3b7f699603"
FLAP_GATEWAY = "https://flap.mypinata.cloud"
CHORD = "https://api.getchord.xyz"
SHRINE_BNB_WS = "wss://api.shrine.trade/bnb/api/launches/ws?protocols=FLAP"
DEFAULT_FALLBACK_GATEWAYS = "https://ipfs.filebase.io,https://gateway.pinata.cloud"
MAX_META_BYTES = 1024 * 1024
CAR_ACCEPT = {"Accept": "application/vnd.ipld.car"}
B58_ALPHABET = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
CODEC_RAW = 0x55
CODEC_DAG_PB = 0x70
MH_IDENTITY = 0x00
MH_SHA2_256 = 0x12


@dataclass(frozen=True)
class Candidate:
    source: str
    chain: str
    key: str
    token: str
    symbol: str
    image_ref: str = ""
    metadata_ref: str = ""
    upstream_gateway: str = ""
    event_ts: int = 0
    event_key: str = ""
    seen_ms: int = 0
    attempt: int = 0


@dataclass
class FetchResult:
    status: int
    body: bytes
    ms: int
    error: str = ""
    content_type: str = ""
    winner: str = ""
    via: str = ""


@dataclass
class Warm:
    """单个 CID 预热结果。fetch_ms：拿到可校验字节；pin_ms：随后 pin 完成。"""
    ok: bool
    via: str = ""
    winner: str = ""
    error: str = ""
    body: bytes = b""
    content_type: str = ""
    fetch_ms: int = 0
    pin_ms: int = 0
    total_ms: int = 0


def now_ms():
    return int(time.time() * 1000)


def split_ipfs_ref(ref):
    """拆出 (cid, path)。支持 ipfs://CID/path、gateway URL、裸 CID；非 IPFS 返回空。"""
    s = (ref or "").strip()
    if not s:
        return "", ""
    if s.startswith("ipfs://"):
        s = s[7:]
    elif "/ipfs/" in s:
        s = s.split("/ipfs/", 1)[1]
    elif s.startswith(("http://", "https://")):
        return "", ""
    head, sep, tail = s.partition("/")
    cid = head.split("?")[0].strip()
    if not CID_RE.match(cid):
        return "", ""
    path = ("/" + tail.split("?", 1)[0]) if sep else ""
    return cid, path


def cid_from_ref(ref):
    return split_ipfs_ref(ref)[0]


def describe_ref(ref):
    cid = cid_from_ref(ref)
    if cid:
        return "cid:" + cid[:12]
    try:
        host = urllib.parse.urlparse(ref).netloc
        if host:
            return "url:" + host
    except ValueError as e:
        log.debug("describe_ref failed error=%s", str(e)[:80])
    return "empty"


def looks_like_image(body, content_type=""):
    """低成本图片校验：magic bytes 或 image/* content-type。SVG 只允许在小尺寸内出现。"""
    if not body or len(body) > MAX_IMAGE_BYTES:
        return False
    ct = (content_type or "").split(";", 1)[0].strip().lower()
    if ct.startswith("image/"):
        return True
    if body.startswith((b"\xff\xd8\xff", b"\x89PNG\r\n\x1a\n", b"GIF87a", b"GIF89a")):
        return True
    if len(body) > 12 and body[4:12] in (b"ftypavif", b"ftypheic", b"ftypmif1"):
        return True
    if body.startswith(b"RIFF") and body[8:12] == b"WEBP":
        return True
    head = body[:256].lstrip().lower()
    return head.startswith(b"<svg") or head.startswith(b"<?xml") and b"<svg" in head[:200]


def public_url_error(url):
    """基础 SSRF 防护：拒绝私网/环回/链路本地地址。不能完全替代出口防火墙。"""
    try:
        parsed = urllib.parse.urlparse(url)
        if parsed.scheme not in ("http", "https") or not parsed.hostname:
            return "bad_url"
        if parsed.username or parsed.password:
            return "userinfo_url"
        host = parsed.hostname.strip("[]")
        try:
            ips = [ipaddress.ip_address(host)]
        except ValueError:
            try:
                infos = socket.getaddrinfo(host, parsed.port or (443 if parsed.scheme == "https" else 80),
                                           type=socket.SOCK_STREAM)
            except OSError:
                return "dns_error"
            ips = []
            for info in infos:
                try:
                    ip = ipaddress.ip_address(info[4][0])
                    if ip not in ips:
                        ips.append(ip)
                except ValueError:
                    pass
        if not ips:
            return "dns_error"
        for ip in ips:
            if (ip.is_private or ip.is_loopback or ip.is_link_local or ip.is_multicast
                    or ip.is_unspecified or ip.is_reserved):
                return "non_public_ip"
        return ""
    except Exception:  # noqa: BLE001
        return "bad_url"


class PublicRedirectHandler(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        err = public_url_error(newurl)
        if err:
            raise urllib.error.HTTPError(req.full_url, code, "redirect_" + err, headers, fp)
        return super().redirect_request(req, fp, code, msg, headers, newurl)


PUBLIC_REDIRECT_OPENER = urllib.request.build_opener(PublicRedirectHandler())


def http_get(url, timeout=20, max_bytes=MAX_IMAGE_BYTES, untrusted=False, headers=None):
    t0 = time.time()
    try:
        opener = urllib.request.urlopen
        if untrusted:
            err = public_url_error(url)
            if err:
                return FetchResult(0, b"", now_ms() - t0, err)
            opener = PUBLIC_REDIRECT_OPENER.open
        req = urllib.request.Request(url, headers={**UA, **(headers or {})})
        with opener(req, timeout=timeout) as r:
            body = r.read(max_bytes + 1)
            if len(body) > max_bytes:
                return FetchResult(r.status, b"", now_ms() - t0, "too_large",
                                   r.headers.get("content-type", ""))
            return FetchResult(r.status, body, now_ms() - t0, "",
                               r.headers.get("content-type", ""))
    except urllib.error.HTTPError as e:
        return FetchResult(e.code, b"", now_ms() - t0, "http_error")
    except Exception as e:  # noqa: BLE001 - 网络层错误类型很多，统一落到状态库
        return FetchResult(0, b"", now_ms() - t0, type(e).__name__ + ":" + str(e)[:80])


def race_get(candidates, timeout=25):
    """并发请求多个 URL，第一个 200 且非空 body 的胜出。"""
    t0 = time.time()
    lock = threading.Lock()
    done = []

    def run(name, url, untrusted=False):
        r = http_get(url, timeout=timeout, untrusted=untrusted)
        r.winner = name
        with lock:
            done.append(r)

    for item in candidates:
        name, url = item[:2]
        untrusted = item[2] if len(item) > 2 else False
        threading.Thread(target=run, args=(name, url, untrusted), daemon=True).start()
    while time.time() - t0 < timeout:
        with lock:
            snap = list(done)
        for r in snap:
            if r.status == 200 and r.body:
                return r
        if len(snap) >= len(candidates):
            break
        time.sleep(0.005)
    with lock:
        snap = list(done)
    if snap:
        return snap[0]
    return FetchResult(0, b"", now_ms() - t0, "race_timeout", winner="none")


def url_join(base, path):
    return base.rstrip("/") + path


def b58decode(s):
    n = 0
    for ch in s:
        n = n * 58 + B58_ALPHABET.index(ch)
    raw = n.to_bytes((n.bit_length() + 7) // 8, "big")
    return b"\x00" * (len(s) - len(s.lstrip("1"))) + raw


def read_varint(buf, i):
    n = shift = 0
    while True:
        if i >= len(buf):
            raise ValueError("varint_eof")
        b = buf[i]
        i += 1
        n |= (b & 0x7F) << shift
        if not b & 0x80:
            return n, i
        shift += 7
        if shift > 63:
            raise ValueError("varint_overflow")


def parse_cid_bytes(buf, i=0):
    """二进制 CID → ((codec, mh_code, digest), next_i)。CIDv0 视为 dag-pb + sha2-256。"""
    if buf[i:i + 2] == b"\x12\x20":
        if len(buf) < i + 34:
            raise ValueError("cid_eof")
        return (CODEC_DAG_PB, MH_SHA2_256, bytes(buf[i + 2:i + 34])), i + 34
    version, i = read_varint(buf, i)
    if version != 1:
        raise ValueError("cid_version")
    codec, i = read_varint(buf, i)
    code, i = read_varint(buf, i)
    size, i = read_varint(buf, i)
    digest = bytes(buf[i:i + size])
    if len(digest) != size:
        raise ValueError("cid_eof")
    return (codec, code, digest), i + size


def decode_cid(cid):
    """文本 CID（Qm… / base32 b…）→ (codec, mh_code, digest)；无法解析返回 None。"""
    try:
        if cid.startswith("Qm"):
            raw = b58decode(cid)
            return parse_cid_bytes(raw)[0] if len(raw) == 34 else None
        if cid.startswith("b"):
            body = cid[1:].upper()
            raw = base64.b32decode(body + "=" * (-len(body) % 8))
            parsed, end = parse_cid_bytes(raw)
            return parsed if end == len(raw) else None
    except ValueError:
        return None
    return None


def same_cid(a, b):
    da = decode_cid(a)
    return da is not None and da == decode_cid(b)


def verify_block(parsed, data):
    if not parsed:
        return False
    _codec, code, digest = parsed
    if code == MH_SHA2_256:
        return hashlib.sha256(data).digest() == digest
    if code == MH_IDENTITY:
        return data == digest
    return False


def car_blocks(body):
    """CARv1 → [((codec, mh_code, digest), data)]。header 只跳过，root 由调用方按目标 CID 校验。"""
    hlen, i = read_varint(body, 0)
    i += hlen
    if hlen <= 0 or i > len(body):
        raise ValueError("car_header")
    out = []
    while i < len(body):
        n, i = read_varint(body, i)
        end = i + n
        if n <= 0 or end > len(body):
            raise ValueError("car_section")
        parsed, j = parse_cid_bytes(body, i)
        if j > end:
            raise ValueError("car_section")
        out.append((parsed, bytes(body[j:end])))
        i = end
    return out


def verify_car(body, want):
    """逐块校验 hash，且必须包含目标 CID 的块。返回空字符串表示通过。"""
    try:
        blocks = car_blocks(body)
    except ValueError as e:
        return "car_" + str(e)
    for parsed, data in blocks:
        if not verify_block(parsed, data):
            return "car_bad_block"
    if not any(parsed == want for parsed, _ in blocks):
        return "car_missing_root"
    return ""


def race_verified(candidates, timeout=25, pin=None):
    """并发请求 (name, url, headers, max_bytes, check)。check(result) 在请求线程里校验并写入 kubo，
    返回导入方式（raw/car/readd）即胜出；第一个胜出者返回后其余线程不再导入。
    pin=(thread, box) 时 pin 通道也参赛：bitswap 先拉完就直接返回 via=bitswap。"""
    t0 = time.time()
    box = pin[1] if pin else {}
    if not candidates and not pin:
        return FetchResult(0, b"", 0, "no_trustless_source", winner="none")
    lock = threading.Lock()
    won = threading.Event()
    done = []

    def run(name, url, headers, max_bytes, check):
        r = http_get(url, timeout=timeout, max_bytes=max_bytes, headers=headers)
        r.winner = name
        if r.status == 200 and r.body and not won.is_set():
            try:
                r.via = check(r) or ""
                if not r.via:
                    r.error = r.error or "verify_failed"
            except Exception as e:  # noqa: BLE001
                r.error = "verify:" + str(e)[:80]
        with lock:
            done.append(r)
        if r.via:
            won.set()

    for item in candidates:
        threading.Thread(target=run, args=item, daemon=True).start()
    while time.time() - t0 < timeout:
        with lock:
            snap = list(done)
        for r in snap:
            if r.via:
                return r
        if box.get("ok"):
            won.set()
            return FetchResult(200, b"", now_ms() - t0, winner="pin", via="bitswap")
        if len(snap) >= len(candidates):
            break
        won.wait(0.01)
    with lock:
        snap = list(done)
    for r in snap:
        if r.via:
            return r
    summary = ",".join(f"{r.winner}:{r.status or r.error[:24]}" for r in snap) or "race_timeout"
    statuses = [r.status for r in snap if r.status]
    return FetchResult(max(statuses) if statuses else 0, b"", now_ms() - t0, summary[:160], winner="none")


def ipfs_api(api_base, path, data=None, headers=None, timeout=30):
    url = api_base.rstrip("/") + "/api/v0/" + path
    req = urllib.request.Request(url, data=data, headers=headers or {}, method="POST")
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.read()


def multipart_file(body, filename="file"):
    boundary = "----meme-image-fetchd-" + hashlib.sha256(body).hexdigest()[:16]
    head = (
        "--" + boundary + "\r\n"
        'Content-Disposition: form-data; name="file"; filename="' + filename + '"\r\n'
        "Content-Type: application/octet-stream\r\n\r\n"
    ).encode()
    tail = ("\r\n--" + boundary + "--\r\n").encode()
    return head + body + tail, {"Content-Type": "multipart/form-data; boundary=" + boundary}


def ipfs_add(api_base, body, filename="image", pin=True, only_hash=False, cid_version=None, raw_leaves=None):
    params = {"pin": str(pin).lower(), "quieter": "true"}
    if only_hash:
        params["only-hash"] = "true"
    if cid_version is not None:
        params["cid-version"] = str(cid_version)
    if raw_leaves is not None:
        params["raw-leaves"] = str(raw_leaves).lower()
    data, headers = multipart_file(body, filename)
    raw = ipfs_api(api_base, "add?" + urllib.parse.urlencode(params), data=data, headers=headers, timeout=60)
    last = raw.decode("utf-8", "replace").strip().splitlines()[-1]
    return json.loads(last)["Hash"]


def ipfs_block_put(api_base, body, codec="raw"):
    data, headers = multipart_file(body, "block")
    raw = ipfs_api(api_base, "block/put?" + urllib.parse.urlencode({"cid-codec": codec, "mhtype": "sha2-256"}),
                   data=data, headers=headers, timeout=30)
    return json.loads(raw.decode("utf-8", "replace"))["Key"]


def ipfs_dag_import(api_base, car):
    data, headers = multipart_file(car, "import.car")
    ipfs_api(api_base, "dag/import?pin-roots=false&silent=true", data=data, headers=headers, timeout=60)


def ipfs_pin(api_base, cid):
    ipfs_api(api_base, "pin/add?" + urllib.parse.urlencode({"arg": cid}), data=b"", timeout=60)


def ipfs_block_size(api_base, cid):
    try:
        raw = ipfs_api(api_base, "block/stat?" + urllib.parse.urlencode({"arg": cid, "offline": "true"}),
                       data=b"", timeout=5)
        return json.loads(raw.decode("utf-8", "replace")).get("Size")
    except Exception:  # noqa: BLE001
        return None


def ipfs_present(api_base, cid):
    return ipfs_block_size(api_base, cid) is not None


PIN_LOCK = threading.Lock()
PINS = {}


def start_pin(api_base, cid):
    """后台 pin/add；同一 CID 在途或已成功时复用，重试不会重复发起。返回 (thread, box)。"""
    with PIN_LOCK:
        cur = PINS.get(cid)
        if cur and (cur[0].is_alive() or cur[1].get("ok")):
            return cur
        box = {"t0": time.time()}

        def run():
            try:
                ipfs_pin(api_base, cid)
                box["ok"] = True
            except Exception as e:  # noqa: BLE001
                box["ok"] = False
                box["error"] = str(e)[:120]
            box["t1"] = time.time()

        t = threading.Thread(target=run, daemon=True, name="pin-" + cid[:12])
        PINS[cid] = (t, box)
        if len(PINS) > 5000:
            cutoff = time.time() - 600
            for k in [k for k, (th, b) in PINS.items() if not th.is_alive() and b.get("t1", 0) < cutoff]:
                PINS.pop(k, None)
    t.start()
    return t, box


class Latency:
    """内存滚动窗口分位数，给 /health 用；进程重启即清空。"""

    def __init__(self, size=2000):
        self.size = size
        self.lock = threading.Lock()
        self.data = {}

    def add(self, key, value):
        if value is None or value < 0:
            return
        with self.lock:
            self.data.setdefault(key, deque(maxlen=self.size)).append(int(value))

    def summary(self):
        with self.lock:
            snap = {k: sorted(v) for k, v in self.data.items()}
        out = {}
        for k, v in sorted(snap.items()):
            if v:
                out[k] = {"n": len(v), "p50": v[len(v) // 2], "p90": v[min(len(v) - 1, int(len(v) * 0.9))],
                          "p99": v[min(len(v) - 1, int(len(v) * 0.99))]}
        return out


LATENCY = Latency()


def wait_ipfs(api_base, timeout=90):
    deadline = time.time() + timeout
    waiting = False
    while True:
        try:
            ipfs_api(api_base, "id", data=b"", timeout=5)
            if waiting:
                log.info("ipfs api ready")
            return
        except Exception as e:
            if not waiting:
                log.info("waiting for ipfs api: %s", str(e)[:120])
                waiting = True
            if time.time() >= deadline:
                raise RuntimeError(f"ipfs api not ready after {timeout}s: {e}") from e
            time.sleep(1)


def bsc_rpc(rpc_url, method, params, timeout=15):
    payload = json.dumps({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}).encode()
    req = urllib.request.Request(rpc_url, data=payload, headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        out = json.loads(r.read())
    if "error" in out:
        raise RuntimeError(str(out["error"])[:160])
    return out["result"]


def word(data, i):
    d = data.removeprefix("0x")
    return d[i * 64:(i + 1) * 64]


def abi_str(data, i):
    off = int(word(data, i) or "0", 16)
    if not off:
        return ""
    d = data.removeprefix("0x")
    n = int(d[off * 2:off * 2 + 64] or "0", 16)
    return bytes.fromhex(d[off * 2 + 64:off * 2 + 64 + n * 2]).decode("utf-8", "replace")


def json_get(url, timeout=20):
    r = http_get(url, timeout=timeout, max_bytes=4 * 1024 * 1024)
    if r.status != 200:
        raise RuntimeError(f"GET {url} -> {r.status} {r.error}")
    return json.loads(r.body.decode("utf-8", "replace"))


def post_json(url, payload, timeout=20, headers=None):
    data = json.dumps(payload).encode()
    h = {"Accept": "application/json", "Content-Type": "application/json", **UA}
    if headers:
        h.update(headers)
    req = urllib.request.Request(url, data=data, headers=h, method="POST")
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read().decode("utf-8", "replace"))


class Store:
    def __init__(self, path):
        parent = os.path.dirname(path)
        if parent:
            os.makedirs(parent, exist_ok=True)
        self.db = sqlite3.connect(path, check_same_thread=False)
        self.lock = threading.Lock()
        with self.lock:
            self.db.executescript("""
            create table if not exists candidates(
              source_key text primary key,
              first_seen integer not null
            );
            create table if not exists images(
              image_key text primary key,
              status text not null,
              cid text,
              bytes integer,
              error text,
              source_url text,
              updated_at integer not null
            );
            create table if not exists tokens(
              token_key text primary key,
              chain text not null,
              token text not null,
              symbol text,
              image_key text,
              cid text,
              status text,
              source_url text,
              updated_at integer not null
            );
            create table if not exists counters(
              key text primary key,
              value integer not null
            );
            create table if not exists token_sources(
              token_key text primary key,
              first_source text not null,
              first_ms integer not null
            );
            """)
            cols = {r[1] for r in self.db.execute("pragma table_info(tokens)")}
            for col, typ in (("meta_cid", "text"), ("meta_status", "text"), ("ready_ms", "integer")):
                if col not in cols:
                    self.db.execute(f"alter table tokens add column {col} {typ}")
            self.db.commit()

    def token_first_seen(self, chain, token, source, seen_ms):
        """跨来源按 token 去重。返回 (是否首见, 首个来源, 首见毫秒)。"""
        token_key = chain + ":" + token.lower()
        with self.lock:
            row = self.db.execute("select first_source,first_ms from token_sources where token_key=?",
                                  (token_key,)).fetchone()
            if row:
                return False, row[0], row[1]
            self.db.execute("insert into token_sources(token_key,first_source,first_ms) values(?,?,?)",
                            (token_key, source, seen_ms))
            self.db.commit()
            return True, source, seen_ms

    def candidate_seen(self, key):
        with self.lock:
            row = self.db.execute("select 1 from candidates where source_key=?", (key,)).fetchone()
            if row:
                return True
            self.db.execute("insert into candidates(source_key, first_seen) values(?,?)",
                            (key, int(time.time())))
            self.db.commit()
            return False

    def image_row(self, key):
        with self.lock:
            return self.db.execute(
                "select status,cid,bytes,error from images where image_key=?", (key,)).fetchone()

    def image_done(self, key, status, cid="", nbytes=0, error="", source_url=""):
        with self.lock:
            self.db.execute(
                "insert into images(image_key,status,cid,bytes,error,source_url,updated_at)"
                " values(?,?,?,?,?,?,?)"
                " on conflict(image_key) do update set status=excluded.status,cid=excluded.cid,"
                " bytes=excluded.bytes,error=excluded.error,source_url=excluded.source_url,"
                " updated_at=excluded.updated_at",
                (key, status, cid, nbytes, error, source_url, int(time.time())))
            self.db.execute(
                "insert into counters(key,value) values(?,1)"
                " on conflict(key) do update set value=value+1", ("image_" + status,))
            self.db.commit()

    def token_done(self, cand, image_key, status, cid="", source_url="", meta_cid="", meta_status="",
                   ready_ms=None):
        token_key = cand.chain + ":" + (cand.token or cand.key).lower()
        with self.lock:
            self.db.execute(
                "insert into tokens(token_key,chain,token,symbol,image_key,cid,status,source_url,updated_at,"
                "meta_cid,meta_status,ready_ms)"
                " values(?,?,?,?,?,?,?,?,?,?,?,?)"
                " on conflict(token_key) do update set symbol=excluded.symbol,"
                " image_key=excluded.image_key,cid=excluded.cid,status=excluded.status,"
                " source_url=excluded.source_url,updated_at=excluded.updated_at,"
                " meta_cid=coalesce(excluded.meta_cid,tokens.meta_cid),"
                " meta_status=coalesce(excluded.meta_status,tokens.meta_status),"
                " ready_ms=excluded.ready_ms",
                (token_key, cand.chain, cand.token or cand.key, cand.symbol, image_key, cid,
                 status, source_url, int(time.time()), meta_cid or None, meta_status or None, ready_ms))
            self.db.commit()

    def token_get(self, chain, token):
        token_key = chain + ":" + token.lower()
        with self.lock:
            row = self.db.execute(
                "select t.chain,t.token,t.symbol,t.image_key,t.cid,t.status,t.source_url,t.updated_at,"
                "t.meta_cid,t.meta_status,t.ready_ms,s.first_source"
                " from tokens t left join token_sources s on s.token_key=t.token_key"
                " where t.token_key=?", (token_key,)).fetchone()
        if not row:
            return None
        keys = ("chain", "token", "symbol", "image_key", "cid", "status", "source_url", "updated_at",
                "meta_cid", "meta_status", "ready_ms", "first_source")
        return dict(zip(keys, row))

    def recent_images(self, limit=50):
        with self.lock:
            rows = self.db.execute(
                "select image_key,status,cid,bytes,error,source_url,updated_at"
                " from images order by updated_at desc limit ?", (limit,)).fetchall()
        keys = ("image_key", "status", "cid", "bytes", "error", "source_url", "updated_at")
        return [dict(zip(keys, r)) for r in rows]

    def incr(self, key, n=1):
        with self.lock:
            self.db.execute(
                "insert into counters(key,value) values(?,?) on conflict(key) do update set value=value+?",
                (key, n, n))
            self.db.commit()

    def snapshot(self):
        with self.lock:
            counters = dict(self.db.execute("select key,value from counters"))
            imgs = dict(self.db.execute("select status,count(*) from images group by status"))
            return {"counters": counters, "images": imgs,
                    "candidates": self.db.execute("select count(*) from candidates").fetchone()[0]}


def image_key(ref):
    cid = cid_from_ref(ref)
    if cid:
        return "cid:" + cid
    return "url:" + hashlib.sha256((ref or "").encode()).hexdigest()


class Processor:
    def __init__(self, args, store):
        self.args = args
        self.store = store
        self.t = {}

    def start_pin(self, cid):
        """后台立即触发 kubo pin/add：本地节点马上开始 bitswap 拉取（缓存抢先），
        与 HTTP race 并行。同一 CID 的在途 pin 跨 worker、跨重试复用。"""
        if not self.args.ipfs_api or not cid:
            return None
        return start_pin(self.args.ipfs_api, cid)

    def wait_pin(self, pin, cid, timeout):
        """等 pin 通道完成。返回 (ok, error)。
        超时但 blocks 已在本地时补一次短 pin：pin/add 对已本地化内容会立即完成。"""
        if pin is None:
            return False, "pin_disabled"
        t, box = pin
        t.join(timeout)
        if box.get("ok"):
            return True, ""
        if t.is_alive() and ipfs_present(self.args.ipfs_api, cid):
            try:
                ipfs_pin(self.args.ipfs_api, cid)
                return True, ""
            except Exception as e:  # noqa: BLE001
                return False, "pin:" + str(e)[:100]
        if t.is_alive():
            return False, "pin_timeout"
        return False, "pin:" + str(box.get("error", "unknown"))[:100]

    def local_image(self, cid, ref=""):
        """从本地 gateway 读回已 pin 内容做图片校验。"""
        _, path = split_ipfs_ref(ref)
        url = self.args.ipfs_gateway.rstrip("/") + "/ipfs/" + cid + path
        return http_get(url, timeout=15)

    def fetch_ipfs(self, cid, original_ref="", upstream_gateway=""):
        """带 path 的 IPFS 引用走这里：字节无法按根 CID 校验，只用于快速取到内容。"""
        _, path = split_ipfs_ref(original_ref)
        ipfs_path = "/ipfs/" + cid + path
        urls = [("node", self.args.ipfs_gateway.rstrip("/") + ipfs_path)]
        if original_ref.startswith(("http://", "https://")):
            urls.append(("origin", original_ref, True))
        if upstream_gateway:
            urls.append(("upstream", upstream_gateway.rstrip("/") + ipfs_path))
        for i, gateway in enumerate(self.args.ipfs_fallback_gateways):
            urls.append((f"fallback-{i}", gateway.rstrip("/") + ipfs_path))
        uniq = []
        seen = set()
        for item in urls:
            _name, url = item[:2]
            if url not in seen:
                seen.add(url)
                uniq.append(item)
        return race_get(uniq, timeout=self.args.race_timeout)

    def trustless_candidates(self, cid, parsed, upstream_gateway, max_bytes):
        """按 CID 类型生成可校验的上游请求：
        raw → 任意 gateway 原文件按 hash 校验后 block/put；
        dag-pb → 上游专用 gateway 取原文件按 CID 参数重算后 add；fallback gateway 取 CAR 逐块校验后 dag/import。"""
        api = self.args.ipfs_api
        gateways = []
        if upstream_gateway:
            gateways.append(("upstream", upstream_gateway))
        for i, g in enumerate(self.args.ipfs_fallback_gateways):
            gateways.append((f"fallback-{i}", g))
        seen = set()
        gateways = [(n, g.rstrip("/")) for n, g in gateways
                    if g.rstrip("/") not in seen and not seen.add(g.rstrip("/"))]
        path = "/ipfs/" + cid
        codec = parsed[0] if parsed else None
        out = []

        def check_raw(r):
            if not verify_block(parsed, r.body):
                return ""
            ipfs_block_put(api, r.body, "raw")
            return "raw"

        def check_car(r):
            err = verify_car(r.body, parsed)
            if err:
                r.error = err
                return ""
            ipfs_dag_import(api, r.body)
            return "car"

        def check_readd(r):
            combos = [(0, False)] if cid.startswith("Qm") else [(1, True), (1, False)]
            for version, raw_leaves in combos:
                h = ipfs_add(api, r.body, pin=False, only_hash=True, cid_version=version, raw_leaves=raw_leaves)
                if same_cid(h, cid):
                    ipfs_add(api, r.body, pin=False, cid_version=version, raw_leaves=raw_leaves)
                    return "readd"
            r.error = "readd_mismatch"
            return ""

        car_max = max_bytes + 256 * 1024
        for name, g in gateways:
            if codec == CODEC_RAW:
                out.append((name, g + path, None, max_bytes, check_raw))
            elif codec == CODEC_DAG_PB and name == "upstream":
                out.append((name, g + path, None, max_bytes, check_readd))
            else:
                out.append((name + "-car", g + path + "?format=car&dag-scope=all", CAR_ACCEPT, car_max, check_car))
        return out

    def warm_cid(self, cid, upstream_gateway="", timeout=25, max_bytes=MAX_IMAGE_BYTES):
        """把一个无 path 的 CID 预热进本地 kubo 并 pin。
        pin 通道（bitswap）与可校验 HTTP race 同时开始；race 胜出后字节已写入 kubo，pin 随即完成。"""
        t0 = time.time()
        if ipfs_present(self.args.ipfs_api, cid):
            ok, err = self.wait_pin(self.start_pin(cid), cid, self.args.pin_wait)
            ms = int((time.time() - t0) * 1000)
            return Warm(ok, via="local", error=err, pin_ms=ms, total_ms=ms)
        pin = self.start_pin(cid)
        parsed = decode_cid(cid)
        r = race_verified(self.trustless_candidates(cid, parsed, upstream_gateway, max_bytes),
                          timeout=timeout, pin=pin)
        fetch_ms = int((time.time() - t0) * 1000)
        if r.via:
            self.store.incr("ipfs_import_" + r.via)
            ok, err = self.wait_pin(pin, cid, min(2.0, self.args.pin_wait))
            total = int((time.time() - t0) * 1000)
            body = r.body if r.via in ("raw", "readd") else b""
            return Warm(ok, via=r.via, winner=r.winner, error=err, body=body, content_type=r.content_type,
                        fetch_ms=fetch_ms, pin_ms=total - fetch_ms, total_ms=total)
        # 上游没有可校验字节（常见：刚发射，内容还没传播）：只给 bitswap 通道一个短窗口，
        # pin 在后台继续跑，worker 的短重试会复用它。
        ok, err = self.wait_pin(pin, cid, self.args.pin_rescue_wait)
        total = int((time.time() - t0) * 1000)
        if ok:
            self.store.incr("ipfs_import_bitswap")
            return Warm(True, via="bitswap", fetch_ms=total, total_ms=total)
        return Warm(False, error=(r.error or err)[:180], fetch_ms=fetch_ms, total_ms=total)

    def fetch_metadata(self, cand):
        ref = cand.metadata_ref
        cid, path = split_ipfs_ref(ref)
        t0 = time.time()
        if cid and not path:
            self.t["meta_cid"] = cid
            w = self.warm_cid(cid, cand.upstream_gateway, timeout=self.args.meta_timeout, max_bytes=MAX_META_BYTES)
            self.t.update(meta_ms=w.total_ms, meta_via=w.via, meta_winner=w.winner)
            self.t["meta_status"] = "ok" if w.ok else "failed"
            self.store.incr("meta_pin_ok" if w.ok else "meta_pin_failed")
            if not w.ok:
                self.t["retryable"] = True
                raise RuntimeError("metadata " + w.error)
            body = w.body
            if not body:
                lr = http_get(self.args.ipfs_gateway.rstrip("/") + "/ipfs/" + cid, timeout=10,
                              max_bytes=MAX_META_BYTES)
                if lr.status != 200 or not lr.body:
                    raise RuntimeError(f"metadata local_read {lr.status} {lr.error}")
                body = lr.body
        else:
            if cid:
                self.t["meta_cid"] = cid
                self.start_pin(cid)
                r = self.fetch_ipfs(cid, ref, cand.upstream_gateway)
            else:
                r = http_get(ref, timeout=self.args.fetch_timeout, max_bytes=MAX_META_BYTES, untrusted=True)
            self.t.update(meta_ms=int((time.time() - t0) * 1000), meta_via="http", meta_winner=r.winner)
            if r.status != 200 or not r.body:
                self.t["retryable"] = bool(cid)
                raise RuntimeError(f"metadata {r.status} {r.error}")
            body = r.body
        meta = json.loads(body.decode("utf-8", "replace"))
        image = (meta.get("image") or "").strip() if isinstance(meta, dict) else ""
        if not image:
            raise RuntimeError("metadata has no image")
        return image

    def finish(self, cand, key, status, cid="", nbytes=0, error="", source_url=""):
        ready = now_ms() - cand.seen_ms if cand.seen_ms and status == "ok" else None
        self.t["ready_ms"] = ready
        self.store.image_done(key, status, cid=cid, nbytes=nbytes, error=error, source_url=source_url)
        self.store.token_done(cand, key, status, cid=cid, source_url=source_url,
                              meta_cid=self.t.get("meta_cid", ""), meta_status=self.t.get("meta_status", ""),
                              ready_ms=ready)

    def process(self, cand):
        self.t = {}
        self.store.incr("candidates_seen")
        ref = cand.image_ref
        if cand.metadata_ref:
            try:
                ref = self.fetch_metadata(cand)
            except Exception as e:  # noqa: BLE001
                self.store.incr("metadata_failed")
                self.finish(cand, "meta:" + cand.key, "failed", error=str(e)[:180],
                            source_url=cand.metadata_ref)
                return False
        if not ref:
            self.finish(cand, "img:" + cand.key, "failed", error="empty_image_ref")
            return False

        key = image_key(ref)
        prior = self.store.image_row(key)
        cid, path = split_ipfs_ref(ref)
        self.t["image_cid"] = cid
        if prior and prior[0] == "ok":
            existing_cid = cid or prior[1]
            if existing_cid and ipfs_present(self.args.ipfs_api, existing_cid):
                self.store.incr("images_dedup_hit")
                self.t["image_via"] = "dedup"
                self.finish(cand, key, "ok", cid=existing_cid, nbytes=prior[2] or 0, source_url=ref)
                return True

        if cid and not path:
            return self.process_cid_image(cand, key, cid, ref)
        if cid:
            return self.process_cid_path_image(cand, key, cid, ref, prior)

        r = http_get(ref, timeout=self.args.fetch_timeout, untrusted=True)
        self.t["image_via"] = "https"
        if r.status != 200:
            self.finish(cand, key, "failed", error=f"origin_http_{r.status}", source_url=ref)
            return False
        if not looks_like_image(r.body, r.content_type):
            self.finish(cand, key, "failed", nbytes=len(r.body), error="not_image", source_url=ref)
            return False
        try:
            new_cid = ipfs_add(self.args.ipfs_api, r.body,
                               filename=(cand.symbol or "image").replace("/", "_")[:40])
        except Exception as e:  # noqa: BLE001
            self.finish(cand, key, "failed", nbytes=len(r.body), error="ipfs_add:" + str(e)[:120],
                        source_url=ref)
            return False
        self.finish(cand, key, "ok", cid=new_cid, nbytes=len(r.body), source_url=ref)
        return True

    def process_cid_image(self, cand, key, cid, ref):
        w = self.warm_cid(cid, cand.upstream_gateway, timeout=self.args.race_timeout)
        self.t.update(image_ms=w.fetch_ms, pin_ms=w.pin_ms, image_via=w.via, image_winner=w.winner)
        if not w.ok:
            self.t["retryable"] = True
            self.finish(cand, key, "failed", cid=cid, error=w.error[:180], source_url=ref)
            return False
        body, ctype = w.body, w.content_type
        if not body:
            lr = self.local_image(cid)
            body, ctype = lr.body, lr.content_type
        if not looks_like_image(body, ctype):
            self.finish(cand, key, "failed", cid=cid, nbytes=len(body), error="not_image", source_url=ref)
            return False
        if w.via == "local":
            self.store.incr("images_local_hit")
        self.finish(cand, key, "ok", cid=cid, nbytes=len(body), source_url=ref)
        return True

    def process_cid_path_image(self, cand, key, cid, ref, prior):
        t0 = time.time()
        if ipfs_present(self.args.ipfs_api, cid):
            try:
                ipfs_pin(self.args.ipfs_api, cid)
            except Exception as e:  # noqa: BLE001
                self.store.incr("repin_errors")
                log.warning("repin failed cid=%s error=%s", cid, str(e)[:120])
            nbytes = prior[2] if prior else (ipfs_block_size(self.args.ipfs_api, cid) or 0)
            self.t["image_via"] = "local"
            self.finish(cand, key, "ok", cid=cid, nbytes=nbytes, source_url=ref)
            self.store.incr("images_local_hit")
            return True
        pin = self.start_pin(cid)
        r = self.fetch_ipfs(cid, ref, cand.upstream_gateway)
        self.t.update(image_ms=int((time.time() - t0) * 1000), image_via="http-path", image_winner=r.winner)
        ok, perr = self.wait_pin(pin, cid, self.args.pin_wait)
        self.t["pin_ms"] = int((time.time() - t0) * 1000) - self.t["image_ms"]
        if ok:
            lr = r if r.status == 200 and looks_like_image(r.body, r.content_type) else self.local_image(cid, ref)
            if lr.status == 200 and looks_like_image(lr.body, lr.content_type):
                self.finish(cand, key, "ok", cid=cid, nbytes=len(lr.body), source_url=ref)
                return True
        self.t["retryable"] = True
        err = perr if not ok else (r.error or "bad_image")
        self.finish(cand, key, "failed", cid=cid, nbytes=len(r.body), error=err[:180], source_url=ref)
        return False


def retry_delay(args, attempt, retryable):
    """第 attempt 次失败后的等待秒数；None 表示放弃。
    IPFS 内容刚发射时常 404：先按 RETRY_FAST 短间隔重试，再回到 RETRY_DELAY 线性退避。"""
    fast = args.retry_fast if retryable else []
    if attempt <= len(fast):
        return fast[attempt - 1]
    slow = attempt - len(fast)
    if slow <= args.retry_max:
        return args.retry_delay * slow
    return None


def record_latency(cand, t):
    for metric in ("meta_ms", "image_ms", "pin_ms", "ready_ms"):
        if t.get(metric) is not None:
            LATENCY.add(metric + "." + cand.chain, t[metric])
    if t.get("ready_ms") is not None:
        LATENCY.add("ready_ms.source." + cand.source, t["ready_ms"])
    if cand.event_ts and cand.seen_ms:
        LATENCY.add("event_lag_ms.source." + cand.source, cand.seen_ms - cand.event_ts * 1000)


def worker(q, args, store):
    proc = Processor(args, store)

    def retry_later(cand):
        try:
            q.put_nowait(cand)
            store.incr("retries_scheduled")
        except queue.Full:
            store.incr("retry_dropped")

    while True:
        cand = q.get()
        t0 = time.time()
        try:
            ok = proc.process(cand)
            t = proc.t
            row = store.token_get(cand.chain, cand.token or cand.key) or {}
            image_row = store.image_row(row.get("image_key") or "") if row else None
            nbytes = image_row[2] if image_row else ""
            image_error = image_row[3] if image_row else ""
            elapsed_ms = int((time.time() - t0) * 1000)
            timing = ("source={} meta_cid={} meta={}/{}/{}ms image={}/{}/{}ms pin_ms={} ready_ms={} "
                      "attempt={}").format(
                cand.source, (t.get("meta_cid") or "-")[:16], t.get("meta_via") or "-",
                t.get("meta_winner") or "-", t.get("meta_ms", "-"), t.get("image_via") or "-",
                t.get("image_winner") or "-", t.get("image_ms", "-"), t.get("pin_ms", "-"),
                t.get("ready_ms", "-"), cand.attempt)
            if ok:
                record_latency(cand, t)
                log.info("image ok chain=%s token=%s symbol=%s cid=%s bytes=%s ms=%d %s",
                         cand.chain, (cand.token or cand.key)[:80], cand.symbol[:40],
                         (row.get("cid") or "")[:16], nbytes, elapsed_ms, timing)
            else:
                n = cand.attempt + 1
                delay = retry_delay(args, n, t.get("retryable", False))
                level = logging.INFO if delay is not None and delay < args.retry_delay else logging.WARNING
                log.log(level, "image failed chain=%s token=%s symbol=%s error=%s ms=%d %s next_retry=%s",
                        cand.chain, (cand.token or cand.key)[:80], cand.symbol[:40],
                        (image_error or row.get("error") or "")[:120], elapsed_ms, timing,
                        "-" if delay is None else f"{delay}s")
                if delay is not None:
                    threading.Timer(delay, retry_later, args=(replace(cand, attempt=n),)).start()
                else:
                    store.incr("gave_up")
        except Exception as e:
            store.incr("worker_errors")
            log.exception("worker error chain=%s token=%s",
                          cand.chain, (cand.token or cand.key)[:80])
            store.image_done("err:" + cand.key, "failed", error=type(e).__name__ + ":" + str(e)[:120])
            store.token_done(cand, "err:" + cand.key, "failed")
        finally:
            q.task_done()


def emit_candidate(q, store, source_name, cand):
    """先按来源事件去重，再按 token 跨来源去重：发射台 WS 与链上事件谁先到用谁，后到的只记领先量。"""
    source_key = cand.source + ":" + (cand.event_key or cand.key)
    if store.candidate_seen(source_key):
        return False
    cand = replace(cand, seen_ms=cand.seen_ms or now_ms())
    token = cand.token or cand.key
    first, first_source, first_ms = store.token_first_seen(cand.chain, token, cand.source, cand.seen_ms)
    if not first:
        lag = cand.seen_ms - first_ms
        store.incr("token_dup_" + cand.source)
        store.incr("token_dup_lag_ms_" + cand.source, max(0, lag))
        prior = store.token_get(cand.chain, token) or {}
        if prior.get("status") != "failed" or first_source == cand.source:
            log.info("candidate dup source=%s chain=%s token=%s first=%s lag_ms=%d",
                     cand.source, cand.chain, token[:80], first_source, lag)
            return False
        log.info("candidate takeover source=%s chain=%s token=%s first=%s failed",
                 cand.source, cand.chain, token[:80], first_source)
    else:
        store.incr("token_first_" + cand.source)
    try:
        q.put_nowait(cand)
        store.incr(source_name + "_emitted")
        log.info("candidate source=%s chain=%s token=%s symbol=%s image=%s metadata=%s",
                 cand.source, cand.chain, token[:80], cand.symbol[:40],
                 describe_ref(cand.image_ref), describe_ref(cand.metadata_ref))
        return True
    except queue.Full:
        store.incr("queue_dropped")
        log.warning("queue full; dropped candidate source=%s chain=%s token=%s",
                    cand.source, cand.chain, token[:80])
        return False


class PollingSource(threading.Thread):
    def __init__(self, name, interval, q, store):
        super().__init__(daemon=True, name=name)
        self.interval = interval
        self.q = q
        self.store = store
        self.last_error = ""

    def emit(self, cand):
        return emit_candidate(self.q, self.store, self.name, cand)

    def run(self):
        log.info("source started name=%s interval=%ss", self.name, self.interval)
        last_error_log = 0.0
        while True:
            try:
                self.tick()
                self.last_error = ""
            except Exception as e:  # noqa: BLE001
                self.last_error = type(e).__name__ + ":" + str(e)[:160]
                self.store.incr(self.name + "_errors")
                if time.time() - last_error_log > 30:
                    log.warning("source error name=%s error=%s", self.name, self.last_error)
                    last_error_log = time.time()
            time.sleep(self.interval)

    def tick(self):
        raise NotImplementedError


class SolanaChordSource(PollingSource):
    def tick(self):
        url = self.base_url + "/v1/chains/solana/tokens?" + urllib.parse.urlencode(
            {"sort": "new", "limit": self.limit})
        data = json_get(url)
        for t in data.get("tokens", []):
            image = (t.get("image") or "").strip()
            mint = t.get("token") or ""
            if not image or not mint:
                continue
            self.emit(Candidate("chord-new", "solana", mint, mint,
                                t.get("symbol") or "", image_ref=image,
                                event_ts=int(data.get("updatedAt") or time.time())))

    def __init__(self, q, store, interval=10, limit=100, base_url=CHORD):
        self.limit = limit
        self.base_url = base_url.rstrip("/")
        super().__init__("solana", interval, q, store)


class RobinhoodChordSource(PollingSource):
    def tick(self):
        url = self.base_url + "/v1/rh/tokens?" + urllib.parse.urlencode({"limit": self.limit})
        data = json_get(url)
        for t in data.get("tokens", []):
            image = (t.get("logoURI") or "").strip()
            addr = t.get("address") or ""
            token_tags = {str(x).lower() for x in (t.get("tags") or [])}
            if self.tags and not (self.tags & token_tags):
                continue
            if not image or not addr:
                continue
            self.emit(Candidate("chord-rh", "robinhood", addr.lower(), addr,
                                t.get("symbol") or "", image_ref=image,
                                event_ts=int(t.get("lastTradeTs") or time.time())))

    def __init__(self, q, store, interval=60, limit=200, base_url=CHORD, tags=("meme",)):
        self.limit = limit
        self.base_url = base_url.rstrip("/")
        self.tags = {x.lower() for x in tags if x}
        super().__init__("robinhood", interval, q, store)


def flap_candidate_from_log(ev):
    key = "{}:{}".format(ev.get("transactionHash", ""), ev.get("logIndex", "0x0"))
    data = ev.get("data", "")
    meta = (abi_str(data, 6) or "").strip()
    if not meta:
        return None
    block_ts = int(word(data, 0) or "0", 16)
    token_word = word(data, 3)
    token = "0x" + token_word[-40:] if token_word else key
    symbol = abi_str(data, 5) or ""
    return Candidate("bsc-flap", "bsc", token.lower(), token, symbol,
                     metadata_ref=meta, upstream_gateway=FLAP_GATEWAY,
                     event_ts=block_ts, event_key=key)


class BscFlapSource(PollingSource):
    def __init__(self, q, store, rpc_url=BSC_RPC, interval=0.35, lookback=1200):
        self.rpc_url = rpc_url
        self.lookback = lookback
        self.next_from = None
        self.seen_events = set()
        super().__init__("bsc-flap", interval, q, store)

    def tick(self):
        cur = int(bsc_rpc(self.rpc_url, "eth_blockNumber", []), 16)
        if self.next_from is None:
            from_block = max(0, cur - self.lookback)
        else:
            # 5 个区块的 overlap 用来吃小 reorg；事件级 dedupe 会过滤重复。
            from_block = max(0, self.next_from - 5)
        logs = bsc_rpc(self.rpc_url, "eth_getLogs", [{
            "address": FLAP_PORTAL,
            "topics": [FLAP_TOPIC0],
            "fromBlock": hex(from_block),
            "toBlock": hex(cur),
        }])
        first_scan = self.next_from is None
        self.next_from = cur + 1
        emitted = 0
        for ev in logs:
            ev_key = "{}:{}".format(ev.get("transactionHash", ""), ev.get("logIndex", "0x0"))
            if ev_key in self.seen_events:
                continue
            self.seen_events.add(ev_key)
            if len(self.seen_events) > 20000:
                self.seen_events = set(list(self.seen_events)[-10000:])
            cand = flap_candidate_from_log(ev)
            if cand and self.emit(cand):
                emitted += 1
        if first_scan:
            log.info("bsc initial scan from=%d to=%d logs=%d emitted=%d", from_block, cur, len(logs), emitted)
        elif emitted:
            log.info("bsc scan from=%d to=%d logs=%d emitted=%d", from_block, cur, len(logs), emitted)


class BscFlapWSSource(threading.Thread):
    """BSC websocket 订阅；失败会退避重连。比 HTTP polling 少一跳。"""

    def __init__(self, q, store, wss_url):
        super().__init__(daemon=True, name="bsc-flap-ws")
        self.q = q
        self.store = store
        self.wss_url = wss_url
        self.last_error = ""

    def run(self):
        while True:
            try:
                import asyncio
                asyncio.run(self.listen())
            except Exception as e:  # noqa: BLE001
                self.last_error = type(e).__name__ + ":" + str(e)[:160]
                self.store.incr("bsc_ws_errors")
                log.warning("bsc ws reconnect error=%s", str(e)[:120])
                time.sleep(3)

    async def listen(self):
        import websockets
        async with websockets.connect(self.wss_url, ping_interval=20, ping_timeout=20,
                                      max_size=2 * 1024 * 1024) as ws:
            payload = {"jsonrpc": "2.0", "id": 1, "method": "eth_subscribe",
                       "params": ["logs", {"address": FLAP_PORTAL, "topics": [FLAP_TOPIC0]}]}
            await ws.send(json.dumps(payload))
            log.info("bsc ws subscribed")
            async for raw in ws:
                msg = json.loads(raw)
                result = (msg.get("params") or {}).get("result")
                if not isinstance(result, dict) or "data" not in result:
                    continue
                cand = flap_candidate_from_log(result)
                if cand:
                    emit_candidate(self.q, self.store, "bsc-flap-ws", cand)


class PumpPortalWSSource(threading.Thread):
    """PumpPortal/PumpDev 风格 new-token websocket。事件里通常有 mint/name/symbol/uri。"""

    def __init__(self, q, store, wss_url):
        super().__init__(daemon=True, name="pumpportal-ws")
        self.q = q
        self.store = store
        self.wss_url = wss_url
        self.last_error = ""

    def run(self):
        while True:
            try:
                import asyncio
                asyncio.run(self.listen())
            except Exception as e:  # noqa: BLE001
                self.last_error = type(e).__name__ + ":" + str(e)[:160]
                self.store.incr("solana_ws_errors")
                log.warning("solana ws reconnect error=%s", str(e)[:120])
                time.sleep(3)

    async def listen(self):
        import websockets
        async with websockets.connect(self.wss_url, ping_interval=20, ping_timeout=20,
                                      max_size=2 * 1024 * 1024) as ws:
            await ws.send(json.dumps({"method": "subscribeNewToken"}))
            log.info("solana ws subscribed")
            async for raw in ws:
                try:
                    event = json.loads(raw)
                except Exception as e:  # noqa: BLE001
                    self.store.incr("solana_ws_bad_json")
                    log.warning("solana ws bad json error=%s", str(e)[:120])
                    continue
                if event.get("type") and not event.get("txType"):
                    continue
                if event.get("txType") not in (None, "create"):
                    continue
                mint = event.get("mint") or event.get("token") or ""
                uri = (event.get("uri") or event.get("metadataUri") or event.get("metadata_uri") or "").strip()
                image = (event.get("image") or "").strip()
                if not mint or not (uri or image):
                    continue
                cand = Candidate("pumpportal-ws", "solana", mint, mint,
                                 event.get("symbol") or "", image_ref=image,
                                 metadata_ref=uri, event_ts=int(time.time()),
                                 event_key=str(event.get("signature") or mint))
                emit_candidate(self.q, self.store, "pumpportal-ws", cand)


def shrine_candidate(ev, chain="bsc", source="shrine-bnb"):
    """Shrine launch 事件 → Candidate。只要带 IPFS metadata 的 new_launch（Flap 的 meta 字段）。"""
    if not isinstance(ev, dict) or ev.get("type") != "new_launch":
        return None
    token = (ev.get("token") or "").strip().lower()
    meta = (ev.get("meta") or ev.get("metaUri") or "").strip()
    if not token or not cid_from_ref(meta):
        return None
    protocol = (ev.get("protocol") or ev.get("launchpad") or "").upper()
    return Candidate(source, chain, token, token, ev.get("symbol") or "",
                     metadata_ref=meta, upstream_gateway=FLAP_GATEWAY if protocol == "FLAP" else "",
                     event_ts=int(ev.get("timestamp") or 0), event_key=str(ev.get("txHash") or token))


class ShrineLaunchWSSource(threading.Thread):
    """发射台 launch 流（Shrine，免 key）。连上后会先补发最近一条事件，靠去重吸收。
    与 BSC 链上 TokenCreated 订阅并存：两路按 token 去重，谁先到用谁。"""

    def __init__(self, q, store, wss_url, chain="bsc", name="shrine-bnb"):
        super().__init__(daemon=True, name=name)
        self.q = q
        self.store = store
        self.wss_url = wss_url
        self.chain = chain
        self.last_error = ""

    def run(self):
        while True:
            try:
                import asyncio
                asyncio.run(self.listen())
            except Exception as e:  # noqa: BLE001
                self.last_error = type(e).__name__ + ":" + str(e)[:160]
                self.store.incr(self.name + "_ws_errors")
                log.warning("%s ws reconnect error=%s", self.name, str(e)[:120])
                time.sleep(3)

    async def listen(self):
        import websockets
        async with websockets.connect(self.wss_url, ping_interval=20, ping_timeout=20,
                                      max_size=2 * 1024 * 1024) as ws:
            log.info("%s ws connected", self.name)
            async for raw in ws:
                try:
                    ev = json.loads(raw)
                except ValueError:
                    self.store.incr(self.name + "_bad_json")
                    continue
                cand = shrine_candidate(ev, self.chain, self.name)
                if cand:
                    emit_candidate(self.q, self.store, self.name, cand)
                elif isinstance(ev, dict) and ev.get("type") == "new_launch":
                    self.store.incr(self.name + "_skipped_non_ipfs")


class FourMemeSource(PollingSource):
    """Four.meme 新币轮询。注意：平台可能有 Cloudflare/地域 403，默认可关。"""

    def tick(self):
        payload = {"type": "NEW", "listType": "NOR", "pageIndex": 1,
                   "pageSize": self.limit, "status": "ALL", "sort": "DESC"}
        data = post_json(self.base_url + "/public/token/search", payload)
        rows = (data.get("data") or {}).get("list") or (data.get("data") or {}).get("records") or []
        if isinstance(data.get("data"), list):
            rows = data["data"]
        for t in rows:
            if not isinstance(t, dict):
                continue
            addr = (t.get("address") or t.get("tokenAddress") or "").lower()
            image = (t.get("imgUrl") or t.get("image") or t.get("logo") or "").strip()
            if addr and image:
                self.emit(Candidate("fourmeme", "bsc", addr, addr,
                                    t.get("symbol") or t.get("shortName") or "",
                                    image_ref=image,
                                    event_ts=int(t.get("createTime") or time.time())))

    def __init__(self, q, store, interval=15, limit=50,
                 base_url="https://four.meme/meme-api/v1"):
        self.limit = limit
        self.base_url = base_url.rstrip("/")
        super().__init__("fourmeme", interval, q, store)


def heartbeat(args, store, q):
    while True:
        snap = store.snapshot()
        counters = snap["counters"]
        errors = sum(v for k, v in counters.items() if k.endswith("_errors"))
        log.info("heartbeat queue=%d candidates=%d images_ok=%d images_failed=%d retries=%d errors=%d",
                 q.qsize(), snap["candidates"], snap["images"].get("ok", 0),
                 snap["images"].get("failed", 0), counters.get("retries_scheduled", 0), errors)
        time.sleep(args.log_heartbeat_interval)


def source_race(counters):
    """按来源汇总：首到次数、作为重复到达的次数与平均落后毫秒。"""
    out = {}
    for k, v in counters.items():
        for prefix, field in (("token_first_", "first"), ("token_dup_lag_ms_", "lag_ms_sum"),
                              ("token_dup_", "dup")):
            if k.startswith(prefix):
                out.setdefault(k[len(prefix):], {})[field] = v
                break
    for v in out.values():
        if v.get("dup"):
            v["avg_lag_ms"] = int(v.pop("lag_ms_sum", 0) / v["dup"])
        v.pop("lag_ms_sum", None)
    return out


def make_health(args, store, q, started, sources):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, fmt, *args_):
            return

        def send_json(self, obj, status=200):
            body = json.dumps(obj, ensure_ascii=False, sort_keys=True).encode()
            self.send_response(status)
            self.send_header("content-type", "application/json")
            self.send_header("content-length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):
            parsed = urllib.parse.urlparse(self.path)
            if parsed.path in ("/health", "/metrics"):
                snap = store.snapshot()
                snap.update({
                    "ok": True,
                    "uptime_s": int(time.time() - started),
                    "queue": q.qsize(),
                    "latency": LATENCY.summary(),
                    "source_race": source_race(snap["counters"]),
                    "sources": {
                        "bsc": args.enable_bsc,
                        "shrine_bnb_ws": bool(args.shrine_bnb_ws),
                        "bsc_ws": bool(args.bsc_wss),
                        "solana": args.enable_solana,
                        "solana_ws": bool(args.pumpportal_ws),
                        "robinhood": args.enable_robinhood,
                        "fourmeme": args.enable_fourmeme,
                        "running": [x.name for x in sources],
                        "last_errors": {x.name: getattr(x, "last_error", "") for x in sources
                                        if getattr(x, "last_error", "")},
                    },
                })
                self.send_json(snap)
                return
            if parsed.path == "/images":
                qs = urllib.parse.parse_qs(parsed.query)
                try:
                    limit = min(200, max(1, int((qs.get("limit") or ["50"])[0])))
                except ValueError:
                    limit = 50
                self.send_json({"images": store.recent_images(limit)})
                return
            if parsed.path.startswith("/tokens/"):
                parts = [urllib.parse.unquote(x) for x in parsed.path.split("/") if x]
                if len(parts) == 3:
                    row = store.token_get(parts[1], parts[2])
                    if row:
                        if row.get("cid"):
                            row["gateway_url"] = args.public_gateway.rstrip("/") + "/ipfs/" + row["cid"]
                        self.send_json(row)
                    else:
                        self.send_json({"error": "not_found"}, 404)
                    return
            self.send_json({"error": "not_found"}, 404)

    return ThreadingHTTPServer((args.bind, args.port), Handler)


def env_bool(name, default):
    raw = os.environ.get(name)
    if raw is None:
        return default
    return raw.lower() not in ("0", "false", "no", "off")


def parse_args():
    ap = argparse.ArgumentParser()
    ap.add_argument("--ipfs-api", default=os.environ.get("IPFS_API", "http://127.0.0.1:5001"))
    ap.add_argument("--ipfs-gateway", default=os.environ.get("IPFS_GATEWAY", "http://127.0.0.1:8080"))
    ap.add_argument("--public-gateway", default=os.environ.get("PUBLIC_GATEWAY", "http://127.0.0.1:8080"))
    ap.add_argument("--state", default=os.environ.get("STATE_DB", "/data/memecoin-image-fetchd.sqlite"))
    ap.add_argument("--bind", default=os.environ.get("BIND", "0.0.0.0"))
    ap.add_argument("--port", type=int, default=int(os.environ.get("PORT", "8711")))
    ap.add_argument("--workers", type=int, default=int(os.environ.get("WORKERS", "4")))
    ap.add_argument("--queue-size", type=int, default=int(os.environ.get("QUEUE_SIZE", "500")))
    ap.add_argument("--retry-max", type=int, default=int(os.environ.get("RETRY_MAX", "2")))
    ap.add_argument("--retry-delay", type=float, default=float(os.environ.get("RETRY_DELAY", "15")))
    ap.add_argument("--retry-fast", default=os.environ.get("RETRY_FAST", "0.5,1,2,4,8"))
    ap.add_argument("--log-heartbeat-interval", type=float,
                    default=float(os.environ.get("LOG_HEARTBEAT_INTERVAL", "60")))
    ap.add_argument("--fetch-timeout", type=float, default=float(os.environ.get("FETCH_TIMEOUT", "20")))
    ap.add_argument("--race-timeout", type=float, default=float(os.environ.get("RACE_TIMEOUT", "25")))
    ap.add_argument("--meta-timeout", type=float, default=float(os.environ.get("META_TIMEOUT", "5")))
    ap.add_argument("--pin-wait", type=float, default=float(os.environ.get("PIN_WAIT", "45")))
    ap.add_argument("--pin-rescue-wait", type=float, default=float(os.environ.get("PIN_RESCUE_WAIT", "3")))
    ap.add_argument("--ipfs-fallback-gateways",
                    default=os.environ.get("IPFS_FALLBACK_GATEWAYS", DEFAULT_FALLBACK_GATEWAYS))
    ap.add_argument("--shrine-bnb-ws", default=os.environ.get("SHRINE_BNB_WS", SHRINE_BNB_WS))
    ap.add_argument("--bsc-rpc", default=os.environ.get("BSC_RPC", BSC_RPC))
    ap.add_argument("--bsc-wss", default=os.environ.get("BSC_WSS", ""))
    ap.add_argument("--bsc-lookback", type=int, default=int(os.environ.get("BSC_LOOKBACK", "1200")))
    ap.add_argument("--pumpportal-ws", default=os.environ.get("PUMPPORTAL_WS", ""))
    ap.add_argument("--chord-base", default=os.environ.get("CHORD_BASE_URL", CHORD))
    ap.add_argument("--solana-interval", type=float, default=float(os.environ.get("SOLANA_INTERVAL", "10")))
    ap.add_argument("--robinhood-interval", type=float, default=float(os.environ.get("ROBINHOOD_INTERVAL", "60")))
    ap.add_argument("--robinhood-tags", default=os.environ.get("ROBINHOOD_TAGS", "meme"))
    ap.add_argument("--fourmeme-interval", type=float, default=float(os.environ.get("FOURMEME_INTERVAL", "15")))
    ap.add_argument("--fourmeme-base", default=os.environ.get("FOURMEME_API_BASE", "https://four.meme/meme-api/v1"))
    ap.add_argument("--enable-bsc", action=argparse.BooleanOptionalAction, default=env_bool("ENABLE_BSC", True))
    ap.add_argument("--enable-solana", action=argparse.BooleanOptionalAction, default=env_bool("ENABLE_SOLANA", True))
    ap.add_argument("--enable-robinhood", action=argparse.BooleanOptionalAction,
                    default=env_bool("ENABLE_ROBINHOOD", True))
    ap.add_argument("--enable-fourmeme", action=argparse.BooleanOptionalAction,
                    default=env_bool("ENABLE_FOURMEME", False))
    ap.add_argument("--solana-chord-poll", action=argparse.BooleanOptionalAction,
                    default=env_bool("SOLANA_CHORD_POLL", True))
    return ap.parse_args()


def main():
    logging.basicConfig(level=os.environ.get("LOG_LEVEL", "INFO").upper(),
                        format="%(asctime)s %(levelname)s %(name)s %(message)s")
    args = parse_args()
    args.ipfs_fallback_gateways = [x.strip() for x in args.ipfs_fallback_gateways.split(",") if x.strip()]
    args.retry_fast = [float(x) for x in args.retry_fast.split(",") if x.strip()]
    log.info("starting fetchd workers=%d queue=%d", args.workers, args.queue_size)
    wait_ipfs(args.ipfs_api)
    store = Store(args.state)
    q = queue.Queue(maxsize=args.queue_size)
    started = time.time()
    for i in range(args.workers):
        threading.Thread(target=worker, args=(q, args, store), daemon=True,
                         name=f"worker-{i}").start()
    sources = []
    if args.enable_bsc:
        if args.shrine_bnb_ws:
            sources.append(ShrineLaunchWSSource(q, store, args.shrine_bnb_ws))
        if args.bsc_wss:
            sources.append(BscFlapWSSource(q, store, args.bsc_wss))
        else:
            sources.append(BscFlapSource(q, store, rpc_url=args.bsc_rpc, lookback=args.bsc_lookback))
        if args.enable_fourmeme:
            sources.append(FourMemeSource(q, store, interval=args.fourmeme_interval,
                                          base_url=args.fourmeme_base))
    if args.enable_solana:
        if args.pumpportal_ws:
            sources.append(PumpPortalWSSource(q, store, args.pumpportal_ws))
        if args.solana_chord_poll or not args.pumpportal_ws:
            sources.append(SolanaChordSource(q, store, interval=args.solana_interval,
                                             base_url=args.chord_base))
    if args.enable_robinhood:
        rh_tags = [x.strip() for x in args.robinhood_tags.split(",") if x.strip()]
        sources.append(RobinhoodChordSource(q, store, interval=args.robinhood_interval,
                                            base_url=args.chord_base, tags=rh_tags))
    for src in sources:
        src.start()
    threading.Thread(target=heartbeat, args=(args, store, q), daemon=True, name="heartbeat").start()
    server = make_health(args, store, q, started, sources)
    log.info("api listening bind=%s port=%d sources=%s", args.bind, args.port,
             ",".join(x.name for x in sources))
    server.serve_forever()


if __name__ == "__main__":
    main()
