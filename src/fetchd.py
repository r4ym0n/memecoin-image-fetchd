#!/usr/bin/env python3
"""meme-image-fetchd：新币图片预热到本地 IPFS。

输入三路候选：
  - BSC Flap TokenCreated（链上事件，最接近「刚发射」）
  - Solana Chord sort=new 榜单（pump.fun / PumpSwap 等新币）
  - Robinhood Chain Chord 24h 榜单（meme 与股票代币 Logo）

图片两类：
  1. 已经是 IPFS CID：race 拉取（本地 kubo + 上游 gateway），成功后 pin 原 CID。
  2. 普通 HTTPS 图片：下载校验后 ipfs add，生成我们自己的 CID。

输出：
  - 本地 IPFS repo（预热/缓存本体）
  - sqlite 状态库（去重与结果）
  - JSON health/metrics 端点
"""
import argparse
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
from dataclasses import dataclass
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


@dataclass
class FetchResult:
    status: int
    body: bytes
    ms: int
    error: str = ""
    content_type: str = ""
    winner: str = ""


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


def http_get(url, timeout=20, max_bytes=MAX_IMAGE_BYTES, untrusted=False):
    t0 = time.time()
    try:
        opener = urllib.request.urlopen
        if untrusted:
            err = public_url_error(url)
            if err:
                return FetchResult(0, b"", now_ms() - t0, err)
            opener = PUBLIC_REDIRECT_OPENER.open
        req = urllib.request.Request(url, headers=UA)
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


def ipfs_api(api_base, path, data=None, headers=None, timeout=30):
    url = api_base.rstrip("/") + "/api/v0/" + path
    req = urllib.request.Request(url, data=data, headers=headers or {}, method="POST")
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.read()


def ipfs_add(api_base, body, filename="image"):
    boundary = "----meme-image-fetchd-" + hashlib.sha256(body).hexdigest()[:16]
    head = (
        "--" + boundary + "\r\n"
        'Content-Disposition: form-data; name="file"; filename="' + filename + '"\r\n'
        "Content-Type: application/octet-stream\r\n\r\n"
    ).encode()
    tail = ("\r\n--" + boundary + "--\r\n").encode()
    data = head + body + tail
    raw = ipfs_api(api_base, "add?pin=true&quieter=true", data=data,
                   headers={"Content-Type": "multipart/form-data; boundary=" + boundary}, timeout=60)
    last = raw.decode("utf-8", "replace").strip().splitlines()[-1]
    return json.loads(last)["Hash"]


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
            """)
            self.db.commit()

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

    def token_done(self, cand, image_key, status, cid="", source_url=""):
        token_key = cand.chain + ":" + (cand.token or cand.key).lower()
        with self.lock:
            self.db.execute(
                "insert into tokens(token_key,chain,token,symbol,image_key,cid,status,source_url,updated_at)"
                " values(?,?,?,?,?,?,?,?,?)"
                " on conflict(token_key) do update set symbol=excluded.symbol,"
                " image_key=excluded.image_key,cid=excluded.cid,status=excluded.status,"
                " source_url=excluded.source_url,updated_at=excluded.updated_at",
                (token_key, cand.chain, cand.token or cand.key, cand.symbol, image_key, cid,
                 status, source_url, int(time.time())))
            self.db.commit()

    def token_get(self, chain, token):
        token_key = chain + ":" + token.lower()
        with self.lock:
            row = self.db.execute(
                "select chain,token,symbol,image_key,cid,status,source_url,updated_at"
                " from tokens where token_key=?", (token_key,)).fetchone()
        if not row:
            return None
        keys = ("chain", "token", "symbol", "image_key", "cid", "status", "source_url", "updated_at")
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

    def start_pin(self, cid):
        """后台立即触发 kubo pin/add：本地节点马上开始 bitswap 拉取（缓存抢先），
        与 HTTP race 并行。返回 (thread, result_box)，调用方用 wait_pin 收尾。"""
        if not self.args.ipfs_api or not cid:
            return None
        box = {}

        def run():
            try:
                ipfs_pin(self.args.ipfs_api, cid)
                box["ok"] = True
            except Exception as e:  # noqa: BLE001
                box["ok"] = False
                box["error"] = str(e)[:120]

        t = threading.Thread(target=run, daemon=True)
        t.start()
        return (t, box)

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

    def fetch_metadata(self, cand):
        ref = cand.metadata_ref
        cid = cid_from_ref(ref)
        if cid:
            self.start_pin(cid)  # metadata 也提前预热，fire-and-forget
            r = self.fetch_ipfs(cid, ref, cand.upstream_gateway)
        else:
            r = http_get(ref, timeout=self.args.fetch_timeout, max_bytes=1024 * 1024, untrusted=True)
        if r.status != 200 or not r.body:
            raise RuntimeError(f"metadata {r.status} {r.error}")
        meta = json.loads(r.body.decode("utf-8", "replace"))
        image = (meta.get("image") or "").strip()
        if not image:
            raise RuntimeError("metadata has no image")
        return image

    def finish(self, cand, key, status, cid="", nbytes=0, error="", source_url=""):
        self.store.image_done(key, status, cid=cid, nbytes=nbytes, error=error, source_url=source_url)
        self.store.token_done(cand, key, status, cid=cid, source_url=source_url)

    def process(self, cand):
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
        cid = cid_from_ref(ref)
        if prior and prior[0] == "ok":
            existing_cid = cid or prior[1]
            if existing_cid and ipfs_present(self.args.ipfs_api, existing_cid):
                self.store.incr("images_dedup_hit")
                self.store.token_done(cand, key, "ok", cid=existing_cid, source_url=ref)
                return True

        if cid:
            if ipfs_present(self.args.ipfs_api, cid):
                try:
                    ipfs_pin(self.args.ipfs_api, cid)
                except Exception as e:  # noqa: BLE001
                    self.store.incr("repin_errors")
                    log.warning("repin failed cid=%s error=%s", cid, str(e)[:120])
                nbytes = prior[2] if prior else (ipfs_block_size(self.args.ipfs_api, cid) or 0)
                self.finish(cand, key, "ok", cid=cid, nbytes=nbytes, source_url=ref)
                self.store.incr("images_local_hit")
                return True
            pin = self.start_pin(cid)  # 双通道：事件一出立即让本地 kubo 开始 bitswap 拉取
            r = self.fetch_ipfs(cid, ref, cand.upstream_gateway)
            if r.status == 200 and looks_like_image(r.body, r.content_type):
                ok, perr = self.wait_pin(pin, cid, self.args.pin_wait)
                if not ok:
                    self.finish(cand, key, "failed", cid=cid, nbytes=len(r.body),
                                          error=perr[:180], source_url=ref)
                    return False
                self.finish(cand, key, "ok", cid=cid, nbytes=len(r.body), source_url=ref)
                return True
            # race 失败/非图片：pin 通道是最后希望，它完成后 blocks 已在本地
            ok, _perr = self.wait_pin(pin, cid, self.args.pin_wait)
            if ok:
                lr = self.local_image(cid, ref)
                if lr.status == 200 and looks_like_image(lr.body, lr.content_type):
                    self.finish(cand, key, "ok", cid=cid, nbytes=len(lr.body), source_url=ref)
                    self.store.incr("images_pin_rescued")
                    return True
            err = r.error or ("bad_image" if r.status == 200 else f"fetch_http_{r.status}")
            self.finish(cand, key, "failed", cid=cid, nbytes=len(r.body),
                                  error=err[:180], source_url=ref)
            return False

        r = http_get(ref, timeout=self.args.fetch_timeout, untrusted=True)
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


def worker(q, args, store):
    proc = Processor(args, store)
    attempts = {}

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
            dedup_key = cand.source + ":" + (cand.event_key or cand.key)
            row = store.token_get(cand.chain, cand.token or cand.key) or {}
            image_row = store.image_row(row.get("image_key") or "") if row else None
            nbytes = image_row[2] if image_row else ""
            image_error = image_row[3] if image_row else ""
            elapsed_ms = int((time.time() - t0) * 1000)
            if ok:
                attempts.pop(dedup_key, None)
                log.info("image ok chain=%s token=%s symbol=%s cid=%s bytes=%s ms=%d",
                         cand.chain, (cand.token or cand.key)[:80], cand.symbol[:40],
                         (row.get("cid") or "")[:16], nbytes, elapsed_ms)
            else:
                n = attempts.get(dedup_key, 0) + 1
                attempts[dedup_key] = n
                log.warning("image failed chain=%s token=%s symbol=%s error=%s ms=%d retry=%d/%d",
                            cand.chain, (cand.token or cand.key)[:80], cand.symbol[:40],
                            (image_error or row.get("error") or "")[:120], elapsed_ms, n, args.retry_max)
                if n <= args.retry_max:
                    threading.Timer(args.retry_delay * n, retry_later, args=(cand,)).start()
        except Exception as e:
            store.incr("worker_errors")
            log.exception("worker error chain=%s token=%s",
                          cand.chain, (cand.token or cand.key)[:80])
            store.image_done("err:" + cand.key, "failed", error=type(e).__name__ + ":" + str(e)[:120])
            store.token_done(cand, "err:" + cand.key, "failed")
        finally:
            q.task_done()


def emit_candidate(q, store, source_name, cand):
    source_key = cand.source + ":" + (cand.event_key or cand.key)
    if store.candidate_seen(source_key):
        return False
    try:
        q.put_nowait(cand)
        store.incr(source_name + "_emitted")
        log.info("candidate source=%s chain=%s token=%s symbol=%s image=%s metadata=%s",
                 cand.source, cand.chain, (cand.token or cand.key)[:80], cand.symbol[:40],
                 describe_ref(cand.image_ref), describe_ref(cand.metadata_ref))
        return True
    except queue.Full:
        store.incr("queue_dropped")
        log.warning("queue full; dropped candidate source=%s chain=%s token=%s",
                    cand.source, cand.chain, (cand.token or cand.key)[:80])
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
                    "sources": {
                        "bsc": args.enable_bsc,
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
    ap.add_argument("--public-gateway", default=os.environ.get("PUBLIC_GATEWAY", "http://127.0.0.1:8088"))
    ap.add_argument("--state", default=os.environ.get("STATE_DB", "/data/memecoin-image-fetchd.sqlite"))
    ap.add_argument("--bind", default=os.environ.get("BIND", "0.0.0.0"))
    ap.add_argument("--port", type=int, default=int(os.environ.get("PORT", "8711")))
    ap.add_argument("--workers", type=int, default=int(os.environ.get("WORKERS", "4")))
    ap.add_argument("--queue-size", type=int, default=int(os.environ.get("QUEUE_SIZE", "500")))
    ap.add_argument("--retry-max", type=int, default=int(os.environ.get("RETRY_MAX", "2")))
    ap.add_argument("--retry-delay", type=float, default=float(os.environ.get("RETRY_DELAY", "15")))
    ap.add_argument("--log-heartbeat-interval", type=float,
                    default=float(os.environ.get("LOG_HEARTBEAT_INTERVAL", "60")))
    ap.add_argument("--fetch-timeout", type=float, default=float(os.environ.get("FETCH_TIMEOUT", "20")))
    ap.add_argument("--race-timeout", type=float, default=float(os.environ.get("RACE_TIMEOUT", "25")))
    ap.add_argument("--pin-wait", type=float, default=float(os.environ.get("PIN_WAIT", "45")))
    ap.add_argument("--ipfs-fallback-gateways",
                    default=os.environ.get("IPFS_FALLBACK_GATEWAYS", "https://gateway.pinata.cloud"))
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
