#!/usr/bin/env python3
"""Drive a live rta against real XRootD and dCache storage.

Jobs go straight to JetStream, so Rucio's polling does not hide rta's
behaviour. Every DONE is checked against the destination storage itself
(size and adler32), and every other outcome is checked for leftovers.
rta's own report is never the only evidence.

  testbed.py correctness
  testbed.py ladder --mib 16 --steps 10,50,100,200
  testbed.py smallfiles --kib 64 --count 5000
  testbed.py hold --count 500 --mib 64
  testbed.py clean

Run it on the control-plane host. See README.md in this directory.
"""
import argparse
import asyncio
import base64
import hashlib
import json
import os
import subprocess
import sys
import time
import urllib.parse
import urllib.request
import uuid
import zlib
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

import nats
import requests

CA = os.environ.get("TESTBED_CA", "/etc/pki/tls/certs/ca-bundle.crt")
NATS_URL = os.environ.get("TESTBED_NATS", "nats://127.0.0.1:4222")
METRICS = os.environ.get("TESTBED_METRICS", "http://127.0.0.1:9464/metrics")
ISSUER = os.environ.get("TESTBED_ISSUER", "issuer.py")
VO = "bench"
ROOT = "captest"
RW = "storage.read:/ storage.create:/ storage.modify:/"
RO = "storage.read:/"

# Two XRootD servers and one dCache door, as host:port.
RSES = {}
for _name, _default in (("XRD2", "xrootd-a.example:1094"), ("XRD5", "xrootd-b.example:1094"), ("DCACHE1", "dcache.example:2880")):
    _host, _port = os.environ.get("TESTBED_" + _name, _default).rsplit(":", 1)
    RSES[_name] = (_host, int(_port))
RSE_IDS = {r: f"{i:032x}" for i, r in enumerate(RSES, 1)}
PAIRS = [(a, b) for a in RSES for b in RSES if a != b]

_tokens = {}


def mint(rse, scope=RW, lifetime=7200, fresh=False):
    key = (rse, scope, lifetime)
    if fresh or key not in _tokens:
        _tokens[key] = subprocess.check_output(
            ["/usr/bin/python3", ISSUER, "mint", "--aud", RSES[rse][0], "--scope", scope, "--lifetime", str(lifetime)]
        ).decode().strip()
    return _tokens[key]


def url(rse, rel):
    host, port = RSES[rse]
    return f"https://{host}:{port}/rucio/{ROOT}/{rel}"


_sessions = {}


def session():
    import threading
    k = threading.get_ident()
    if k not in _sessions:
        s = requests.Session()
        s.verify = CA
        _sessions[k] = s
    return _sessions[k]


def auth(rse):
    return {"Authorization": "Bearer " + mint(rse)}


def put(rse, rel, data):
    for i in range(8):
        r = session().put(url(rse, rel), data=data, headers=auth(rse), timeout=600)
        if r.status_code < 300:
            return url(rse, rel)
        time.sleep(i + 1)
    raise RuntimeError(f"PUT {rse} {rel}: {r.status_code} {r.text[:200]}")


def stat(rse, rel, digest=True):
    """Return (size, adler32) from the storage, or None when absent."""
    h = auth(rse)
    if digest:
        h["Want-Digest"] = "adler32"
    for i in range(12):  # dCache blocks a client for up to 20s with 429
        try:
            r = session().head(url(rse, rel), headers=h, timeout=300, allow_redirects=True)
        except requests.ConnectionError:  # the drill has the server down
            time.sleep(5)
            continue
        if r.status_code == 404:
            return None
        if r.status_code == 200:
            dg = r.headers.get("Digest", "")
            ad = next((p.split("=", 1)[1] for p in dg.split(",") if p.strip().lower().startswith("adler32=")), None)
            return int(r.headers.get("Content-Length", -1)), (ad or "").lower().rjust(8, "0")
        time.sleep(3)
    raise RuntimeError(f"HEAD {rse} {rel}: {r.status_code}")


def sha(rse, rel):
    h = hashlib.sha256()
    with session().get(url(rse, rel), headers=auth(rse), stream=True, timeout=600) as r:
        r.raise_for_status()
        for c in r.iter_content(1 << 20):
            h.update(c)
    return h.hexdigest()


def adler(data):
    return f"{zlib.adler32(data) & 0xFFFFFFFF:08x}"


def iso(t):
    return t.isoformat().replace("+00:00", "Z")


def ts(s):
    return datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp()


def pct(a, p):
    a = sorted(a)
    return round(a[min(len(a) - 1, int(len(a) * p))], 3) if a else None


def metrics():
    out = Counter()
    try:
        text = urllib.request.urlopen(METRICS, timeout=5).read().decode()
    except Exception:
        return out
    for line in text.splitlines():
        if line.startswith("#"):
            continue
        k, v = line.rsplit(" ", 1)
        name = k.split("{", 1)[0]
        out[name] += float(v)
        out[k] = float(v)
    return out


def job(tid, srcs, dst, size, sums, lane="normal", vo=VO, expires=3600, created=None, meta=None, **opts):
    """srcs is [(rse, url, token)], dst is (rse, url, token)."""
    now = created or datetime.now(timezone.utc)
    o = {
        "checksum_mode": "both", "checksum_algo": "adler32", "overwrite": False, "strict_copy": False,
        "create_parent": True, "cleanup_on_failure": True, "copy_mode": "pull", "fallback_push": False,
        "streams": 1, "timeout_s": 600, "scitag": 0, "ip_preference": "any",
    }
    o.update(opts)

    def ep(e):
        return {"url": e[1], "rse": e[0], "rse_id": RSE_IDS[e[0]], "token": e[2]}
    return {
        "v": 1, "transfer_id": tid, "request_id": uuid.uuid4().hex, "attempt": 0, "vo": vo,
        "activity": "Functional Test", "priority": 3, "lane": lane, "created_at": iso(now),
        "expires_at": iso(now + timedelta(seconds=expires)), "sources": [ep(s) for s in srcs],
        "destination": ep(dst), "file": {"scope": "test", "name": tid, "size": size, "checksums": sums},
        "options": o, "metadata": meta or {},
    }


class Bus:
    async def __aenter__(self):
        self.nc = await nats.connect(NATS_URL)
        self.js = self.nc.jetstream(publish_async_max_pending=4000)
        self.results = defaultdict(list)
        self.opened = datetime.now(timezone.utc)
        self.token_requests = []
        self.token_mode = "ok"
        self.sub = await self.js.subscribe(
            f"rta.v1.results.{VO}", cb=self._result,
            config=nats.js.api.ConsumerConfig(deliver_policy=nats.js.api.DeliverPolicy.NEW,
                                              ack_policy=nats.js.api.AckPolicy.NONE))
        self.tok = await self.nc.subscribe(f"rta.v1.token.{VO}", cb=self._token)
        self.cancel_kv = await self.js.key_value("rta_cancel")
        return self

    async def __aexit__(self, *a):
        await self.nc.close()

    async def _result(self, m):
        r = json.loads(m.data)
        r["_recv"] = time.time()
        self.results[r["transfer_id"]].append(r)

    async def _token(self, m):
        q = json.loads(m.data)
        self.token_requests.append(q)
        if self.token_mode == "silent":
            return
        if self.token_mode == "reject":
            await m.respond(json.dumps({"v": 1, "error": {"code": "REQUEST_NOT_ACTIVE", "message": "no"}}).encode())
            return
        life = 30 if self.token_mode == "short" else int(q["min_valid_s"]) + 600
        rse = next(r for r, i in RSE_IDS.items() if i == q["rse_id"])
        t = await asyncio.to_thread(mint, rse, RW, life, True)
        pad = t.split(".")[1]
        exp = json.loads(base64.urlsafe_b64decode(pad + "=" * (-len(pad) % 4)))["exp"]
        await m.respond(json.dumps({"v": 1, "token": t, "exp": exp}).encode())

    async def submit(self, j, msgid=None):
        await self.js.publish(f"rta.v1.jobs.{j['lane']}.{j['vo']}.{j['destination']['rse']}",
                              json.dumps(j).encode(), headers={"Nats-Msg-Id": msgid or j["transfer_id"]})

    async def submit_many(self, jobs):
        futs = []
        for j in jobs:
            futs.append(await self.js.publish_async(
                f"rta.v1.jobs.{j['lane']}.{j['vo']}.{j['destination']['rse']}",
                json.dumps(j).encode(), headers={"Nats-Msg-Id": j["transfer_id"]}))
        await asyncio.gather(*futs)

    async def cancel(self, j, reason="testbed cancel"):
        await self.cancel_kv.put(j["transfer_id"], json.dumps({
            "v": 1, "transfer_id": j["transfer_id"], "request_id": j["request_id"], "reason": reason,
            "issued_at": iso(datetime.now(timezone.utc))}).encode())

    async def wait(self, ids, timeout):
        ids = set(ids)
        end = time.time() + timeout
        check = time.time() + 15
        while time.time() < end and any(i not in self.results for i in ids):
            await asyncio.sleep(0.05)
            if time.time() > check:
                check = time.time() + 15
                await self.reread(ids)
        return [i for i in ids if i not in self.results]

    async def reread(self, ids):
        """Take results from the stream. A live subscription can die with NATS."""
        got = defaultdict(list)
        try:
            sub = await self.js.subscribe(
                f"rta.v1.results.{VO}",
                config=nats.js.api.ConsumerConfig(
                    deliver_policy=nats.js.api.DeliverPolicy.BY_START_TIME, opt_start_time=iso(self.opened),
                    ack_policy=nats.js.api.AckPolicy.NONE))
            while True:
                r = json.loads((await sub.next_msg(timeout=2)).data)
                if r["transfer_id"] in ids:
                    got[r["transfer_id"]].append(r)
        except Exception as e:
            if "timeout" not in repr(e).lower():
                print("reread", repr(e), file=sys.stderr)
        self.results.update(got)


def err(r):
    e = r.get("error") or {}
    return "/".join(str(e.get(k)) for k in ("scope", "phase", "code", "http_status", "recoverable"))


# ---------------------------------------------------------------- correctness

async def correctness(a):
    run = f"c{int(time.time())}"
    small, mid = os.urandom(1 << 20), os.urandom(100 << 20)
    blobs = {"0B": b"", "1B": b"x", "1M": small, "100M": mid}
    checks = []  # case, ok, detail

    def check(case, ok, detail=""):
        checks.append({"case": case, "ok": bool(ok), "detail": detail})
        print(("PASS " if ok else "FAIL ") + case + (f"  [{detail}]" if detail else ""), flush=True)

    with ThreadPoolExecutor(6) as ex:
        list(ex.map(lambda x: put(x[0], f"{run}/src/{x[1]}", blobs[x[1]]), [(r, n) for r in RSES for n in blobs]))
    print("sources uploaded", run, flush=True)

    async with Bus() as bus:
        n = 0

        def mk(src, dst, blob="1M", rel=None, **kw):
            nonlocal n
            n += 1
            tid = f"{run}-{n:04d}"
            rel = rel or f"{run}/dst/{tid}"
            data = blobs[blob]
            srcs = kw.pop("srcs", None) or [(src, url(src, f"{run}/src/{blob}"), kw.pop("stok", None) or mint(src))]
            sums = kw.pop("sums", {"adler32": adler(data)})
            j = job(tid, srcs, (dst, kw.pop("durl", None) or url(dst, rel), kw.pop("dtok", None) or mint(dst)),
                    kw.pop("size", len(data)), sums, **kw)
            j["_rel"] = rel
            return j

        async def go(j, timeout=120, submit=True):
            rel = j.pop("_rel")
            if submit:
                await bus.submit(j)
            await bus.wait([j["transfer_id"]], timeout)
            rs = bus.results.get(j["transfer_id"], [])
            return (rs[0] if rs else {"state": "NO RESULT"}), rel

        async def expect_done(case, j, blob, timeout=300):
            dst = j["destination"]["rse"]
            r, rel = await go(j, timeout)
            st = await asyncio.to_thread(stat, dst, rel) if r["state"] == "DONE" else None
            want = (len(blobs[blob]), adler(blobs[blob]))
            good = r["state"] == "DONE" and st == want and r["bytes"] == want[0]
            check(case, good, "" if good else f"{r['state']} {err(r)} bytes={r.get('bytes')} storage={st} {(r.get('error') or {}).get('message','')[:160]}")
            return r

        async def expect_fail(case, j, code, state="FAILED", phase=None, left=False, recov=None, timeout=120):
            dst = j["destination"]["rse"]
            r, rel = await go(j, timeout)
            e = r.get("error") or {}
            st = await asyncio.to_thread(stat, dst, rel)
            good = r["state"] == state and (code is None or e.get("code") == code) and (st is not None) == left
            if phase:
                good = good and e.get("phase") == phase
            if recov is not None:
                good = good and e.get("recoverable") == recov
            check(case, good, f"{r['state']} {err(r)} leftover={st is not None}")
            return r

        def remote_code(d, checksum_mode, code):
            # dCache starts the COPY with 202 and reports the source's
            # status only in the marker text. That is EIO, as in FTS.
            return "EIO" if d.startswith("DCACHE") and checksum_mode == "target" else code

        # 1. every pair, both modes, every size
        tasks = []
        for s, d in PAIRS:
            for mode in ("pull", "push"):
                for b in blobs:
                    tasks.append(expect_done(f"copy {s}->{d} {mode} {b}", mk(s, d, b, copy_mode=mode), b))
        await asyncio.gather(*tasks)

        # 2. options
        for cm in ("none", "source", "target", "both"):
            await expect_done(f"checksum_mode={cm}", mk("XRD5", "DCACHE1", checksum_mode=cm), "1M")
        await expect_done("strict_copy", mk("XRD5", "DCACHE1", strict_copy=True), "1M")
        for s, d in (("XRD2", "XRD5"), ("XRD5", "DCACHE1"), ("DCACHE1", "XRD5")):
            await expect_done(f"streams=4 {s}->{d}", mk(s, d, "100M", streams=4), "100M")
        await expect_done("scitag", mk("XRD2", "XRD5", scitag=2753), "1M")
        for s, d in PAIRS[:0] + [("XRD2", "XRD5"), ("XRD5", "DCACHE1")]:
            await expect_done(f"deep new parents {d}", mk(s, d, rel=f"{run}/a/b/c/d/e/f/{uuid.uuid4().hex}"), "1M")
            for label, name in (("space", "a b.root"), ("plus", "a+b.root"), ("percent", "a%b.root"),
                                ("hash", "a#b.root"), ("question", "a?b.root"), ("unicode", "dônnée.root")):
                rel = f"{run}/odd-{d}/" + urllib.parse.quote(name)
                await expect_done(f"name with {label} -> {d}", mk(s, d, rel=rel), "1M")

        # 3. many jobs racing to create the same new parents
        for d, s in (("XRD5", "XRD2"), ("DCACHE1", "XRD5")):
            js = [mk(s, d, rel=f"{run}/race-{d}/x/y/{i:03d}") for i in range(40)]
            for j in js:
                j.pop("_rel")
            await bus.submit_many(js)
            miss = await bus.wait([j["transfer_id"] for j in js], 180)
            bad = Counter(err(bus.results[j["transfer_id"]][0]) for j in js
                          if j["transfer_id"] in bus.results and bus.results[j["transfer_id"]][0]["state"] != "DONE")
            check(f"40 jobs race MKCOL -> {d}", not miss and not bad, f"missing={len(miss)} errors={dict(bad)}")

        # 4. existing destination
        for d, s in (("XRD5", "XRD2"), ("DCACHE1", "XRD5")):
            rel = f"{run}/exist-{d}"
            old = os.urandom(4096)
            await asyncio.to_thread(put, d, rel, old)
            r = await expect_fail(f"overwrite=false keeps file {d}", mk(s, d, rel=rel), "EEXIST", left=True, recov=False)
            df = r.get("dst_file") or {}
            check(f"dst_file reported {d}", df.get("size") == 4096 and df.get("checksum_value") == adler(old), json.dumps(df))
            check(f"existing bytes untouched {d}", await asyncio.to_thread(stat, d, rel) == (4096, adler(old)))
            await expect_done(f"overwrite=true replaces file {d}", mk(s, d, rel=rel, overwrite=True), "1M")

        # 5. failures
        for s, d in (("XRD2", "XRD5"), ("DCACHE1", "XRD5"), ("XRD5", "DCACHE1")):
            gone = [(s, url(s, f"{run}/src/nope"), mint(s))]
            for cm in ("both", "target"):
                await expect_fail(f"missing source {s}->{d} checksum={cm}", mk(s, d, srcs=list(gone), checksum_mode=cm), remote_code(d, cm, "ENOENT"))
            await expect_fail(f"wrong catalogue checksum {s}->{d} (source check)", mk(s, d, sums={"adler32": "00000001"}), "EIO", phase="PREPARATION")
            await expect_fail(f"wrong catalogue checksum {s}->{d} (target check)", mk(s, d, sums={"adler32": "00000001"}, checksum_mode="target"), "EIO", phase="FINALIZATION")
            await expect_fail(f"wrong catalogue size {s}->{d}", mk(s, d, size=5, checksum_mode="target"), "EIO", phase="FINALIZATION")
        async def settle(d):
            # dCache blocks the whole client address after 4 auth errors.
            if d.startswith("DCACHE"):
                await asyncio.sleep(25)
        for d, s in (("XRD5", "XRD2"), ("DCACHE1", "XRD5")):
            await settle(d)
            await expect_fail(f"read-only destination token {d}", mk(s, d, dtok=mint(d, RO)), "EACCES", recov=False)
            other = "XRD2" if d != "XRD2" else "XRD5"
            await expect_fail(f"destination token for another host {d}", mk(s, d, dtok=mint(other)), "EACCES", recov=False)
            await settle(d)
            await expect_fail(f"garbage destination token {d}", mk(s, d, dtok="not-a-token"), "EACCES", recov=False)
            await settle(d)
            h, p, sig = mint(d).split(".")
            forged = ".".join((h, p, ("A" if sig[0] != "A" else "B") + sig[1:]))
            await expect_fail(f"forged signature {d}", mk(s, d, dtok=forged), "EACCES", recov=False)
            await settle(d)
            await expect_fail(f"garbage source token -> {d}", mk(s, d, stok="not-a-token", checksum_mode="target"), remote_code(d, "target", "EACCES"))
        await expect_fail("garbage source token DCACHE1->XRD5", mk("DCACHE1", "XRD5", stok="not-a-token", checksum_mode="target"), "EACCES", recov=False)
        await settle("DCACHE1")

        # dCache answers 429 to the whole agent after a few bad tokens.
        # Healthy jobs caught in that window must finish or ask for a retry.
        bad = [mk("XRD5", "DCACHE1", dtok="not-a-token") for _ in range(8)]
        ok = [mk("XRD5", "DCACHE1") for _ in range(8)]
        oks = [j.pop("_rel") for j in ok]
        for j in bad:
            j.pop("_rel")
        await bus.submit_many(bad)
        await bus.wait([j["transfer_id"] for j in bad], 90)
        await bus.submit_many(ok)
        await bus.wait([j["transfer_id"] for j in ok], 120)
        got = Counter((r["state"], err(r)) for j in ok for r in bus.results.get(j["transfer_id"], [{"state": "NO RESULT"}]))
        fine = all(k[0] == "DONE" or k[1].endswith("/True") for k in got)
        check("healthy jobs survive a dCache 429 block", fine, str(dict(got)))
        await settle("DCACHE1")

        # 6. token refresh. A VO-wide cache sits in rta, so each mode uses an RSE and role not refreshed before.
        bus.token_requests.clear()
        bus.token_mode = "reject"
        await expect_fail("expired token, responder rejects", mk("XRD2", "XRD5", dtok=mint("XRD5", RW, -60, True)), "TOKEN_EXPIRED", recov=True)
        bus.token_mode = "short"
        await expect_fail("expired token, reply still short", mk("XRD2", "XRD5", dtok=mint("XRD5", RW, -60, True)), "TOKEN_EXPIRED", recov=True)
        bus.token_mode = "silent"
        t0 = time.time()
        r = await expect_fail("expired token, responder silent", mk("XRD2", "XRD5", dtok=mint("XRD5", RW, -60, True)), "TOKEN_EXPIRED", recov=True)
        check("silent responder gives up after retries", 10 < time.time() - t0 < 25, f"{time.time()-t0:.1f}s")
        bus.token_mode = "ok"
        bus.token_requests.clear()
        js = [mk("XRD2", "XRD5", dtok=mint("XRD5", RW, -60, True), stok=mint("XRD2", RW, -60, True)) for _ in range(30)]
        rels = [j.pop("_rel") for j in js]
        await bus.submit_many(js)
        miss = await bus.wait([j["transfer_id"] for j in js], 120)
        done = sum(bus.results[j["transfer_id"]][0]["state"] == "DONE" for j in js if j["transfer_id"] in bus.results)
        check("30 jobs with expired tokens refresh and finish", done == 30 and not miss, f"done={done} token requests={len(bus.token_requests)}")

        # 7. several sources, push fallback
        gone = ("XRD2", url("XRD2", f"{run}/src/nope"), mint("XRD2"))
        good = ("XRD5", url("XRD5", f"{run}/src/1M"), mint("XRD5"))
        bad_tok = ("XRD2", url("XRD2", f"{run}/src/1M"), "not-a-token")
        r, rel = await go(mk("XRD2", "DCACHE1", srcs=[gone, good]))
        check("second source used when first is missing", r["state"] == "DONE" and r.get("source_url_used") == good[1], f"{r['state']} {err(r)}")
        # By design only a recoverable source error or a missing replica moves on.
        await expect_fail("refused token does not move to the next source", mk("XRD2", "DCACHE1", srcs=[bad_tok, good]), "EACCES", recov=False)

        # 8. cancel
        j = mk("XRD5", "DCACHE1")
        await bus.cancel(j)
        await expect_fail("cancel before pickup", j, None, state="CANCELED")
        for d, s in (("XRD5", "XRD2"), ("DCACHE1", "XRD5"), ("XRD2", "DCACHE1")):
            for delay in (0.05, 0.15, 0.3):
                j = mk(s, d, "100M")
                rel = j.pop("_rel")
                await bus.submit(j)
                await asyncio.sleep(delay)
                await bus.cancel(j)
                await bus.wait([j["transfer_id"]], 60)
                r = (bus.results.get(j["transfer_id"]) or [{"state": "NO RESULT"}])[0]
                await asyncio.sleep(1.5)
                st = await asyncio.to_thread(stat, d, rel)
                good = (r["state"] == "CANCELED" and st is None) or (r["state"] == "DONE" and st == (len(mid), adler(mid)))
                check(f"cancel after {delay}s {s}->{d}", good, f"{r['state']} left={st}")

        # 9. queue semantics
        j = mk("XRD2", "XRD5")
        rel = j.pop("_rel")
        await bus.submit(j)
        await bus.submit(j)
        await bus.wait([j["transfer_id"]], 60)
        await asyncio.sleep(3)
        check("same message id runs once", len(bus.results[j["transfer_id"]]) == 1, f"results={len(bus.results[j['transfer_id']])}")
        old = datetime.now(timezone.utc) - timedelta(hours=2)
        r, rel = await go(mk("XRD2", "XRD5", created=old, expires=3600), 60)
        st = await asyncio.to_thread(stat, "XRD5", rel)
        check("job past expires_at is not copied", r["state"] != "DONE" and st is None, f"{r['state']} {err(r)}")
        await bus.js.publish(f"rta.v1.jobs.normal.{VO}.XRD5", b"{not json", headers={"Nats-Msg-Id": f"{run}-junk"})
        await bus.js.publish(f"rta.v1.jobs.normal.{VO}.XRD5", b'{"v":1}', headers={"Nats-Msg-Id": f"{run}-junk2"})
        await expect_done("valid job after malformed ones", mk("XRD2", "XRD5"), "1M")
        ci = await bus.js.consumer_info("RTA_JOBS", "rta-normal")
        check("malformed jobs leave the queue", ci.num_pending == 0 and ci.num_ack_pending == 0, f"pending={ci.num_pending} ack={ci.num_ack_pending}")
        for lane in ("high", "low"):
            await expect_done(f"lane {lane}", mk("XRD2", "XRD5", lane=lane), "1M")

        # 10. content, not only adler32
        for s, d in PAIRS:
            j = mk(s, d, "100M")
            rel = j["_rel"]
            r, _ = await go(j, 300)
            got = await asyncio.to_thread(sha, d, rel)
            check(f"sha256 of the stored bytes {s}->{d}", got == hashlib.sha256(mid).hexdigest())

        dups = {k: len(v) for k, v in bus.results.items() if len(v) > 1}
        check("no transfer reported twice", not dups, str(dups)[:200])

    bad = [c for c in checks if not c["ok"]]
    print(f"\n{len(checks) - len(bad)}/{len(checks)} passed")
    for c in bad:
        print("  FAIL", c["case"], c["detail"])
    save(a, f"correctness-{run}", {"run": run, "checks": checks})
    return 1 if bad else 0


# ---------------------------------------------------------------- load

class Sampler:
    """Agent and broker use, once a second."""

    def __init__(self):
        self.rows = []
        self.on = False

    async def run(self):
        self.on = True
        last = None
        while self.on:
            try:
                m = await asyncio.to_thread(metrics)
            except OSError:  # rta is restarting
                await asyncio.sleep(1)
                continue
            t = time.time()
            row = {"t": t, "active": m["rta_transfers_active"], "held": m["rta_holding_queue_jobs"],
                   "pending": m["rta_queue_pending"], "rss_mib": m["process_resident_memory_bytes"] / 2**20,
                   "cpu_s": m["process_cpu_seconds_total"], "fds": m["process_open_fds"], "goroutines": m["go_goroutines"],
                   "conns": m["rta_http_conns_open"], "bytes": m["rta_bytes_transferred_total"],
                   "gauge_bps": m["rta_throughput_bytes_per_second"], "lease_lost": m["rta_lease_lost_total"]}
            if last:
                dt = t - last["t"]
                row["cpu"] = (row["cpu_s"] - last["cpu_s"]) / dt
            self.rows.append(row)
            last = row
            await asyncio.sleep(1)

    def peak(self, k):
        return round(max((r.get(k, 0) for r in self.rows), default=0), 3)


def summarize(bus, jobs, size, t0, smp, label):
    rs = [bus.results[j["transfer_id"]] for j in jobs if j["transfer_id"] in bus.results]
    first = [r[0] for r in rs]
    done = [r for r in first if r["state"] == "DONE"]
    dur = [ts(r["finished_at"]) - ts(r["started_at"]) for r in done]
    qw = [ts(r["started_at"]) - ts(r["submitted_at"]) for r in done]
    if done:
        span = max(ts(r["finished_at"]) for r in done) - min(ts(r["started_at"]) for r in done)
    else:
        span = 0
    ev = sorted([(ts(r["started_at"]), 1) for r in done] + [(ts(r["finished_at"]), -1) for r in done])
    cur = top = 0
    for _, d in ev:
        cur += d
        top = max(top, cur)
    pair = defaultdict(list)
    for j in jobs:
        r = bus.results.get(j["transfer_id"])
        if r and r[0]["state"] == "DONE":
            pair[f"{j['sources'][0]['rse']}->{j['destination']['rse']}"].append(ts(r[0]["finished_at"]) - ts(r[0]["started_at"]))
    out = {
        "label": label, "jobs": len(jobs), "size": size, "done": len(done), "failed": len(first) - len(done),
        "missing": len(jobs) - len(first), "duplicates": sum(len(r) > 1 for r in rs),
        "redelivered": sum(r.get("delivery", 1) > 1 for r in first),
        "wrong_bytes": sum(r["bytes"] != size for r in done),
        "errors": dict(Counter(err(r) for r in first if r["state"] != "DONE")),
        "span_s": round(span, 2), "files_per_s": round(len(done) / span, 1) if span else None,
        "gbit_per_s": round(len(done) * size * 8 / span / 1e9, 3) if span else None,
        "peak_concurrent": top,
        "dur_p50_p95_p99_max": [pct(dur, .5), pct(dur, .95), pct(dur, .99), pct(dur, 1)],
        "wait_p50_p95_max": [pct(qw, .5), pct(qw, .95), pct(qw, 1)],
        "by_pair_p50_max": {k: [len(v), pct(v, .5), pct(v, 1)] for k, v in sorted(pair.items())},
        "rta_peak": {k: smp.peak(k) for k in ("rss_mib", "cpu", "fds", "goroutines", "conns", "active", "held", "gauge_bps")},
        "wall_s": round(time.time() - t0, 2),
    }
    print(json.dumps(out), flush=True)
    return out


async def seed(run, size, per_rse=4):
    blobs = [os.urandom(size) for _ in range(per_rse)]
    sums = [adler(b) for b in blobs]
    with ThreadPoolExecutor(4) as ex:
        list(ex.map(lambda x: put(x[0], f"{run}/src/{x[1]}", blobs[x[1]]), [(r, i) for r in RSES for i in range(per_rse)]))
    return sums


def batch(run, label, count, size, sums, pairs, mode="pull", **kw):
    life = 21600
    js = []
    for i in range(count):
        s, d = pairs[i % len(pairs)]
        k = (i // len(pairs)) % len(sums)
        js.append(job(f"{run}-{label}-{i:06d}", [(s, url(s, f"{run}/src/{k}"), mint(s, RW, life))],
                      (d, url(d, f"{run}/{label}/{i % 64:02d}/{i:06d}"), mint(d, RW, life)),
                      size, {"adler32": sums[k]}, copy_mode=mode, **kw))
    return js


async def verify(bus, jobs, sample):
    """Ask the storage, not rta, for size and adler32 of what rta called DONE.

    Every job that is not DONE must have left nothing behind.
    """
    import random
    state = {j["transfer_id"]: bus.results.get(j["transfer_id"], [{"state": "NO RESULT"}])[0]["state"] for j in jobs}
    done = [j for j in jobs if state[j["transfer_id"]] == "DONE"]
    rest = [j for j in jobs if state[j["transfer_id"]] != "DONE"]
    pick = random.sample(done, min(sample, len(done))) + rest

    def one(j):
        rel = j["destination"]["url"].split(f"/rucio/{ROOT}/", 1)[1]
        got = stat(j["destination"]["rse"], rel)
        want = (j["file"]["size"], j["file"]["checksums"]["adler32"]) if state[j["transfer_id"]] == "DONE" else None
        return None if got == want else [j["transfer_id"], state[j["transfer_id"]], str(got)]

    def every():
        with ThreadPoolExecutor(16) as ex:
            return list(ex.map(one, pick))
    bad = [b for b in await asyncio.to_thread(every) if b]
    return {"checked": len(pick), "good": len(pick) - len(bad), "not_done": len(rest), "bad": bad[:10]}


def wipe(rel):
    for r in RSES:
        try:
            delete_tree(r, rel)
        except Exception as e:
            print("clean", r, rel, e, file=sys.stderr)


def delete_tree(rse, rel):
    """Delete only below /rucio/captest, which this harness owns."""
    r = session().request("PROPFIND", url(rse, rel), headers={**auth(rse), "Depth": "1"}, timeout=120)
    if r.status_code == 404:
        return
    r.raise_for_status()
    import xml.etree.ElementTree as ET
    base = urllib.parse.urlparse(url(rse, rel)).path.rstrip("/")
    files, dirs = [], []
    for e in ET.fromstring(r.content).findall("{DAV:}response"):
        p = e.find("{DAV:}href").text
        if "://" in p:
            p = "/" + p.split("/", 3)[3]
        if "#" in p:  # XRootD lists names unescaped, dCache escapes them
            p = urllib.parse.quote(p)
        p = p.rstrip("/")
        if p == base or not p.startswith(f"/rucio/{ROOT}"):
            continue
        sub = p.split(f"/rucio/{ROOT}/", 1)[1]
        (dirs if e.find(".//{DAV:}collection") is not None else files).append(sub)
    with ThreadPoolExecutor(12) as ex:
        list(ex.map(lambda f: session().delete(url(rse, f), headers=auth(rse), timeout=120), files))
    for d in dirs:
        delete_tree(rse, d)
    session().delete(url(rse, rel), headers=auth(rse), timeout=120)


def save(a, name, obj):
    os.makedirs(a.out, exist_ok=True)
    obj["rta"] = subprocess.run(["rta", "--version"], capture_output=True, text=True).stdout.strip()
    p = os.path.join(a.out, name + ".json")
    with open(p, "w") as f:
        json.dump(obj, f, indent=1)
    print("saved", p)


async def load(a, label, steps, size, **kw):
    run = f"{label}{int(time.time())}"
    pairs = [tuple(p.split(">")) for p in a.pairs.split(",")] if a.pairs else PAIRS
    sums = await seed(run, size, a.sources)
    out = []
    async with Bus() as bus:
        for n in steps:
            smp = Sampler()
            task = asyncio.create_task(smp.run())
            await asyncio.sleep(1.2)
            # Built last: created_at is the start of the measured wait.
            js = batch(run, f"n{n}", n, size, sums, pairs, a.mode, overwrite=a.overwrite, **kw)
            t0 = time.time()
            await bus.submit_many(js)
            pub = time.time() - t0
            await bus.wait([j["transfer_id"] for j in js], a.timeout)
            await bus.reread({j["transfer_id"] for j in js})
            smp.on = False
            await task
            o = summarize(bus, js, size, t0, smp, f"{label} n={n}")
            o["publish_s"] = round(pub, 2)
            o["verified"] = await verify(bus, js, a.verify)
            print("   verified on storage", o["verified"], flush=True)
            o["samples"] = smp.rows
            out.append(o)
            await asyncio.to_thread(wipe, f"{run}/n{n}")
    await asyncio.to_thread(wipe, run)
    save(a, run, {"run": run, "args": vars(a) | {"fn": None}, "steps": out})
    return 0


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--out", default="results")
    sub = p.add_subparsers(dest="cmd", required=True)
    sub.add_parser("correctness")
    sub.add_parser("clean")
    for name in ("ladder", "smallfiles", "hold"):
        s = sub.add_parser(name)
        s.add_argument("--mode", default="pull")
        s.add_argument("--pairs", default="", help="XRD2>XRD5,XRD5>DCACHE1")
        s.add_argument("--timeout", type=int, default=900)
        s.add_argument("--verify", type=int, default=200)
        s.add_argument("--sources", type=int, default=4)
        s.add_argument("--overwrite", action="store_true", help="as Rucio sends by default")
        if name == "ladder":
            s.add_argument("--mib", type=int, default=16)
            s.add_argument("--steps", default="10,50,100,200")
        else:
            s.add_argument("--count", type=int, default=5000 if name == "smallfiles" else 500)
            s.add_argument("--kib" if name == "smallfiles" else "--mib", type=int, default=64)
    a = p.parse_args()
    if a.cmd == "correctness":
        return asyncio.run(correctness(a))
    if a.cmd == "clean":
        for r in RSES:
            delete_tree(r, "")
        return 0
    if a.cmd == "ladder":
        return asyncio.run(load(a, "lad", [int(x) for x in a.steps.split(",")], a.mib << 20))
    if a.cmd == "smallfiles":
        return asyncio.run(load(a, "sml", [a.count], a.kib << 10))
    return asyncio.run(load(a, "hold", [a.count], a.mib << 20, timeout_s=7200, expires=14400))


if __name__ == "__main__":
    sys.exit(main())
