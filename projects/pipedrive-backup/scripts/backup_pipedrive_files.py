"""One-off, read-only copy of Pipedrive mail text and attachment contents into the private storage bucket
'Pipedrive Backup'. Object keys: mail/{message_id}.json = the mail message API answer, bytes as received;
files/{file_id} = the file bytes as received (its name stays in the 'file' row of the table).

Dry run by default: reads the table only, prints counts, calls nothing.
  python scripts\\backup_pipedrive_files.py --what mail|files [--limit N]
  python scripts\\backup_pipedrive_files.py --what files --rehearse --limit 5   # real calls, objects under
        _rehearsal/ deleted at the end, bookkeeping rows in one transaction rolled back; pass 2 must call nothing
  python scripts\\backup_pipedrive_files.py --what files --apply                # live: needs the owner's yes
  python scripts\\backup_pipedrive_files.py --self-test                         # offline

Order (owner 2026-11-26): mail newest add_time first. Files: 1 no mail message and not embedded, 2 mail
attachments not embedded, 3 embedded images (inline_flag true), 4 files of a refused mail message last (owner
2026-12-06); each newest add_time first.
Files Pipedrive holds only as a link (remote_location not 's3', no size) are counted and not downloaded.
--limit cuts the ordered list before already-stored ids are skipped (as in the records loader).

Bookkeeping rows in migration.pipedrive_backup (data = key, bytes, sha256, status, ...):
  _stored:mail_body / _stored:file_content, id = Pipedrive id   uploaded and checked; never fetched again
  _gone:mail_body   / _gone:file_content,   id = Pipedrive id   Pipedrive answered 403/404/410; never retried
Upload first, then the row, committed per item: a crash in between costs one re-download of one item.
Exit 0 done, 1 some items failed (retried next run), 2 clean stop (allowance floor, storage cap, storage
down), 3 database error. Console and log get ids and counts only.
"""
import argparse
import hashlib
import hmac
import json
import random
import sys
import time
from datetime import datetime, timezone
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from urllib.parse import parse_qsl, quote, urljoin, urlsplit

import psycopg
import requests
from psycopg.types.json import Jsonb

sys.path.insert(0, str(Path(__file__).resolve().parent))
from backup_pipedrive import CFG, STATS, TABLE, Fail, Stop, get_required, ids_of, log, wait_secs  # noqa: E402

BUCKET = "Pipedrive Backup"
CAP = 95 * 1000 ** 3              # stop before stored bytes pass 95 GB (allowance 100 GB)
GONE = (403, 404, 410)
MAIL_LISTS = ["deal_mail_messages", "person_mail_messages", "organization_mail_messages", "mail_thread_messages"]
INSERT = f"insert into {TABLE} (object_type, pipedrive_id, data) values (%s, %s, %s) on conflict do nothing"
S3 = {}                           # endpoint, key_id, secret, region, session
BARE = requests.Session()         # for redirect hops off the Pipedrive host: never carries the token


# ---------- storage (S3 API, SigV4 with the standard library) ----------

def sign(method, url, headers, payload_hash, key_id, secret, region, now):
    """Return headers plus x-amz-date, x-amz-content-sha256, Authorization. Every header passed is signed.
    The URL path must already be percent-encoded exactly as sent."""
    u = urlsplit(url)
    amz = now.strftime("%Y%m%dT%H%M%SZ")
    h = {k.lower(): str(v).strip() for k, v in headers.items()}
    h.update({"host": u.netloc, "x-amz-date": amz, "x-amz-content-sha256": payload_hash})
    names = sorted(h)
    q = "&".join(f"{quote(k, safe='-_.~')}={quote(v, safe='-_.~')}"
                 for k, v in sorted(parse_qsl(u.query, keep_blank_values=True)))
    creq = "\n".join([method, u.path or "/", q, "".join(f"{n}:{h[n]}\n" for n in names), ";".join(names),
                      payload_hash])
    scope = f"{amz[:8]}/{region}/s3/aws4_request"
    sts = "\n".join(["AWS4-HMAC-SHA256", amz, scope, hashlib.sha256(creq.encode()).hexdigest()])
    k = ("AWS4" + secret).encode()
    for part in (amz[:8], region, "s3", "aws4_request"):
        k = hmac.new(k, part.encode(), hashlib.sha256).digest()
    sig = hmac.new(k, sts.encode(), hashlib.sha256).hexdigest()
    h["authorization"] = f"AWS4-HMAC-SHA256 Credential={key_id}/{scope}, SignedHeaders={';'.join(names)}, Signature={sig}"
    del h["host"]
    return h


def s3(method, key="", body=b"", query="", headers=None):
    """One signed request to the bucket; retries network and 5xx; a storage that stays down is a Stop
    (going on would spend Pipedrive allowance on downloads that cannot be kept)."""
    url = f"{S3['endpoint']}/{quote(BUCKET, safe='')}/{quote(key)}" + (f"?{query}" if query else "")
    for attempt in range(6):
        h = sign(method, url, headers or {}, hashlib.sha256(body).hexdigest(), S3["key_id"], S3["secret"],
                 S3["region"], datetime.now(timezone.utc))
        try:
            r = S3["session"].request(method, url, data=body or None, headers=h, timeout=300)
        except requests.RequestException as exc:
            err = type(exc).__name__
        else:
            if r.status_code < 500:
                return r
            err = f"HTTP {r.status_code}"
        time.sleep(3 + 5 * attempt)
    raise Stop(f"storage {method} failed after retries ({err})")


def put_object(key, body, ctype):
    """Upload and check: 2xx, and the ETag is the body's MD5 or a HEAD reports the same length."""
    r = s3("PUT", key, body, headers={"content-type": ctype})
    if not 200 <= r.status_code < 300:
        raise Stop(f"storage refused an upload: HTTP {r.status_code}")
    if r.headers.get("etag", "").strip('"') == hashlib.md5(body).hexdigest():
        return True
    h = s3("HEAD", key)
    return h.status_code == 200 and h.headers.get("content-length") == str(len(body))


# ---------- Pipedrive ----------

def pd_get(url, params=None):
    """GET following redirects by hand so the token goes only to the Pipedrive host. Returns the last answer.
    The allowance header comes on the Pipedrive hop(s); the lowest value seen is kept. Retries 429/5xx/network
    like the records loader; stops under the floor."""
    if STATS["remaining"] is not None and STATS["remaining"] < CFG["floor"]:
        raise Stop(f"daily token budget {STATS['remaining']} is under the floor {CFG['floor']}")
    for attempt in range(8):
        hops, u, p = [], url, params
        try:
            for _ in range(6):
                own = urlsplit(u).hostname == CFG["host"]
                r = (CFG["session"] if own else BARE).get(u, params=p, timeout=300, allow_redirects=False)
                hops.append(r)
                if r.status_code not in (301, 302, 303, 307, 308) or "location" not in r.headers:
                    break
                u, p = urljoin(u, r.headers["location"]), None
        except requests.RequestException as exc:
            if attempt < 5:
                time.sleep(3 + 5 * attempt)
                continue
            raise Stop(f"network error: {type(exc).__name__}") from None
        STATS["calls"] += 1
        rem = [int(h.headers["x-daily-ratelimit-token-remaining"]) for h in hops
               if "x-daily-ratelimit-token-remaining" in h.headers]
        if rem:
            STATS["remaining"] = min(rem)
        if r.status_code == 429 and wait_secs(r.headers, attempt) > 600:     # daily allowance spent
            raise Stop(f"HTTP 429 daily budget exhausted, under the floor (retry after {r.headers.get('retry-after')}s)")
        if r.status_code == 429 or r.status_code >= 500:
            if STATS["remaining"] is not None and STATS["remaining"] < CFG["floor"]:
                raise Stop(f"HTTP {r.status_code}, daily budget {STATS['remaining']} under the floor")
            if attempt < 7:
                # jitter: 40 workers refused together must not all come back in the same instant
                time.sleep(min(max(wait_secs(r.headers, attempt), 0), 120) + 1 + random.random() * 4)
                continue
        if r.status_code == 429:
            raise Stop("HTTP 429 after every retry, treated as under the floor")
        if r.status_code == 401:
            raise Stop("Pipedrive answered 401: token refused")
        return r


def is_gone(r):
    """Permanent refusal: 403/404/410 answered by the Pipedrive host itself with a Pipedrive JSON error
    ("success": false). Another host (storage hop) or a non-JSON body (e.g. a Cloudflare page) is not."""
    if r.status_code not in GONE or urlsplit(r.url).hostname != CFG["host"]:
        return False
    try:
        return json.loads(r.content).get("success") is False
    except (ValueError, AttributeError):
        return False


def download(what, pid):
    """(status, bytes, gone). For mail, a 200 must be a success answer for that same message, else Fail."""
    if what == "mail":
        r = pd_get(f"{CFG['base']}/v1/mailbox/mailMessages/{pid}", {"include_body": 1})
        if r.status_code == 200:
            try:
                j = json.loads(r.content)
                ok = j.get("success") is True and str(j["data"]["id"]) == pid
            except (ValueError, KeyError, TypeError):
                ok = False
            if not ok:
                raise Fail("200 that is not this message", 200)
    else:
        r = pd_get(f"{CFG['base']}/v1/files/{pid}/download")
    if r.status_code != 200:
        log(f"  {what} {pid}: HTTP {r.status_code} from {'the Pipedrive host' if urlsplit(r.url).hostname == CFG['host'] else 'another host'}")
    return r.status_code, r.content, is_gone(r)


# ---------- what to copy ----------

def pick_mail(typ, obj, eid, eat, did, dat):
    """(id, add_time) of one mail list element, or None. Two shapes: {object:'mailMessage', data:{id..}}
    (deal/person/organization lists) and a bare message {id..}."""
    if typ != "object":
        return None
    if obj == "mailMessage" and did is not None:
        return str(did), dat or ""
    if eid is not None and obj is None:
        return str(eid), eat or ""
    return None


def merge_mail(list_rows, file_rows):
    """list_rows: (list type, element columns...); file_rows: (mail_message_id, newest add_time of its files).
    -> ([(id, add_time, None, 'mail')] newest first, one entry per id; per-list counts, unrecognised, file-only)."""
    best, per, bad = {}, {}, 0
    for t, *rest in list_rows:
        m = pick_mail(*rest)
        if m is None:
            bad += 1
            continue
        per[t] = per.get(t, 0) + 1
        best[m[0]] = max(best.get(m[0], ""), m[1])
    from_lists = set(best)
    for i, at in file_rows:
        best[str(i)] = max(best.get(str(i), ""), at or "")
    items = sorted(((i, at, None, "mail") for i, at in best.items()), key=lambda x: (x[1], int(x[0])), reverse=True)
    return items, per, bad, len(set(best) - from_lists)


def mail_items(conn):
    """Ids from the mail lists plus every mail_message_id on a file row; counts logged."""
    with conn.cursor() as cur:
        cur.execute(f"""select t.object_type, jsonb_typeof(e), e->>'object', e->>'id', e->>'add_time',
                               e->'data'->>'id', e->'data'->>'add_time'
                        from {TABLE} t, jsonb_array_elements(case jsonb_typeof(t.data) when 'array' then t.data
                                                             else jsonb_build_array(t.data) end) e
                        where t.object_type = any(%s)""", (MAIL_LISTS,))
        list_rows = cur.fetchall()
        cur.execute(f"""select data->>'mail_message_id', max(data->>'add_time') from {TABLE}
                        where object_type = 'file' and data->>'mail_message_id' is not null group by 1""")
        file_rows = cur.fetchall()
    items, per, bad, file_only = merge_mail(list_rows, file_rows)
    log(f"mail list elements per list: {per or 'none'}; unrecognised elements {bad}; "
        f"ids from lists {len(items) - file_only}, from file rows only {file_only}, distinct total {len(items)} "
        f"(file rows name {len(file_rows)} distinct ids)")
    STATS["unrecognised"] = bad
    return items


def file_group(has_mail, inline, loc, refused=False):
    """1 plain attachment, 2 mail attachment, 3 embedded image, 4 file of a mail message Pipedrive refused
    (owner 2026-12-06: last, these were gone 8,706 times of 8,707); None = held only as a link."""
    if loc != "s3":
        return None
    return 4 if refused else 3 if inline else 2 if has_mail else 1


def order_files(rows):
    """rows: (id, add_time, size, has_mail, inline, loc, refused) -> ([(id, add_time, size, group)] in ruled order, links)."""
    out, links = [], 0
    for i, at, size, has_mail, inline, loc, refused in rows:
        g = file_group(has_mail, inline, loc, refused)
        if g is None:
            links += 1
        else:
            out.append((i, at or "", size, g))
    out.sort(key=lambda x: (-x[3], x[1], int(x[0])), reverse=True)    # group ascending, newest first
    return out, links


def file_items(conn):
    with conn.cursor() as cur:
        cur.execute(f"""select pipedrive_id, data->>'add_time', (data->>'file_size')::bigint,
                               data->>'mail_message_id' is not null, (data->>'inline_flag')::boolean,
                               data->>'remote_location',
                               data->>'mail_message_id' in (select pipedrive_id::text from {TABLE}
                                                            where object_type = '_gone:mail_body')
                        from {TABLE} where object_type = 'file'""")
        items, links = order_files(cur.fetchall())
    log(f"files held only as a link (not downloaded): {links}")
    return items


def stored_bytes(conn):
    with conn.cursor() as cur:
        cur.execute(f"select coalesce(sum((data->>'bytes')::bigint), 0) from {TABLE} where object_type like '\\_stored:%'")
        return int(cur.fetchone()[0])


# ---------- the run ----------

def run(conn, what, items, limit, write, commit, prefix, written, workers=1):
    """One pass. Returns how many items were attempted (0 on a pass where everything is already done)."""
    kind = "mail_body" if what == "mail" else "file_content"
    done = ids_of(conn, ["_stored:" + kind, "_gone:" + kind])
    total = stored_bytes(conn)
    todo = [it for it in (items[:limit] if limit else items) if it[0] not in done]
    groups = sorted({it[3] for it in items})
    for g in groups:
        gi = [it for it in items if it[3] == g]
        left = [it for it in gi if it[0] not in done]
        log(f"group {g}: listed {len(gi)}, already done {len(gi) - len(left)}, to do {len(left)}, "
            f"listed bytes to do {sum(it[2] or 0 for it in left)}")
    log(f"this pass: {len(todo)} items; bytes already stored {total}")
    if not write:
        return len(todo)
    n = {"stored": 0, "gone": 0, "failed": 0}

    pending = []

    def book(otype, pid, data):
        pending.append((otype, pid, Jsonb(data)))

    def flush():                       # one database round trip per batch, not two per item
        if pending:
            with conn.cursor() as cur:
                cur.executemany(INSERT, pending)
            pending.clear()
        if commit:
            conn.commit()

    def fetch(it):
        """Network half of one item, run on a worker thread: download, upload, describe. No database."""
        pid, _at, size, _g = it
        try:
            status, body, gone = download(what, pid)
        except Fail as f:
            return {"fail": str(f)}
        if gone or status != 200:
            return {"gone": gone, "status": status}
        key = prefix + (f"mail/{pid}.json" if what == "mail" else f"files/{pid}")
        ok = put_object(key, body, "application/json" if what == "mail" else "application/octet-stream")
        written.append(key)
        data = {"key": key, "bytes": len(body), "sha256": hashlib.sha256(body).hexdigest(), "status": status}
        if what == "files":
            data["listed_size"] = size
            data["size_matches"] = size == len(body)
        else:
            data["has_body"] = "body" in (json.loads(body).get("data") or {})
        return {"ok": ok, "data": data}

    # ponytail: the storage cap is checked per batch on listed sizes, so stored bytes can pass it by one
    # batch of unlisted sizes (cap 95 GB, allowance 100 GB); check per item again if that margin shrinks.
    step, k = max(workers * 2, 1), 0
    with ThreadPoolExecutor(max_workers=workers) as pool:
        for i in range(0, len(todo), step):
            batch = todo[i:i + step]
            if total + sum(it[2] or 0 for it in batch) > CAP:
                raise Stop(f"storage would pass {CAP // 1000 ** 3} GB ({total} bytes stored)")
            # results come back in list order; a Stop raised on a worker surfaces here after the items before it
            results = pool.map(fetch, batch)
            for pid, _at, size, g in batch:
                try:
                    res = next(results)
                except BaseException:
                    flush()            # keep what the batch finished before a Stop
                    raise
                k += 1
                if "fail" in res or (not res.get("gone") and "status" in res) or res.get("ok") is False:
                    n["failed"] += 1
                    STATS["failed"] += 1
                    why = res.get("fail") or (f"HTTP {res['status']}" if "status" in res
                                              else "stored object does not match what was sent")
                    log(f"  FAILED {what} {pid}: {why}")
                elif res.get("gone"):
                    book("_gone:" + kind, pid, {"status": res["status"]})
                    n["gone"] += 1
                    log(f"  gone {what} {pid}: HTTP {res['status']}")
                else:
                    data = res["data"]
                    if what == "files" and size is not None and size != data["bytes"]:
                        log(f"  note: file {pid} is {data['bytes']} bytes, listed {size}")
                    book("_stored:" + kind, pid, data)
                    total += data["bytes"]
                    n["stored"] += 1
                if k % 100 == 0:
                    log(f"  {k}/{len(todo)} last id {pid} group {g}, {n}, calls {STATS['calls']}, budget {STATS['remaining']}")
            flush()
    log(f"pass done: {n}, calls {STATS['calls']}, budget {STATS['remaining']}, bytes stored {total}")
    return len(todo)


def self_test():
    # SigV4: AWS S3 documentation example "GET Object" (examplebucket, /test.txt, Range bytes=0-9)
    h = sign("GET", "https://examplebucket.s3.amazonaws.com/test.txt", {"Range": "bytes=0-9"},
             "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855", "AKIAIOSFODNN7EXAMPLE",
             "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY", "us-east-1", datetime(2013, 5, 24, tzinfo=timezone.utc))
    assert h["authorization"].endswith(
        "SignedHeaders=host;range;x-amz-content-sha256;x-amz-date,"
        " Signature=f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41"), h["authorization"]
    # AWS example "GET Bucket (List Objects)": query string signed sorted and encoded
    h = sign("GET", "https://examplebucket.s3.amazonaws.com/?max-keys=2&prefix=J", {},
             "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855", "AKIAIOSFODNN7EXAMPLE",
             "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY", "us-east-1", datetime(2013, 5, 24, tzinfo=timezone.utc))
    assert h["authorization"].endswith("Signature=34b48302e7b5fa45bde8084f4b7868a86f0a534bc59db6670ed5711ef69dc6f7"), \
        h["authorization"]

    # order: group 1, 2, 3, 4; newest first inside; links left out; inline wins over "no mail message";
    # a file of a refused mail message goes last whatever else it is
    rows = [("1", "2020-01-01 00:00:00", 5, False, False, "s3", None), ("2", "2026-01-01 00:00:00", 5, True, True, "s3", False),
            ("3", "2025-01-01 00:00:00", 5, True, False, "s3", False), ("4", "2026-06-01 00:00:00", 5, False, False, "s3", None),
            ("5", "2024-01-01 00:00:00", None, False, True, "url", None), ("6", "2021-01-01 00:00:00", 5, False, True, "s3", None),
            ("7", "2026-01-01 00:00:00", 5, True, True, "s3", False), ("8", "2026-11-01 00:00:00", 5, True, False, "s3", True),
            ("9", "2026-12-01 00:00:00", 5, True, True, "s3", True)]
    items, links = order_files(rows)
    assert [i[0] for i in items] == ["4", "1", "3", "7", "2", "6", "9", "8"] and links == 1, items
    # mail id extraction from both shapes; junk is unrecognised
    assert pick_mail("object", "mailMessage", None, None, "11", "2026-01-01") == ("11", "2026-01-01")
    assert pick_mail("object", None, "12", "2025-01-01", None, None) == ("12", "2025-01-01")
    assert pick_mail("object", "mailMessage", None, None, None, None) is None
    assert pick_mail("string", None, None, None, None, None) is None
    # mail selection = list ids + mail_message_id on file rows; one entry per id, newest add_time kept
    items, per, bad, file_only = merge_mail(
        [("deal_mail_messages", "object", "mailMessage", None, None, "1", "2026-01-01"),
         ("deal_mail_messages", "string", None, None, None, None, None)],
        [("1", "2026-05-01"), ("2", "2025-01-01"), ("3", None)])
    assert [i[:2] for i in items] == [("1", "2026-05-01"), ("2", "2025-01-01"), ("3", "")], items
    assert per == {"deal_mail_messages": 1} and bad == 1 and file_only == 2

    # gone only for a Pipedrive-host JSON error with 403/404/410
    class R:
        def __init__(s, code, url, body): s.status_code, s.url, s.content = code, url, body
    CFG["host"] = "pd.example"
    err = b'{"success":false,"error":"Route not found"}'
    assert is_gone(R(404, "https://pd.example/api/v1/files/1/download", err))
    assert is_gone(R(410, "https://pd.example/x", err)) and is_gone(R(403, "https://pd.example/x", err))
    assert not is_gone(R(404, "https://bucket.s3.amazonaws.com/k", err))           # storage hop
    assert not is_gone(R(403, "https://pd.example/x", b"<html>Cloudflare</html>"))  # not JSON
    assert not is_gone(R(404, "https://pd.example/x", b'{"success":true}'))
    assert not is_gone(R(500, "https://pd.example/x", err)) and not is_gone(R(404, "https://pd.example/x", b"[1]"))

    # run(): stored / gone / failed / mismatch; floor; a second pass calls nothing
    global download, put_object, ids_of, stored_bytes
    saved = download, put_object, ids_of, stored_bytes
    table, calls = {}, []

    class Cur:
        def __enter__(s): return s
        def __exit__(s, *a): return False
        def execute(s, sql, p): table.setdefault((p[0], p[1]), p[2].obj)
        def executemany(s, sql, ps): [s.execute(sql, p) for p in ps]

    class Conn:
        def cursor(s): return Cur()
        def commit(s): pass

    answers = {"a": (200, b"abc", False), "b": (404, b"{}", True), "c": (500, b"", False), "d": (200, b"xyz", False),
               "e": (200, b"q", False), "g": (404, b"<html>", False)}       # g: a 404 that is not gone: failed

    def fake_dl(what, pid):
        calls.append(pid)
        if pid == "f":
            raise Fail("bad", 200)
        return answers[pid]
    download = fake_dl
    put_object = lambda key, body, ctype: not key.endswith("/d")       # noqa: E731  d: stored copy differs
    ids_of = lambda conn, types: {i for (t, i) in table if t in types}  # noqa: E731
    stored_bytes = lambda conn: sum(d.get("bytes", 0) for (t, _), d in table.items() if t.startswith("_stored:"))  # noqa: E731,E501
    try:
        its = [(p, "", 3, 1) for p in "abcdefg"]
        STATS["failed"], w = 0, []
        run(Conn(), "files", its, None, True, True, "_rehearsal/", w)
        assert set(table) == {("_stored:file_content", "a"), ("_gone:file_content", "b"),
                              ("_stored:file_content", "e")}, table
        assert table[("_stored:file_content", "a")]["sha256"] == hashlib.sha256(b"abc").hexdigest()
        assert table[("_stored:file_content", "a")]["key"] == "_rehearsal/files/a"
        assert STATS["failed"] == 4 and w == ["_rehearsal/files/a", "_rehearsal/files/d", "_rehearsal/files/e"]
        calls.clear()
        run(Conn(), "files", its[:2], None, True, True, "", [])          # a, b done: nothing fetched
        assert calls == []
        try:                                                             # storage cap
            run(Conn(), "files", [("z", "", CAP, 1)], None, True, True, "", [])
            raise AssertionError("cap not enforced")
        except Stop:
            pass
    finally:
        download, put_object, ids_of, stored_bytes = saved
    class R429:
        status_code, headers = 429, {"retry-after": "23618"}
    CFG["host"], STATS["remaining"] = "x", None
    CFG["session"] = type("S", (), {"get": lambda s, *a, **k: R429()})()
    try:                                                                 # spent daily allowance: clean stop
        pd_get("https://x/y")
        raise AssertionError("429 daily not a stop")
    except Stop as e:
        assert "under the floor" in str(e)
    R429.headers = {}                                                    # short 429 that never clears: stop
    sleep, time.sleep = time.sleep, lambda s: None
    try:
        pd_get("https://x/y")
        raise AssertionError("endless 429 not a stop")
    except Stop as e:
        assert "under the floor" in str(e)
    finally:
        time.sleep = sleep
    STATS["remaining"], CFG["floor"] = 5, 10
    try:
        pd_get("https://x/y")
        raise AssertionError("floor not enforced")
    except Stop as e:
        assert "under the floor" in str(e)
    print("self-test passed")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--what", choices=["mail", "files"])
    ap.add_argument("--apply", action="store_true", help="download, upload, write bookkeeping rows (live)")
    ap.add_argument("--rehearse", action="store_true", help="real calls under _rehearsal/, rolled back, deleted")
    ap.add_argument("--limit", type=int, help="cap the ordered list to its first N items")
    ap.add_argument("--floor", type=int, default=CFG["floor"])
    ap.add_argument("--workers", type=int, default=1, help="items downloaded and uploaded at once")
    ap.add_argument("--self-test", action="store_true")
    args = ap.parse_args()
    if args.self_test:
        return self_test()
    if not args.what:
        sys.exit("--what mail|files is required")
    if args.apply and args.rehearse:
        sys.exit("--apply and --rehearse are exclusive")
    if args.rehearse and not args.limit:
        sys.exit("--rehearse needs --limit")
    CFG["floor"] = args.floor
    write = args.apply or args.rehearse
    if write:
        host = get_required("PIPEDRIVE_DOMAIN").strip().rstrip("/").replace("https://", "").replace("http://", "")
        CFG["host"] = host if "." in host else host + ".pipedrive.com"
        CFG["base"] = f"https://{CFG['host']}/api"
        CFG["session"] = requests.Session()
        CFG["session"].headers["x-api-token"] = get_required("PIPEDRIVE_API_TOKEN")   # header, never the URL
        S3.update(endpoint=get_required("SUPABASE_S3_ENDPOINT").rstrip("/"),
                  key_id=get_required("SUPABASE_S3_ACCESS_KEY_ID"),
                  secret=get_required("SUPABASE_S3_SECRET_ACCESS_KEY"),
                  region=get_required("SUPABASE_S3_REGION"), session=requests.Session())
        for ses in (CFG["session"], S3["session"], BARE):       # one kept connection per worker
            ses.mount("https://", requests.adapters.HTTPAdapter(pool_maxsize=max(args.workers, 10)))
    logs = Path(__file__).resolve().parents[1] / "logs"
    logs.mkdir(exist_ok=True)
    CFG["log"] = open(logs / f"files_{args.what}_{datetime.now():%Y%m%d_%H%M%S}.log", "w", encoding="utf-8")
    mode = "APPLY" if args.apply else "REHEARSE (rolled back, objects deleted)" if args.rehearse else "DRY RUN"
    conn = psycopg.connect(get_required("SUPABASE_DB_URL_RW" if write else "SUPABASE_DB_URL"))
    code, written = 0, []
    prefix = "_rehearsal/" if args.rehearse else ""
    try:
        log(f"{mode}; what={args.what} limit={args.limit} floor={args.floor}")
        items = mail_items(conn) if args.what == "mail" else file_items(conn)
        for p in range(2 if args.rehearse else 1):
            if args.rehearse:
                log(f"-- rehearsal pass {p + 1} (pass 2 must attempt 0 items)")
            run(conn, args.what, items, args.limit, write, args.apply, prefix, written, args.workers)
    except Stop as exc:
        log(f"STOPPED: {exc}. Stored work is kept; re-run the same command to resume.")
        code = 2
    except psycopg.Error as exc:                  # never print the message: it can echo row data
        log(f"STOPPED: database error {type(exc).__name__}. Stored work is kept; re-run to resume.")
        code = 3
    finally:
        if not args.apply:
            conn.rollback()
        if args.rehearse:
            bad = [k for k in written if s3("DELETE", k).status_code not in (200, 204)]
            log(f"rehearsal objects written {len(written)}, delete refused {len(bad)}")
            code = code or (1 if bad else 0)
        if STATS["failed"] or STATS.get("unrecognised"):
            log(f"INCOMPLETE: {STATS['failed']} items failed, {STATS.get('unrecognised', 0)} mail list elements "
                "unrecognised (a re-run retries failed items)")
            code = code or 1
        log(f"calls {STATS['calls']}, daily token budget left {STATS['remaining']}")
        conn.close()
    sys.exit(code)


if __name__ == "__main__":
    main()
