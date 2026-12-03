"""One-off, read-only copy of Pipedrive into migration.pipedrive_backup (one row per API record, untouched).

Dry run by default: reads Pipedrive, prints per-type counts, writes nothing.
  python scripts\\backup_pipedrive.py [--only a,b] [--skip c,d] [--limit 20]
  python scripts\\backup_pipedrive.py --rehearse --limit 20   # write path twice in ONE transaction, rolled back
  python scripts\\backup_pipedrive.py --apply                 # live: needs the owner's yes named to the command
  python scripts\\backup_pipedrive.py --self-test             # offline

Markers (rows with data {} that are not Pipedrive records - leave them out of any count check):
  _done:<per-parent type>, id = parent   the parent's list was read and is empty
  _gone:<per-parent type>, id = parent   the parent answered 404/410 on its first page (deleted since listed)
  _done:<top-level label>, id = 'list'   that whole list was read without --limit and every row stored;
                                         a re-run skips it and takes parent ids from the table
A per-parent list is one row per parent; a re-run skips every parent that has its row or a marker.
Markers commit with the rows of their batch. A parent that fails (persistent 400/402/403/5xx, a broken later
page) gets no row and no marker, so the next run retries it; the run continues and exits 1 with the count.
Console and log get counts and ids only - never field values.
"""
import argparse
import re
import sys
import time
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path

import psycopg
import requests
from psycopg.types.json import Jsonb

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "lib"))
from load_env import get_required  # noqa: E402

TABLE = "migration.pipedrive_backup"
SIZE_CAP = float("inf")           # 7 GB stop lifted (owner 2026-11-25, SETTLED); size is still measured and logged
BATCH = 500                       # rows per commit
INSERT = f"insert into {TABLE} (object_type, pipedrive_id, data) values (%s, %s, %s) on conflict do nothing"

DEAL_INC = ("next_activity_id,last_activity_id,first_won_time,products_count,files_count,notes_count,"
            "followers_count,email_messages_count,activities_count,done_activities_count,undone_activities_count,"
            "participants_count,last_incoming_mail_time,last_outgoing_mail_time,smart_bcc_email,source_lead_id")
PARTY_INC = ("next_activity_id,last_activity_id,open_deals_count,related_open_deals_count,closed_deals_count,"
             "related_closed_deals_count,email_messages_count,activities_count,done_activities_count,"
             "undone_activities_count,files_count,notes_count,followers_count,won_deals_count,related_won_deals_count,"
             "lost_deals_count,related_lost_deals_count,smart_bcc_email")
PERSON_INC = PARTY_INC + ",participant_open_deals_count,participant_closed_deals_count,last_incoming_mail_time," \
                         "last_outgoing_mail_time,marketing_status,doi_status"
ORG_INC = PARTY_INC + ",people_count"
FIELD_INC = "ui_visibility,important_fields,required_fields"
P500 = {"limit": 500}

# Top-level lists: (label, object_type, path, params, id key). Several labels may feed one object_type.
# id key None = the endpoint returns one object, stored as one row with id 'token_user'.
TOP = [
    ("deal", "deal", "v2/deals", {**P500, "include_fields": DEAL_INC}, "id"),
    ("deal_archived", "deal", "v2/deals/archived", {**P500, "include_fields": DEAL_INC}, "id"),
    ("deal_deleted", "deal", "v2/deals", {**P500, "status": "deleted", "include_fields": DEAL_INC}, "id"),
    ("person", "person", "v2/persons", {**P500, "include_fields": PERSON_INC}, "id"),
    ("organization", "organization", "v2/organizations", {**P500, "include_fields": ORG_INC}, "id"),
    ("activity", "activity", "v2/activities", {**P500, "include_fields": "attendees"}, "id"),
    ("product", "product", "v2/products", P500, "id"),
    ("pipeline", "pipeline", "v2/pipelines", P500, "id"),
    ("stage", "stage", "v2/stages", P500, "id"),
    ("note", "note", "v1/notes", P500, "id"),
    ("lead", "lead", "v1/leads", P500, "id"),
    ("lead_archived", "lead", "v1/leads/archived", P500, "id"),
    ("file", "file", "v1/files", {"limit": 100}, "id"),            # v1/files caps pages at 100
    ("filter_ids", "filter_ids", "v1/filters", {}, "id"),          # ids only (no conditions); ignores start
    ("user", "user", "v1/users", {}, "id"),
    ("user_settings", "user_settings", "v1/userSettings", {}, None),
    ("role", "role", "v1/roles", P500, "id"),
    ("permission_set", "permission_set", "v1/permissionSets", {}, "id"),
    ("activity_type", "activity_type", "v1/activityTypes", {}, "id"),
    ("lead_label", "lead_label", "v1/leadLabels", {}, "id"),
    ("lead_source", "lead_source", "v1/leadSources", {}, "name"),  # no id; the name is a fixed system label
    ("currency", "currency", "v1/currencies", {}, "id"),
    ("goal_active", "goal", "v1/goals/find", {"is_active": "true"}, "id"),
    ("goal_inactive", "goal", "v1/goals/find", {"is_active": "false"}, "id"),
    ("webhook", "webhook", "v1/webhooks", {}, "id"),
    ("mail_thread_inbox", "mail_thread", "v1/mailbox/mailThreads", {**P500, "folder": "inbox"}, "id"),
    ("mail_thread_drafts", "mail_thread", "v1/mailbox/mailThreads", {**P500, "folder": "drafts"}, "id"),
    ("mail_thread_sent", "mail_thread", "v1/mailbox/mailThreads", {**P500, "folder": "sent"}, "id"),
    ("mail_thread_archive", "mail_thread", "v1/mailbox/mailThreads", {**P500, "folder": "archive"}, "id"),
    ("deal_field", "deal_field", "v2/dealFields", {**P500, "include_fields": FIELD_INC}, "field_code"),
    ("person_field", "person_field", "v2/personFields", {**P500, "include_fields": FIELD_INC}, "field_code"),
    ("organization_field", "organization_field", "v2/organizationFields", {**P500, "include_fields": FIELD_INC},
     "field_code"),
    ("product_field", "product_field", "v2/productFields", {**P500, "include_fields": "ui_visibility"}, "field_code"),
    ("activity_field", "activity_field", "v2/activityFields", {**P500, "include_fields": "ui_visibility"},
     "field_code"),
    ("project_field", "project_field", "v2/projectFields", P500, "field_code"),
    ("lead_field", "lead_field", "v1/leadFields", P500, "key"),     # one system field has no id
    ("note_field", "note_field", "v1/noteFields", {}, "key"),
]
IDS_ONLY = {"filter_ids"}         # read for parent ids, never stored

# Per-parent lists, one row per parent: (object_type, parent object_type, path, params).
# {id} = one parent per call; {ids} = up to 100 deals per call, items grouped back by their deal_id.
# A single-object answer (settings, permissions, filter detail) is stored as that object.
CHILD = [
    ("deal_followers", "deal", "v2/deals/{id}/followers", P500),
    ("deal_followers_changelog", "deal", "v2/deals/{id}/followers/changelog", P500),
    ("deal_participants", "deal", "v1/deals/{id}/participants", P500),
    ("deal_participants_changelog", "deal", "v1/deals/{id}/participantsChangelog", P500),
    ("deal_changelog", "deal", "v1/deals/{id}/changelog", P500),
    ("deal_products", "deal", "v2/deals/products?deal_ids={ids}", P500),
    ("deal_discounts", "deal", "v2/deals/{id}/discounts", {}),
    ("deal_installments", "deal", "v2/deals/installments?deal_ids={ids}", P500),
    ("deal_mail_messages", "deal", "v1/deals/{id}/mailMessages", P500),
    ("person_followers", "person", "v2/persons/{id}/followers", P500),
    ("person_followers_changelog", "person", "v2/persons/{id}/followers/changelog", P500),
    ("person_changelog", "person", "v1/persons/{id}/changelog", P500),
    ("person_mail_messages", "person", "v1/persons/{id}/mailMessages", P500),
    ("organization_followers", "organization", "v2/organizations/{id}/followers", P500),
    ("organization_followers_changelog", "organization", "v2/organizations/{id}/followers/changelog", P500),
    ("organization_changelog", "organization", "v1/organizations/{id}/changelog", P500),
    ("organization_mail_messages", "organization", "v1/organizations/{id}/mailMessages", P500),
    ("organization_relationships", "organization", "v1/organizationRelationships?org_id={id}", {}),
    ("product_variations", "product", "v2/products/{id}/variations", P500),
    ("product_followers", "product", "v2/products/{id}/followers", P500),
    ("product_followers_changelog", "product", "v2/products/{id}/followers/changelog", P500),
    ("filter", "filter_ids", "v1/filters/{id}", {}),
    ("role_assignments", "role", "v1/roles/{id}/assignments", P500),
    ("role_settings", "role", "v1/roles/{id}/settings", {}),
    ("role_pipelines", "role", "v1/roles/{id}/pipelines", {"visible": "true"}),
    ("role_pipelines_hidden", "role", "v1/roles/{id}/pipelines", {"visible": "false"}),
    ("permission_set_assignments", "permission_set", "v1/permissionSets/{id}/assignments", P500),
    ("user_permissions", "user", "v1/users/{id}/permissions", {}),
    ("user_role_settings", "user", "v1/users/{id}/roleSettings", {}),
    ("mail_thread_messages", "mail_thread", "v1/mailbox/mailThreads/{id}/mailMessages", {}),
    ("note_comments", "note", "v1/notes/{id}/comments", P500),       # last: ~42k calls, mostly empty
]

STATS = {"calls": 0, "remaining": None, "secs": 0.0, "failed": 0, "bad_rows": 0}
CFG = {"floor": 20_000, "base": "", "session": None, "log": None}
BAD_CHARS = re.compile("[\x00\ud800-\udfff]")    # jsonb rejects NUL and lone surrogates (pairs decode to one char)


class Stop(Exception):
    """Clean stop: budget floor, size cap, network down, or a top-level list failing. A re-run resumes."""


class Fail(Exception):
    """One request failed for good. status = HTTP code (None for an empty later page); page = 0-based page."""

    def __init__(self, msg, status=None, page=0):
        super().__init__(msg)
        self.status, self.page = status, page


def log(msg):
    line = f"{datetime.now():%H:%M:%S} {msg}"
    print(line, flush=True)
    if CFG["log"]:
        CFG["log"].write(line + "\n")
        CFG["log"].flush()


def wait_secs(headers, attempt):
    """Seconds to wait after a 429/5xx: retry-after as seconds or as an HTTP date, else the window reset."""
    v = headers.get("retry-after")
    if v:
        try:
            return float(v)
        except ValueError:
            try:
                return (parsedate_to_datetime(v) - datetime.now(timezone.utc)).total_seconds()
            except (TypeError, ValueError):
                pass
    return float(headers.get("x-ratelimit-reset") or 2 ** attempt)


def api(path, params):
    """GET one page; return its JSON. Retries 429/5xx/network; stops below the daily token floor."""
    if STATS["remaining"] is not None and STATS["remaining"] < CFG["floor"]:
        raise Stop(f"daily token budget {STATS['remaining']} is under the floor {CFG['floor']}")
    for attempt in range(8):
        t = time.time()
        try:
            r = CFG["session"].get(f"{CFG['base']}/{path}", params=params, timeout=120)
        except requests.RequestException as exc:
            if attempt < 5:
                time.sleep(3 + 5 * attempt)
                continue
            raise Stop(f"network error on {path}: {type(exc).__name__}") from None
        STATS["calls"] += 1
        STATS["secs"] += time.time() - t
        rem = r.headers.get("x-daily-ratelimit-token-remaining")
        if rem is not None:
            STATS["remaining"] = int(rem)
        if r.status_code == 429 or r.status_code >= 500:
            if STATS["remaining"] is not None and STATS["remaining"] < CFG["floor"]:
                raise Stop(f"HTTP {r.status_code} on {path}, daily budget {STATS['remaining']} under the floor")
            if attempt < 7:
                time.sleep(min(max(wait_secs(r.headers, attempt), 0), 120) + 1)
                continue
        if r.status_code != 200:
            raise Fail(f"HTTP {r.status_code} on {path}", r.status_code)
        return r.json()


def next_params(ad):
    """The paging params for the next page, or None. v2 and v1 changelog: next_cursor; other v1: start."""
    ad = ad or {}
    if ad.get("next_cursor"):
        return {"cursor": ad["next_cursor"]}
    pg = ad.get("pagination") or {}
    if pg.get("more_items_in_collection"):
        return {"start": pg["next_start"]}
    return None


def pages(path, params):
    """Yield each page's `data` until the API says there is no next page.
    A later page that answers 404/410 or comes back empty is retried twice, then raised as Fail - a list
    is never cut short silently. A first-page Fail carries page=0 (the caller decides 'gone')."""
    params, n = dict(params), 0
    while True:
        for attempt in range(3):
            try:
                j = api(path, params)
            except Fail as f:
                f.page = n
                if n == 0 or f.status not in (404, 410) or attempt == 2:
                    raise
                continue
            if n == 0 or j.get("data"):
                break
            if attempt == 2:
                raise Fail(f"empty page {n + 1} on {path}", None, n)
        yield j.get("data")
        nxt = next_params(j.get("additional_data"))
        if not nxt:
            return
        params.update(nxt)
        n += 1


def top_rows(otype, path, params, id_key, limit):
    """Yield (object_type, id, record) for a top-level list; --limit stops after that many records."""
    params = dict(params)
    if limit and "limit" in params:
        params["limit"] = min(params["limit"], limit)
    n = 0
    for page in pages(path, params):
        if isinstance(page, dict):        # goals/find wraps its list; userSettings is one object
            page = page["goals"] if "goals" in page else [page]
        for it in page or []:
            pid = it.get(id_key) if id_key else "token_user"
            if pid is None:
                raise Stop(f"{otype}: a record has no '{id_key}'")
            yield otype, str(pid), it
            n += 1
            if limit and n >= limit:
                return


def fetch(path, params):
    """One parent's whole list across pages, or the single object a detail endpoint returns."""
    out = []
    for d in pages(path, params):
        if isinstance(d, dict):
            return d
        out += d or []
    return out


def child_rows(otype, path, params, parents, done):
    """Yield one row per parent not already done: the list, '_done:' when empty, '_gone:' on a first-page
    404/410. Any other failure is logged and the parent left unmarked for the next run."""
    todo = [p for p in parents if str(p) not in done]
    if "{ids}" in path:
        for i in range(0, len(todo), 100):
            chunk = todo[i:i + 100]
            got = {}
            try:
                for page in pages(path.format(ids=",".join(map(str, chunk))), params):
                    for it in page or []:
                        got.setdefault(str(it["deal_id"]), []).append(it)
            except Fail as f:
                STATS["failed"] += len(chunk)
                log(f"  FAILED {otype} parents {chunk[0]}..{chunk[-1]} ({len(chunk)}): {f}")
                continue
            for p in chunk:
                items = got.get(str(p))
                yield (otype, str(p), items) if items else ("_done:" + otype, str(p), {})
        return
    for p in todo:
        try:
            items = fetch(path.format(id=p), params)
        except Fail as f:
            if f.page == 0 and f.status in (404, 410):
                yield "_gone:" + otype, str(p), {}
            else:
                STATS["failed"] += 1
                log(f"  FAILED {otype} parent {p}: {f}")
            continue
        yield (otype, str(p), items) if items else ("_done:" + otype, str(p), {})


def clean(v):
    """(value, changed): NUL and lone surrogates replaced by U+FFFD in every string and key."""
    if isinstance(v, str):
        s = BAD_CHARS.sub("�", v)
        return s, s != v
    if isinstance(v, list):
        out = [clean(x) for x in v]
        return [x for x, _ in out], any(c for _, c in out)
    if isinstance(v, dict):
        out = [(clean(k), clean(x)) for k, x in v.items()]
        return {k: x for (k, _), (x, _) in out}, any(ck or cx for (_, ck), (_, cx) in out)
    return v, False


def db_size(conn):
    with conn.cursor() as cur:
        cur.execute("select pg_database_size(current_database())")
        return cur.fetchone()[0]


def ids_of(conn, types):
    with conn.cursor() as cur:
        cur.execute(f"select pipedrive_id from {TABLE} where object_type = any(%s)", (list(types),))
        return {r[0] for r in cur}


def flush(conn, buf, write, commit):
    """Insert the buffered rows (on conflict do nothing); return how many were new.
    A batch the database refuses is retried row by row; a refused row is logged (type + id) and skipped,
    so its parent stays unmarked. Database messages are never printed: they can echo data."""
    if not buf or not write:
        buf.clear()
        return 0
    rows = []
    for t, i, d in buf:
        d, changed = clean(d)
        if changed:
            log(f"  altered {t} {i}: NUL or lone surrogate replaced with U+FFFD")
        rows.append((t, i, Jsonb(d)))
    buf.clear()
    new = 0
    with conn.cursor() as cur:
        cur.execute("savepoint b")
        try:
            cur.executemany(INSERT, rows)
            new = cur.rowcount
        except psycopg.Error:
            cur.execute("rollback to savepoint b")
            for r in rows:
                try:
                    cur.execute(INSERT, r)
                    new += cur.rowcount
                    cur.execute("release savepoint b")
                    cur.execute("savepoint b")
                except psycopg.Error as exc:
                    cur.execute("rollback to savepoint b")
                    STATS["bad_rows"] += 1
                    log(f"  NOT STORED {r[0]} {r[1]}: database refused it ({type(exc).__name__})")
        cur.execute("release savepoint b")
    if commit:
        conn.commit()
        size = db_size(conn)
        if size > SIZE_CAP:
            raise Stop(f"database is {size / 1024 ** 2:.0f} MB, over the 7 GB stop")
    return new


def selected(name, args):
    return (not args.only or name in args.only.split(",")) and name not in (args.skip or "").split(",")


def run(conn, args, write, commit):
    """One pass over the selected types; logs one count line per type."""
    ids = {}    # top-level label -> ids read this run (parents for the per-parent lists)
    buf = []

    def complete(label):
        return "list" in ids_of(conn, ["_done:" + label])

    def consume(label, rows, extra=lambda: ""):
        c0, t0, n, new, items, seen = STATS["calls"], time.time(), 0, 0, 0, set()
        for r in rows:
            buf.append(r)
            seen.add(r[1])
            n += 1
            items += len(r[2]) if isinstance(r[2], list) else 0
            if len(buf) >= BATCH:
                new += flush(conn, buf, write, commit)
            if n % 1000 == 0:
                log(f"  {label}: {n} so far, last id {r[1]}, calls {STATS['calls']}, budget {STATS['remaining']}")
        new += flush(conn, buf, write, commit)
        log(f"{label}: rows {n} (distinct ids {len(seen)}){extra()}, items {items}, new rows written {new}, "
            f"calls {STATS['calls'] - c0}, {time.time() - t0:.0f}s, budget {STATS['remaining']}")

    def top(label, otype, path, params, id_key, store):
        got = ids.setdefault(label, [])

        def rows():
            for r in top_rows(otype, path, params, id_key, args.limit):
                got.append(r[1])
                yield r
        try:
            if not store:
                for _ in rows():
                    pass
                return
            bad0 = STATS["bad_rows"]
            consume(label, rows())
            if not args.limit and STATS["bad_rows"] == bad0:    # whole list stored: never re-read it
                buf.append(("_done:" + label, "list", {}))
                flush(conn, buf, write, commit)
        except Fail as f:
            raise Stop(f"{label}: {f}") from None

    try:
        for e in TOP:
            if selected(e[0], args) and e[1] not in IDS_ONLY:
                if complete(e[0]):
                    log(f"{e[0]}: already complete in the table, not re-read")
                else:
                    top(*e, store=True)
        for otype, parent, path, params in CHILD:
            if not selected(otype, args):
                continue
            feeders = [e for e in TOP if e[1] == parent]
            if all(complete(e[0]) for e in feeders):       # parents from the table, no list re-read
                parents = sorted(ids_of(conn, [parent]), key=lambda x: (len(x), x),
                                 reverse=otype == "note_comments")   # newest first (owner 2026-11-26): ids rise with time
                src = "table"
            else:
                for e in feeders:
                    if e[0] not in ids:
                        top(*e, store=False)
                parents = [p for e in feeders for p in ids[e[0]]]
                src = "Pipedrive"
            parents = parents[:args.limit] if args.limit else parents
            done = ids_of(conn, [otype, "_done:" + otype, "_gone:" + otype])
            skipped = sum(str(p) in done for p in parents)
            f0 = STATS["failed"]
            consume(otype, child_rows(otype, path, params, parents, done),
                    lambda: f" (parents {len(parents)} from {src}, already done {skipped}, "
                            f"failed {STATS['failed'] - f0})")
    except Stop:
        flush(conn, buf, write, commit)       # every buffered row is a complete parent or record
        raise


def self_test():
    assert next_params({"next_cursor": "abc"}) == {"cursor": "abc"}
    assert next_params({"next_cursor": None}) is None
    assert next_params({"pagination": {"start": 0, "more_items_in_collection": True, "next_start": 500}}) == \
        {"start": 500}
    assert next_params({"pagination": {"more_items_in_collection": False}}) is None
    assert next_params(None) is None and next_params({"company_id": 1}) is None
    assert wait_secs({"retry-after": "7"}, 0) == 7.0
    assert 50 < wait_secs({"retry-after": "Thu, 01 Jan 2099 00:00:00 GMT"}, 0)
    assert wait_secs({"retry-after": "garbage", "x-ratelimit-reset": "2"}, 0) == 2.0
    assert wait_secs({}, 3) == 8.0

    # B: sanitising
    assert clean({"a\x00": ["ok", "x\ud800y", 1]}) == ({"a�": ["ok", "x�y", 1]}, True)
    assert clean({"a": "\U0001F600", "b": None}) == ({"a": "\U0001F600", "b": None}, False)

    global api
    real, calls = api, []
    book = {  # fake Pipedrive: path -> answers in order; an int is an HTTP failure
        "v1/x": [{"data": [{"id": 1}, {"id": 2}], "additional_data": {"pagination": {
            "more_items_in_collection": True, "next_start": 2}}}, {"data": [{"id": 3}]}],
        "v2/y": [{"data": [{"id": 4}], "additional_data": {"next_cursor": "c1"}},
                 {"data": [{"id": 5}], "additional_data": {"next_cursor": None}}],
        "v1/g": [{"data": {"goals": [{"id": 9}]}}],
        "v1/one": [{"data": {"k": 1}}],
        "p/1": [{"data": [{"u": 1}], "additional_data": {"next_cursor": "z"}}, {"data": [{"u": 2}]}],
        "p/2": [{"data": None}], "p/3": [{"data": [{"u": 3}]}],
        "p/4": [404],                                                     # gone
        "p/5": [{"data": [{"u": 5}], "additional_data": {"next_cursor": "z"}}, 410, 410, 410],  # later page lost
        "p/6": [403],                                                     # refused: fail, continue
        "p/7": [{"data": [{"u": 7}], "additional_data": {"next_cursor": "z"}}, {"data": []}, {"data": []},
                {"data": []}],                                            # empty later page
        "p/8": [{"data": {"k": "v"}}],                                    # single object
        "b?ids=1,2,3": [{"data": [{"deal_id": 1, "id": 7}], "additional_data": {"next_cursor": "k"}},
                        {"data": [{"deal_id": 1, "id": 8}, {"deal_id": 3, "id": 9}]}],
    }

    def fake(path, params):
        calls.append((path, params.get("start"), params.get("cursor")))
        k = sum(1 for c in calls if c[0] == path) - 1
        a = book[path][k]
        if isinstance(a, int):
            raise Fail(f"HTTP {a}", a)
        return a
    api = fake
    try:
        assert [i for _, i, _ in top_rows("x", "v1/x", {"limit": 500}, "id", None)] == ["1", "2", "3"]
        assert calls[-1] == ("v1/x", 2, None)
        assert [i for _, i, _ in top_rows("y", "v2/y", {"limit": 500}, "id", None)] == ["4", "5"]
        assert calls[-1] == ("v2/y", None, "c1")
        assert [i for _, i, _ in top_rows("g", "v1/g", {}, "id", None)] == ["9"]
        assert list(top_rows("s", "v1/one", {}, None, None)) == [("s", "token_user", {"k": 1})]
        calls.clear()
        assert [i for _, i, _ in top_rows("x", "v1/x", {"limit": 500}, "id", 1)] == ["1"] and len(calls) == 1
        calls.clear()
        rows = list(child_rows("t", "p/{id}", {}, [1, 2, 3], done={"3"}))
        assert rows == [("t", "1", [{"u": 1}, {"u": 2}]), ("_done:t", "2", {})]   # 3 already done: not fetched
        assert [c[0] for c in calls] == ["p/1", "p/1", "p/2"]
        rows = list(child_rows("b", "b?ids={ids}", {}, [1, 2, 3], done=set()))
        assert rows == [("b", "1", [{"deal_id": 1, "id": 7}, {"deal_id": 1, "id": 8}]), ("_done:b", "2", {}),
                        ("b", "3", [{"deal_id": 3, "id": 9}])]
        # C: gone / later page lost / refused / empty later page / single object
        calls.clear()
        STATS["failed"] = 0
        rows = list(child_rows("t", "p/{id}", {}, [4, 5, 6, 7, 8], done=set()))
        assert rows == [("_gone:t", "4", {}), ("t", "8", {"k": "v"})], rows
        assert STATS["failed"] == 3
        assert sum(c[0] == "p/5" for c in calls) == 4 and sum(c[0] == "p/7" for c in calls) == 4
        STATS["failed"] = 0
        # resume: rows and markers written by a first pass make a second pass fetch nothing
        for k in ("p/1", "p/2"):
            calls[:] = [c for c in calls if c[0] != k]
        done = {i for _, i, _ in child_rows("t", "p/{id}", {}, [1, 2], set())}
        n0 = len(calls)
        assert list(child_rows("t", "p/{id}", {}, [1, 2], done)) == [] and len(calls) == n0

        # B + D end to end on an in-memory table: a refused row is skipped and left unmarked, the rest commit;
        # a completed top-level list gets '_done:<label>' and the next pass reads parents from the table.
        class Cur:
            def __init__(s, db): s.db, s.res, s.rowcount = db, [], 0
            def __enter__(s): return s
            def __exit__(s, *a): return False
            def __iter__(s): return iter(s.res)
            def fetchone(s): return s.res[0]

            def execute(s, sql, p=None):
                if sql.startswith("savepoint"):
                    s.db["sp"] = dict(s.db["t"])
                elif sql.startswith("rollback to"):
                    s.db["t"] = dict(s.db["sp"])
                elif sql.startswith("select pg_"):
                    s.res = [(1,)]
                elif sql.startswith("select"):
                    s.res = [(i,) for (t, i) in s.db["t"] if t in p[0]]
                elif sql.startswith("insert"):
                    if "\x00" in str(p[2].obj) or p[1] == "bad":
                        raise psycopg.DataError("refused")
                    s.rowcount = int((p[0], p[1]) not in s.db["t"])
                    s.db["t"].setdefault((p[0], p[1]), p[2].obj)

            def executemany(s, sql, ps):
                n = 0
                for p in ps:
                    s.execute(sql, p)
                    n += s.rowcount
                s.rowcount = n

        class Conn:
            def __init__(s): s.db = {"t": {}}
            def cursor(s): return Cur(s.db)
            def commit(s): pass

        conn = Conn()
        buf = [("x", "1", {"a": "ok\x00"}), ("x", "bad", {"a": 1}), ("x", "2", {})]
        STATS["bad_rows"] = 0
        assert flush(conn, buf, True, True) == 2 and STATS["bad_rows"] == 1
        assert conn.db["t"][("x", "1")] == {"a": "ok�"} and ("x", "bad") not in conn.db["t"]
        STATS["bad_rows"] = 0

        global TOP, CHILD
        saved = TOP, CHILD
        TOP, CHILD = [("par", "par", "v1/x", {"limit": 500}, "id")], [("kid", "par", "p/{id}", {})]
        args = argparse.Namespace(only=None, skip=None, limit=None)
        calls.clear()
        book["p/1"] = book["p/1"] * 2
        run(conn, args, True, True)
        t = conn.db["t"]
        assert ("_done:par", "list") in t and ("par", "3") in t and ("kid", "1") in t and ("_done:kid", "2") in t
        assert sum(c[0] == "v1/x" for c in calls) == 2
        n0 = len(calls)
        run(conn, args, True, True)                       # second pass: nothing re-read, nothing fetched
        assert len(calls) == n0, calls[n0:]
        args.skip = "kid"
        run(conn, args, True, True)
        assert len(calls) == n0
        TOP, CHILD = saved
    finally:
        api = real
    STATS["remaining"], CFG["floor"] = 5, 10
    try:
        api("v2/deals", {})
        raise AssertionError("floor not enforced")
    except Stop:
        pass
    print("self-test passed")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--apply", action="store_true", help="write to the table (live)")
    ap.add_argument("--rehearse", action="store_true", help="write path twice in one transaction, rolled back")
    ap.add_argument("--only", help="comma list of types (top-level labels or per-parent types)")
    ap.add_argument("--skip", help="comma list of types to leave out")
    ap.add_argument("--limit", type=int, help="cap records per top-level list and parents per per-parent type")
    ap.add_argument("--floor", type=int, default=CFG["floor"],
                    help="stop when Pipedrive's remaining daily token budget falls under this (default %(default)s)")
    ap.add_argument("--self-test", action="store_true")
    args = ap.parse_args()
    if args.self_test:
        return self_test()
    if args.apply and args.rehearse:
        sys.exit("--apply and --rehearse are exclusive")
    known = {e[0] for e in TOP} | {c[0] for c in CHILD}
    named = set((args.only or "").split(",") + (args.skip or "").split(",")) - {""}
    if named - known:
        sys.exit(f"unknown type(s): {sorted(named - known)}")
    CFG["floor"] = args.floor

    host = get_required("PIPEDRIVE_DOMAIN").strip().rstrip("/").replace("https://", "").replace("http://", "")
    CFG["base"] = f"https://{host if '.' in host else host + '.pipedrive.com'}/api"
    CFG["session"] = requests.Session()
    CFG["session"].headers["x-api-token"] = get_required("PIPEDRIVE_API_TOKEN")   # header, never the URL

    mode = "APPLY" if args.apply else "REHEARSE (rolled back)" if args.rehearse else "DRY RUN (writes nothing)"
    logs = Path(__file__).resolve().parents[1] / "logs"
    logs.mkdir(exist_ok=True)
    CFG["log"] = open(logs / f"backup_{datetime.now():%Y%m%d_%H%M%S}.log", "w", encoding="utf-8")
    write = args.apply or args.rehearse
    conn = psycopg.connect(get_required("SUPABASE_DB_URL_RW" if write else "SUPABASE_DB_URL"))
    code = 0
    try:
        size = db_size(conn)
        log(f"{mode}; only={args.only or 'all'} skip={args.skip} limit={args.limit} floor={args.floor}; "
            f"database {size / 1024 ** 2:.0f} MB")
        if size > SIZE_CAP:
            raise Stop("database is over 7 GB before start; not starting")
        for n in range(2 if args.rehearse else 1):
            if args.rehearse:
                log(f"-- rehearsal pass {n + 1} (pass 2 must write 0 rows and fetch no per-parent list)")
            run(conn, args, write, commit=args.apply)
    except Stop as exc:
        log(f"STOPPED: {exc}. Committed work is kept; re-run the same command to resume.")
        code = 2
    except psycopg.Error as exc:                  # never print the message: it can echo row data
        log(f"STOPPED: database error {type(exc).__name__}. Committed work is kept; re-run to resume.")
        code = 3
    finally:
        if not args.apply:
            conn.rollback()
        if STATS["failed"] or STATS["bad_rows"]:
            log(f"INCOMPLETE: {STATS['failed']} parents failed, {STATS['bad_rows']} rows refused "
                "(listed above; unmarked, a re-run retries them)")
            code = code or 1
        log(f"calls {STATS['calls']}, avg {STATS['secs'] / max(STATS['calls'], 1):.2f}s per call, "
            f"daily token budget left {STATS['remaining']}; database {db_size(conn) / 1024 ** 2:.0f} MB")
        conn.close()
    sys.exit(code)


if __name__ == "__main__":
    main()
