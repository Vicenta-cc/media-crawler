"""Task-local geographic search checkpoints; never an authority/scheduler database.

The owner supplies a private writable path. Pages and emitted evidence are stored
once; cursor changes update small rows. Unfinished network work is not retried by
silently opening a new batch/process.
"""
import json
import os
import sqlite3
import stat
from contextlib import contextmanager
from pathlib import Path

from tools.collection_status import CollectionIncompleteError


VERSION = "dy-geographic-continuation-v2"


def encoded(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)


def uncertain():
    raise CollectionIncompleteError("COLLECTION_INCOMPLETE: geographic_capture_uncertain")


def parse_options(value):
    if isinstance(value, str):
        value = json.loads(value)
    if isinstance(value, dict) and value.get("version") == "dy-geographic-continuation-v3":
        from tools.geographic_continuation_v3 import parse_options as parse_v3
        return parse_v3(value)
    if not isinstance(value, dict) or set(value) != {"state_path", "scope_id", "query_id", "batch_id"}:
        raise ValueError("invalid geographic continuation options")
    if any(not isinstance(v, str) or not v or len(v) > 4096 or "\x00" in v for v in value.values()):
        raise ValueError("invalid geographic continuation identity")
    if any(len(value[k]) > 128 for k in ("scope_id", "query_id", "batch_id")):
        raise ValueError("invalid geographic continuation identity")
    path = Path(value["state_path"])
    if not path.is_absolute() or path.is_symlink() or path.parent.resolve() != path.parent:
        raise ValueError("geographic continuation path must be private and absolute")
    return dict(value)


class ContinuationStore:
    version = VERSION
    def __init__(self, options):
        self.options = parse_options(options)
        self.path = Path(self.options["state_path"])
        self.query_id, self.batch_id = self.options["query_id"], self.options["batch_id"]
        # Do not create arbitrary directories. The app owns path allocation and
        # permissions; refuse symlinks and a state file owned by another user.
        fd = os.open(self.path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
        try:
            info = os.fstat(fd)
            if not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid() or info.st_mode & 0o077:
                raise ValueError("geographic continuation file is not private")
        finally:
            os.close(fd)
        self.db = sqlite3.connect(str(self.path), timeout=5)
        self.db.row_factory = sqlite3.Row
        with self.db:
            self.db.executescript("""
                CREATE TABLE IF NOT EXISTS geo_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS geo_queries (
                    id TEXT PRIMARY KEY, parameters TEXT NOT NULL, page INTEGER NOT NULL,
                    position INTEGER NOT NULL DEFAULT 0, search_id TEXT NOT NULL DEFAULT '',
                    exhausted INTEGER NOT NULL DEFAULT 0, no_progress INTEGER NOT NULL DEFAULT 0,
                    requested INTEGER NOT NULL DEFAULT 0, in_flight INTEGER NOT NULL DEFAULT 0,
                    page_emitted INTEGER NOT NULL DEFAULT 0);
                CREATE TABLE IF NOT EXISTS geo_pages (
                    query_id TEXT NOT NULL, page INTEGER NOT NULL, body TEXT NOT NULL,
                    PRIMARY KEY(query_id,page));
                CREATE TABLE IF NOT EXISTS geo_batches (
                    query_id TEXT NOT NULL, id TEXT NOT NULL, limit_count INTEGER NOT NULL,
                    status TEXT NOT NULL, exhausted INTEGER NOT NULL DEFAULT 0,
                    next_page INTEGER, search_id TEXT,
                    PRIMARY KEY(query_id,id));
                CREATE TABLE IF NOT EXISTS geo_items (
                    content_id TEXT NOT NULL, query_id TEXT NOT NULL, batch_id TEXT NOT NULL,
                    ordinal INTEGER NOT NULL, status TEXT NOT NULL, body TEXT NOT NULL,
                    PRIMARY KEY(query_id,content_id));
                CREATE TABLE IF NOT EXISTS geo_comments (
                    query_id TEXT NOT NULL, content_id TEXT NOT NULL, comment_id TEXT NOT NULL, body TEXT NOT NULL,
                    PRIMARY KEY(query_id,content_id,comment_id));
                CREATE TABLE IF NOT EXISTS geo_authors (
                    account_id TEXT NOT NULL, author_id TEXT NOT NULL, status TEXT NOT NULL,
                    attempts INTEGER NOT NULL DEFAULT 0, body TEXT NOT NULL DEFAULT '{}',
                    reason TEXT NOT NULL DEFAULT '',
                    PRIMARY KEY(account_id,author_id));
            """)
            expected = {"version": self.version, "scope_id": self.options["scope_id"]}
            actual = dict(self.db.execute("SELECT key,value FROM geo_meta"))
            if actual and actual != expected:
                raise ValueError("geographic continuation scope mismatch")
            if not actual:
                self.db.executemany("INSERT INTO geo_meta VALUES(?,?)", expected.items())

    def close(self):
        self.db.close()

    @contextmanager
    def transaction(self):
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            yield self.db

    def begin(self, parameters, limit):
        with self.transaction() as db:
            row = db.execute("SELECT * FROM geo_queries WHERE id=?", (self.query_id,)).fetchone()
            if row is None:
                db.execute("INSERT INTO geo_queries(id,parameters,page) VALUES(?,?,?)",
                           (self.query_id, encoded(parameters), parameters["start_page"]))
            elif row["parameters"] != encoded(parameters):
                raise ValueError("geographic continuation query mismatch")
            batch = db.execute("SELECT * FROM geo_batches WHERE query_id=? AND id=?",
                               (self.query_id, self.batch_id)).fetchone()
            if batch:
                if batch["limit_count"] != limit:
                    raise ValueError("geographic continuation batch mismatch")
                if batch["status"] == "complete":
                    return True
                if row["in_flight"] or db.execute(
                    "SELECT 1 FROM geo_items WHERE query_id=? AND batch_id=? AND status!='complete'",
                    (self.query_id, self.batch_id),
                ).fetchone():
                    uncertain()
                # A completed page/item checkpoint has no uncertain request.
                # Continue only this same batch and reuse its committed rows.
                return False
            if db.execute("SELECT 1 FROM geo_batches WHERE query_id=? AND status!='complete'",
                          (self.query_id,)).fetchone():
                uncertain()
            db.execute("INSERT INTO geo_batches(query_id,id,limit_count,status) VALUES(?,?,?,'running')",
                       (self.query_id, self.batch_id, limit))
            return False

    def query(self):
        return dict(self.db.execute("SELECT * FROM geo_queries WHERE id=?", (self.query_id,)).fetchone())

    def page(self):
        query = self.query()
        if query["in_flight"]:
            uncertain()
        row = self.db.execute("SELECT body FROM geo_pages WHERE query_id=? AND page=?",
                              (self.query_id, query["page"])).fetchone()
        return json.loads(row[0]) if row else None

    def start_page(self, max_pages):
        with self.transaction() as db:
            query = self.query()
            if query["in_flight"]:
                uncertain()
            if query["requested"] >= max_pages:
                raise CollectionIncompleteError("COLLECTION_INCOMPLETE: search_page_budget_exceeded")
            db.execute("UPDATE geo_queries SET in_flight=1,requested=requested+1 WHERE id=?", (self.query_id,))

    def save_page(self, payload):
        with self.transaction() as db:
            query = self.query()
            db.execute("INSERT INTO geo_pages VALUES(?,?,?)", (self.query_id, query["page"], encoded(payload)))
            db.execute("UPDATE geo_queries SET in_flight=0 WHERE id=?", (self.query_id,))

    def seen(self, content_id):
        return self.db.execute("SELECT 1 FROM geo_items WHERE query_id=? AND content_id=?", (self.query_id, content_id)).fetchone() is not None

    def start_item(self, content_id, item, ordinal):
        with self.transaction() as db:
            db.execute("INSERT INTO geo_items VALUES(?,?,?,?,'pending',?)",
                       (content_id, self.query_id, self.batch_id, ordinal, encoded(item)))

    def save_comment(self, content_id, comment):
        if comment.get("aweme_id") != content_id or not comment.get("cid"):
            raise ValueError("geographic comment identity mismatch")
        with self.transaction() as db:
            db.execute("INSERT OR IGNORE INTO geo_comments VALUES(?,?,?,?)",
                       (self.query_id, content_id, str(comment["cid"]), encoded(comment)))

    def complete_item(self, content_id, item):
        with self.transaction() as db:
            db.execute("UPDATE geo_items SET status='complete',body=? WHERE query_id=? AND content_id=?",
                       (encoded(item), self.query_id, content_id))
            db.execute("UPDATE geo_queries SET page_emitted=page_emitted+1 WHERE id=?", (self.query_id,))

    def advance(self, *, next_page=False, search_id="", exhausted=False, no_progress=0):
        with self.transaction() as db:
            if next_page:
                db.execute("UPDATE geo_queries SET page=page+1,position=0,page_emitted=0,search_id=?,exhausted=?,no_progress=? WHERE id=?",
                           (search_id, int(exhausted), no_progress, self.query_id))
            else:
                db.execute("UPDATE geo_queries SET position=position+1 WHERE id=?", (self.query_id,))

    def complete_batch(self):
        with self.transaction() as db:
            query = self.query()
            db.execute("UPDATE geo_batches SET status='complete',exhausted=?,next_page=?,search_id=? WHERE query_id=? AND id=?",
                       (query["exhausted"], query["page"], query["search_id"], self.query_id, self.batch_id))

    def items(self):
        rows = self.db.execute("SELECT content_id,body FROM geo_items WHERE query_id=? AND batch_id=? AND status='complete' ORDER BY ordinal",
                               (self.query_id, self.batch_id))
        for row in rows:
            yield row["content_id"], json.loads(row["body"])

    def batch_count(self):
        return self.db.execute("SELECT count(*) FROM geo_items WHERE query_id=? AND batch_id=? AND status='complete'",
                               (self.query_id, self.batch_id)).fetchone()[0]

    def comments(self, content_id):
        for row in self.db.execute("SELECT body FROM geo_comments WHERE query_id=? AND content_id=? ORDER BY rowid", (self.query_id, content_id)):
            yield json.loads(row[0])

    def author(self, account, author):
        row = self.db.execute("SELECT * FROM geo_authors WHERE account_id=? AND author_id=?", (account, author)).fetchone()
        return dict(row) if row else None

    def start_author_request(self, account, author):
        with self.transaction() as db:
            row = self.author(account, author)
            if row and (row["status"] == "pending" or row["attempts"] >= 2):
                uncertain()
            if row and row["status"] != "empty_response":
                raise ValueError("geographic author request already settled")
            db.execute("INSERT INTO geo_authors(account_id,author_id,status,attempts) VALUES(?,?,'pending',1) "
                       "ON CONFLICT(account_id,author_id) DO UPDATE SET status='pending',attempts=attempts+1", (account, author))

    def finish_author(self, account, author, status, profile=None, reason=""):
        with self.transaction() as db:
            db.execute("UPDATE geo_authors SET status=?,body=?,reason=? WHERE account_id=? AND author_id=?",
                       (status, encoded(profile or {}), reason, account, author))


def read_summary(path, scope_id, query_id, batch_id):
    """Read compact completed-batch metadata without hydrating page evidence."""
    with sqlite3.connect(Path(path).absolute().as_uri() + "?mode=ro", uri=True) as db:
        meta = dict(db.execute("SELECT key,value FROM geo_meta"))
        if meta != {"version": VERSION, "scope_id": scope_id}:
            raise ValueError("geographic continuation scope mismatch")
        row = db.execute("SELECT status,exhausted,next_page,search_id FROM geo_batches WHERE query_id=? AND id=?", (query_id,batch_id)).fetchone()
        if row is None or row[0] != "complete":
            uncertain()
        count, = db.execute("SELECT count(*) FROM geo_items WHERE query_id=? AND batch_id=? AND status='complete'", (query_id,batch_id)).fetchone()
        return {"status": row[0], "exhausted": bool(row[1]), "count": count, "next_page": row[2], "search_id": row[3]}
