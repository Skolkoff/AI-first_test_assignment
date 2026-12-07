import fcntl
import json
import sqlite3
from contextlib import closing, contextmanager
from pathlib import Path


class Store:
    def __init__(self, directory: Path):
        directory.mkdir(parents=True, exist_ok=True, mode=0o700)
        self.directory = directory
        self.db = directory / "stocks.sqlite3"
        self.query("CREATE TABLE IF NOT EXISTS reports (id TEXT PRIMARY KEY, started REAL, payload TEXT)")
        self.query("CREATE TABLE IF NOT EXISTS state (key TEXT PRIMARY KEY, value TEXT)")

    def query(self, sql, params=()):
        with closing(sqlite3.connect(self.db, timeout=10)) as connection, connection:
            return connection.execute(sql, params).fetchall()

    @contextmanager
    def run_lock(self):
        with (self.directory / "run.lock").open("a") as handle:
            try:
                fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                yield False
                return
            try:
                yield True
            finally:
                fcntl.flock(handle, fcntl.LOCK_UN)

    def state(self, key, default=None):
        rows = self.query("SELECT value FROM state WHERE key=?", (key,))
        return json.loads(rows[0][0]) if rows else default

    def remember(self, key, value):
        self.query("INSERT OR REPLACE INTO state(key, value) VALUES (?, ?)", (key, json.dumps(value)))

    def save(self, report, confirmed=None):
        with closing(sqlite3.connect(self.db, timeout=10)) as connection, connection:
            connection.execute(
                "INSERT OR REPLACE INTO reports(id, started, payload) VALUES (?, ?, ?)",
                (report["id"], report["started"], json.dumps(report, ensure_ascii=False)),
            )
            state = {}
            if report["status"] == "success":
                state["last_success"] = report["finished"]
            if confirmed:
                scope, positions = confirmed
                state[scope] = positions
            connection.executemany("INSERT OR REPLACE INTO state VALUES (?, ?)",
                                   [(key, json.dumps(value)) for key, value in state.items()])
            connection.execute(
                "DELETE FROM reports WHERE id IN (SELECT id FROM reports ORDER BY started DESC LIMIT -1 OFFSET 100)"
            )

    def latest(self):
        return next(iter(self.history(1)), None)

    def history(self, limit=30):
        return [json.loads(row[0]) for row in self.query(
            "SELECT payload FROM reports ORDER BY started DESC LIMIT ?", (limit,)
        )]

    def by_id(self, run_id):
        rows = self.query("SELECT payload FROM reports WHERE id=?", (run_id,))
        return json.loads(rows[0][0]) if rows else None

    def last_success(self):
        return self.state("last_success")
