"""The SQLite Store: one file, `<state_dir>/orchestrator.sqlite`, only this class opens it (docs/007, Persistence).

Each table holds JSON documents under an id, with the indexed columns core/store.py names copied out of the
document so a query can filter on them. Writes go through `transaction()`, which begins an immediate transaction so
the Engine's change and the work it stores (core/effects.py) commit together or not at all. A lock file keeps a
second process from writing the same state.
"""
import json
import os
import sqlite3
import threading
from contextlib import contextmanager
from pathlib import Path

from ..core.store import AUTO_ID, TABLES


class SqliteStore:
    def __init__(self, state_dir):
        self.dir = Path(state_dir)
        self.dir.mkdir(parents=True, exist_ok=True)
        self.lock_path = self.dir / "lock"
        self._lock_fd = os.open(self.lock_path, os.O_CREAT | os.O_RDWR)
        try:
            import fcntl
            fcntl.flock(self._lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            raise RuntimeError(f"{self.dir} is in use by another process")
        self.db = sqlite3.connect(self.dir / "orchestrator.sqlite", isolation_level=None, check_same_thread=False)
        self.db.execute("PRAGMA journal_mode=WAL")
        self._depth = 0
        self._lock = threading.RLock()      # the chat window's thread writes the inbox beside the Engine
        for table, cols in TABLES.items():
            id_type = "INTEGER PRIMARY KEY AUTOINCREMENT" if table in AUTO_ID else "TEXT PRIMARY KEY"
            extra = "".join(f", {c}" for c in cols)
            self.db.execute(f"CREATE TABLE IF NOT EXISTS {table} (id {id_type}{extra}, json TEXT NOT NULL)")
            for c in cols:
                self.db.execute(f"CREATE INDEX IF NOT EXISTS {table}_{c} ON {table} ({c})")

    @staticmethod
    def _cols(table, doc):
        return {c: doc.get(c) for c in TABLES[table]}

    def put(self, table, id, doc):
        with self._lock:
            self._put(table, id, doc)

    def _put(self, table, id, doc):
        cols = self._cols(table, doc)
        names = ", ".join(["id", *cols, "json"])
        marks = ", ".join("?" for _ in range(len(cols) + 2))
        self.db.execute(f"INSERT OR REPLACE INTO {table} ({names}) VALUES ({marks})",
                        [id, *cols.values(), json.dumps(doc, ensure_ascii=False)])

    def insert(self, table, doc):
        with self._lock:
            return self._insert(table, doc)

    def _insert(self, table, doc):
        cols = self._cols(table, doc)
        names = ", ".join([*cols, "json"])
        marks = ", ".join("?" for _ in range(len(cols) + 1))
        cur = self.db.execute(f"INSERT INTO {table} ({names}) VALUES ({marks})",
                              [*cols.values(), json.dumps(doc, ensure_ascii=False)])
        return cur.lastrowid

    def get(self, table, id):
        with self._lock:
            row = self.db.execute(f"SELECT json FROM {table} WHERE id = ?", [id]).fetchone()
        return json.loads(row[0]) if row else None

    def rows(self, table, **where):
        sql, args = f"SELECT id, json FROM {table}", []
        if where:
            sql += " WHERE " + " AND ".join(f"{k} = ?" for k in where)
            args = list(where.values())
        with self._lock:
            return [(id, json.loads(j)) for id, j in self.db.execute(sql + " ORDER BY id", args)]

    def kv_get(self, key, default=None):
        row = self.get("kv", key)
        return row["value"] if row is not None else default

    def kv_set(self, key, value):
        self.put("kv", key, {"value": value})

    @contextmanager
    def transaction(self):
        with self._lock:                    # held for the whole transaction: the window waits, never interleaves
            if self._depth == 0:
                self.db.execute("BEGIN IMMEDIATE")
            self._depth += 1
            try:
                yield
            except BaseException:
                self._depth -= 1
                if self._depth == 0:
                    self.db.execute("ROLLBACK")
                raise
            else:
                self._depth -= 1
                if self._depth == 0:
                    self.db.execute("COMMIT")

    def close(self):
        self.db.close()
        os.close(self._lock_fd)
