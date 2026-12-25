import json
import sqlite3
from contextlib import contextmanager
from datetime import UTC, datetime


def now():
    return datetime.now(UTC).isoformat()


def encode(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"))


class Store:
    def __init__(self, path=":memory:", verbose=True):
        self.verbose = verbose
        self.db = sqlite3.connect(path)
        self.db.row_factory = sqlite3.Row
        self.sql = self.db.execute
        self.db.executescript("""
        CREATE TABLE IF NOT EXISTS artifacts(name,version,value,producer,PRIMARY KEY(name,version));
        CREATE TABLE IF NOT EXISTS heads(name PRIMARY KEY,version);
        CREATE TABLE IF NOT EXISTS attempts(
          id INTEGER PRIMARY KEY,action,role,inputs,output,status,started,finished,
          seconds,calls,reason,supersedes,model);
        CREATE TABLE IF NOT EXISTS tools(attempt,cache_key,response,hit);
        CREATE TABLE IF NOT EXISTS events(time,message);
        CREATE TABLE IF NOT EXISTS outbox(key PRIMARY KEY,version,status,corrects,prepared,committed);
        CREATE TRIGGER IF NOT EXISTS fixed_delivery BEFORE UPDATE ON outbox
          WHEN OLD.status='committed' BEGIN SELECT RAISE(ABORT,'immutable delivery'); END;
        CREATE TRIGGER IF NOT EXISTS retain_delivery BEFORE DELETE ON outbox
          WHEN OLD.status='committed' BEGIN SELECT RAISE(ABORT,'immutable delivery'); END;
        CREATE TRIGGER IF NOT EXISTS fixed_artifact BEFORE UPDATE ON artifacts
          BEGIN SELECT RAISE(ABORT,'immutable artifact'); END;
        CREATE TRIGGER IF NOT EXISTS retain_artifact BEFORE DELETE ON artifacts
          BEGIN SELECT RAISE(ABORT,'immutable artifact'); END;
        CREATE TABLE IF NOT EXISTS corrections(key PRIMARY KEY,reason);
        """)

    @contextmanager
    def transaction(self):
        # No await inside this shared writer boundary.
        with self.db:
            self.sql("BEGIN IMMEDIATE")
            yield

    def log(self, message):
        self.sql("INSERT INTO events VALUES (?,?)", (now(), message))
        if self.verbose:
            print(message)

    def heads(self):
        return dict(self.sql("SELECT * FROM heads"))

    def valid(self, refs):
        current = self.heads()
        return all(current.get(k) == v for k, v in refs.items())

    def historical(self, name, version):
        return json.loads(
            self.sql(
                "SELECT value FROM artifacts WHERE name=? AND version=?",
                (name, version),
            ).fetchone()[0]
        )

    def current(self, name):
        return self.historical(name, self.heads()[name])

    def publish(self, name, value, producer=None):
        version = self.sql(
            "SELECT coalesce(max(version),0)+1 FROM artifacts WHERE name=?", (name,)
        ).fetchone()[0]
        self.sql(
            "INSERT INTO artifacts VALUES(?,?,?,?)",
            (name, version, encode(value), producer),
        )
        self.sql("INSERT INTO heads VALUES(?,?)", (name, version))
        self.log(
            f"{'complete #' + str(producer) if producer else 'source'} {name}@{version} {value}"
        )
        return version

    def update(self, name, value, restart=False):
        with self.transaction():
            old = self.heads().get(name)
            reason = f"{name}@{old} replaced"
            self.sql("DELETE FROM heads WHERE name=?", (name,))
            self.publish(name, value)
            # Walk recorded input edges to a fixed point, including joins.
            while True:
                changed = False
                for row in self.sql(
                    "SELECT * FROM attempts WHERE status='complete'"
                ).fetchall():
                    stale = not self.valid(json.loads(row["inputs"]))
                    if stale or restart:
                        cause = reason if stale else "full restart"
                        self.sql("DELETE FROM heads WHERE name=?", (row["action"],))
                        self.sql(
                            "UPDATE attempts SET status='invalidated',reason=? WHERE id=?",
                            (cause, row["id"]),
                        )
                        self.log(
                            f"invalidate {row['action']}@{row['output']} because {cause}"
                        )
                        changed = True
                if not changed:
                    break
            for key, version, status in self.sql(
                "SELECT key,version,status FROM outbox"
            ).fetchall():
                if self.valid({"itinerary": version}):
                    continue
                if status == "pending":
                    self.sql("UPDATE outbox SET status='invalid' WHERE key=?", (key,))
                    self.log(f"invalidate pending {key} because {reason}")
                elif (
                    status == "committed"
                    and self.sql(
                        "INSERT OR IGNORE INTO corrections VALUES(?,?)", (key, reason)
                    ).rowcount
                ):
                    self.log(f"correction required for {key} because {reason}")

    def read_tool(self, attempt, tool, args, refs):
        if not self.valid(refs):
            raise ValueError("obsolete tool inputs")
        recorded = self.sql(
            "SELECT inputs FROM attempts WHERE id=? AND status='running'", (attempt,)
        ).fetchone()
        if not recorded or json.loads(recorded[0]) != refs:
            raise ValueError("tool must use the recorded action snapshot")
        key = encode({"tool": tool, "version": 1, "args": args, "state": refs})
        row = self.sql(
            "SELECT response FROM tools WHERE cache_key=? LIMIT 1", (key,)
        ).fetchone()
        response = row[0] if row else encode({k: self.current(k) for k in refs})
        self.sql(
            "INSERT INTO tools VALUES(?,?,?,?)", (attempt, key, response, bool(row))
        )
        self.log(f"{'reuse' if row else 'read'} {key}")
        return json.loads(response)

    def prepare(self, key, corrects=None):
        with self.transaction():
            version = self.heads()["itinerary"]
            existing = self.sql(
                "SELECT version,corrects FROM outbox WHERE key=?", (key,)
            ).fetchone()
            if existing and tuple(existing) != (version, corrects):
                raise ValueError("delivery key bound to different intent")
            if (
                corrects
                and not self.sql(
                    "SELECT 1 FROM corrections WHERE key=?", (corrects,)
                ).fetchone()
            ):
                raise ValueError("no correction needed")
            self.sql(
                "INSERT OR IGNORE INTO outbox VALUES(?,?,'pending',?,?,NULL)",
                (key, version, corrects, now()),
            )
            self.log(
                f"prepare send_itinerary {key} itinerary@{version} corrects={corrects}"
            )

    def commit(self, key):
        with self.transaction():
            version, status = self.sql(
                "SELECT version,status FROM outbox WHERE key=?", (key,)
            ).fetchone()
            if status == "committed":
                self.log(f"deduplicated {key}")
                return True
            if status != "pending" or not self.valid({"itinerary": version}):
                self.sql("UPDATE outbox SET status='invalid' WHERE key=?", (key,))
                self.log(f"reject stale delivery {key}")
                return False
            self.sql(
                "UPDATE outbox SET status='committed',committed=? WHERE key=?",
                (now(), key),
            )
            self.log(f"commit send_itinerary {key} itinerary@{version}")
            return True

    def replay(self, attempt):
        row = self.sql("SELECT calls FROM attempts WHERE id=?", (attempt,)).fetchone()
        if not row or not json.loads(row[0] or "[]"):
            raise ValueError("no recorded call")
        return json.loads(row[0])[-1]

    def trace(self):
        result = {"heads": self.heads()}
        for table in (
            "artifacts",
            "attempts",
            "events",
            "tools",
            "outbox",
            "corrections",
        ):
            rows = [dict(r) for r in self.sql(f"SELECT * FROM {table}")]
            for row in rows:
                for field in ("value", "inputs", "calls", "cache_key", "response"):
                    if row.get(field):
                        row[field] = json.loads(row[field])
            result[table] = rows
        return result
