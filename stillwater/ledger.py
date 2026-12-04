import hashlib
import json
import sqlite3
from datetime import datetime, timezone

GENESIS = "0" * 64
FIELDS = ("seq", "stream", "version", "kind", "payload", "at", "key", "previous")


class Conflict(ValueError):
    pass


class IntegrityError(ValueError):
    pass


def canonical(value):
    return json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    )


def digest(record):
    body = {name: record[name] for name in FIELDS}
    return hashlib.sha256(canonical(body).encode("utf-8")).hexdigest()


def verify_records(records, *, expected_head=None):
    """Verify a full export starting at genesis; optionally pin an external head."""
    previous = GENESIS
    versions = {}
    keys = set()
    count = 0
    for record in records:
        count += 1
        try:
            if set(record) != set(FIELDS) | {"hash"}:
                raise IntegrityError("unexpected record fields")
            if type(record["seq"]) is not int or record["seq"] != count:
                raise IntegrityError("sequence gap or reorder")
            stream = record["stream"]
            version = versions.get(stream, 0) + 1
            if type(record["version"]) is not int or record["version"] != version:
                raise IntegrityError("stream version mismatch")
            if record["previous"] != previous:
                raise IntegrityError("broken hash link")
            if record["key"] in keys:
                raise IntegrityError("duplicate event key")
            if digest(record) != record["hash"]:
                raise IntegrityError("event hash mismatch")
            versions[stream] = version
            keys.add(record["key"])
            previous = record["hash"]
        except (KeyError, TypeError, ValueError) as exc:
            if isinstance(exc, IntegrityError):
                raise
            raise IntegrityError("malformed event at sequence " + str(count)) from exc
    if expected_head is not None and previous != expected_head:
        raise IntegrityError(
            "head differs from pinned checkpoint; possible truncation or rewrite"
        )
    return {"events": count, "streams": len(versions), "head": previous}


class Ledger:
    def __init__(self, path):
        self.db = sqlite3.connect(path, isolation_level=None, timeout=10)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.executescript("""
        CREATE TABLE IF NOT EXISTS events (
          seq INTEGER PRIMARY KEY, stream TEXT NOT NULL, version INTEGER NOT NULL,
          kind TEXT NOT NULL, payload TEXT NOT NULL, at TEXT NOT NULL,
          key TEXT NOT NULL UNIQUE, previous TEXT NOT NULL, hash TEXT NOT NULL,
          UNIQUE(stream,version)
        );
        CREATE INDEX IF NOT EXISTS event_stream ON events(stream,version);
        CREATE TABLE IF NOT EXISTS projections (
          name TEXT PRIMARY KEY, cursor INTEGER NOT NULL, state TEXT NOT NULL
        );
        """)

    def close(self):
        self.db.close()

    @staticmethod
    def _decode(row):
        record = dict(row)
        record["payload"] = json.loads(record["payload"])
        return record

    def append(self, stream, kind, payload, *, key, expected_version=None):
        if not all(isinstance(s, str) and s.strip() for s in (stream, kind, key)):
            raise ValueError("stream, kind, and key must be nonempty strings")
        encoded = canonical(payload)
        self.db.execute("BEGIN IMMEDIATE")
        try:
            existing = self.db.execute(
                "SELECT * FROM events WHERE key=?", (key,)
            ).fetchone()
            if existing:
                if (existing["stream"], existing["kind"], existing["payload"]) != (
                    stream,
                    kind,
                    encoded,
                ):
                    raise Conflict("idempotency key was used for a different event")
                self.db.execute("COMMIT")
                return self._decode(existing)
            version = self.db.execute(
                "SELECT coalesce(max(version),0) FROM events WHERE stream=?", (stream,)
            ).fetchone()[0]
            if expected_version is not None and expected_version != version:
                raise Conflict(
                    f"expected stream version {expected_version}, found {version}"
                )
            tail = self.db.execute(
                "SELECT seq,hash FROM events ORDER BY seq DESC LIMIT 1"
            ).fetchone()
            record = {
                "seq": tail["seq"] + 1 if tail else 1,
                "stream": stream,
                "version": version + 1,
                "kind": kind,
                "payload": json.loads(encoded),
                "at": datetime.now(timezone.utc).isoformat(),
                "key": key,
                "previous": tail["hash"] if tail else GENESIS,
            }
            record["hash"] = digest(record)
            self.db.execute(
                "INSERT INTO events VALUES(?,?,?,?,?,?,?,?,?)",
                tuple(encoded if name == "payload" else record[name] for name in FIELDS)
                + (record["hash"],),
            )
            self.db.execute("COMMIT")
            return record
        except BaseException:
            self.db.execute("ROLLBACK")
            raise

    def events(self, *, stream=None, after=0):
        query = "SELECT * FROM events WHERE seq>?"
        args = [after]
        if stream is not None:
            query += " AND stream=?"
            args.append(stream)
        return [
            self._decode(row) for row in self.db.execute(query + " ORDER BY seq", args)
        ]

    def verify(self, *, expected_head=None):
        return verify_records(self.events(), expected_head=expected_head)

    def project(self, name, reducer, initial, *, rebuild=False):
        """Atomically checkpoint a pure reducer. Reducers must not perform I/O."""
        self.db.execute("BEGIN IMMEDIATE")
        try:
            row = (
                None
                if rebuild
                else self.db.execute(
                    "SELECT * FROM projections WHERE name=?", (name,)
                ).fetchone()
            )
            cursor = row["cursor"] if row else 0
            state = json.loads(row["state"]) if row else json.loads(canonical(initial))
            for event in self.events(after=cursor):
                state = reducer(state, event)
                cursor = event["seq"]
            encoded = canonical(state)
            self.db.execute(
                "INSERT OR REPLACE INTO projections VALUES(?,?,?)",
                (name, cursor, encoded),
            )
            self.db.execute("COMMIT")
            return {"cursor": cursor, "state": json.loads(encoded)}
        except BaseException:
            self.db.execute("ROLLBACK")
            raise

    def export(self, destination):
        records = self.events()
        proof = verify_records(records)
        for record in records:
            destination.write(canonical(record) + "\n")
        return proof
