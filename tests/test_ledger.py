import copy
import io
import json
import tempfile
import unittest
from pathlib import Path
from stillwater import Ledger, Conflict, IntegrityError, verify_records


class LedgerTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.ledger = Ledger(Path(self.tmp.name) / "journal.db")

    def tearDown(self):
        self.ledger.close()
        self.tmp.cleanup()

    def append(self, key="a", stream="deploy", **kwargs):
        return self.ledger.append(stream, "updated", {"count": 1}, key=key, **kwargs)

    def test_stream_versions_and_global_chain(self):
        a = self.append()
        b = self.append("b", stream="build")
        c = self.append("c")
        self.assertEqual([a["version"], b["version"], c["version"]], [1, 1, 2])
        self.assertEqual(b["previous"], a["hash"])
        self.assertEqual(self.ledger.verify()["events"], 3)

    def test_optimistic_conflict_is_atomic(self):
        self.append(expected_version=0)
        with self.assertRaises(Conflict):
            self.append("b", expected_version=0)
        self.assertEqual(self.ledger.verify()["events"], 1)

    def test_idempotency_and_collision(self):
        self.assertEqual(self.append(), self.append(expected_version=0))
        with self.assertRaises(Conflict):
            self.ledger.append("deploy", "other", {}, key="a")

    def test_payload_tamper_detected(self):
        self.append()
        self.ledger.db.execute("UPDATE events SET payload='{}' WHERE seq=1")
        with self.assertRaises(IntegrityError):
            self.ledger.verify()

    def test_tail_deletion_requires_external_checkpoint(self):
        self.append()
        head = self.append("b")["hash"]
        self.ledger.db.execute("DELETE FROM events WHERE seq=2")
        self.assertEqual(self.ledger.verify()["events"], 1)
        with self.assertRaises(IntegrityError):
            self.ledger.verify(expected_head=head)

    def test_export_roundtrip_and_reorder(self):
        self.append()
        self.append("b")
        buffer = io.StringIO()
        proof = self.ledger.export(buffer)
        records = [json.loads(line) for line in buffer.getvalue().splitlines()]
        self.assertEqual(verify_records(records, expected_head=proof["head"]), proof)
        with self.assertRaises(IntegrityError):
            verify_records(list(reversed(records)))

    def test_projection_incremental_and_rebuild(self):
        reduce = lambda state, event: state + event["payload"]["count"]
        self.append()
        self.assertEqual(self.ledger.project("counts", reduce, 0)["state"], 1)
        self.append("b")
        self.assertEqual(self.ledger.project("counts", reduce, 0)["state"], 2)
        self.assertEqual(
            self.ledger.project("counts", reduce, 0, rebuild=True)["state"], 2
        )

    def test_projection_rollback(self):
        self.append()
        self.ledger.project("counts", lambda state, event: state + 1, 0)
        self.append("b")

        def broken(state, event):
            raise RuntimeError("reducer failed")

        with self.assertRaises(RuntimeError):
            self.ledger.project("counts", broken, 0)
        self.assertEqual(
            self.ledger.project("counts", lambda s, e: s + 1, 0)["state"], 2
        )

    def test_canonical_payload(self):
        first = self.ledger.append("x", "y", {"a": 1, "b": 2}, key="same")
        self.assertEqual(
            first, self.ledger.append("x", "y", {"b": 2, "a": 1}, key="same")
        )
