from __future__ import annotations

import sqlite3
import sys
import tempfile
import unittest
from pathlib import Path

APP = Path(__file__).resolve().parents[1] / "app"
sys.path.insert(0, str(APP))

import cockpit_ops
import release
import swing_cockpit as cockpit


class ReleaseAndOperationsTests(unittest.TestCase):
    def _sample_db(self, path: Path) -> None:
        con = sqlite3.connect(path)
        try:
            con.executescript(
                """
                PRAGMA user_version=332;
                CREATE TABLE watchlist(symbol TEXT PRIMARY KEY, status TEXT NOT NULL, note TEXT);
                CREATE TABLE trades(id INTEGER PRIMARY KEY, symbol TEXT NOT NULL, qty INTEGER NOT NULL);
                INSERT INTO watchlist VALUES ('AAPL.US','WATCH','sample');
                INSERT INTO watchlist VALUES ('MSFT.US','REVIEW','sample 2');
                INSERT INTO trades(symbol,qty) VALUES ('AAPL.US',10);
                """
            )
            con.commit()
        finally:
            con.close()

    def test_release_identifier_is_visible_and_consistent(self):
        self.assertEqual(release.RELEASE_VERSION, "3.3.4.1")
        self.assertEqual(cockpit.VERSION, "V3.3.4.1")
        page = cockpit.Handler._simple(None, "Test", "<p>body</p>")
        self.assertIn("Swing Cockpit V3.3.4.1", page)
        self.assertEqual(release.release_info()["sqlite_schema"], 332)

    def test_backup_restore_roundtrip_is_logically_identical(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            db = root / "cockpit.db"
            backups = root / "backups"
            backups.mkdir()
            self._sample_db(db)
            result = cockpit_ops.roundtrip(db, backups)
            self.assertTrue(result["ok"])
            self.assertTrue(result["restore_verified"])
            self.assertTrue(result["temporary_restore_removed"])
            self.assertEqual(result["backup"]["logical_sha256"], result["source"]["logical_sha256"])
            self.assertEqual(result["backup"]["tables"], {"trades": 1, "watchlist": 2})
            self.assertTrue(Path(result["backup"]["path"]).exists())
            self.assertTrue(Path(result["manifest"]).exists())

    def test_restore_rejects_wrong_confirmation_hash(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            source = root / "source.db"
            target = root / "target.db"
            self._sample_db(source)
            with self.assertRaisesRegex(ValueError, "full backup SHA-256"):
                cockpit_ops.restore(target, source, "0" * 64)
            self.assertFalse(target.exists())

    def test_v34_application_and_test_modules_are_absent(self):
        banned_app = ["main.py", "models.py", "db.py", "research.py", "schemas.py",
                      "services.py", "strategy.py", "worker.py", "build_research_history.py"]
        self.assertEqual([name for name in banned_app if (APP / name).exists()], [])
        tests = Path(__file__).resolve().parent
        banned_tests = ["conftest.py", "test_api.py", "test_research.py", "test_strategy.py", "test_trades.py"]
        self.assertEqual([name for name in banned_tests if (tests / name).exists()], [])


if __name__ == "__main__":
    unittest.main()
