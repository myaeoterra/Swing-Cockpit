#!/usr/bin/env python3
"""Safe SQLite operations for Swing Cockpit v3.3.x.

Examples (run with the cockpit stopped for restore):
  python /app/cockpit_ops.py verify --db /data/cockpit.db
  python /app/cockpit_ops.py backup --db /data/cockpit.db --out /data/backups
  python /app/cockpit_ops.py restore --db /data/cockpit.db --backup /data/backups/cockpit-...db --confirm <sha256>
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import sqlite3
import tempfile
from datetime import datetime
from pathlib import Path

import journal
import reliability


def logical_sha256(path: Path) -> str:
    """Hash SQLite's logical SQL dump so a restored copy can be compared to its backup."""
    digest = hashlib.sha256()
    con = sqlite3.connect(f"file:{path.resolve()}?mode=ro", uri=True, timeout=30)
    try:
        for line in con.iterdump():
            digest.update(line.encode("utf-8"))
            digest.update(b"\n")
    finally:
        con.close()
    return digest.hexdigest()


def verify(path: Path) -> dict:
    if not path.exists():
        raise FileNotFoundError(path)
    con = sqlite3.connect(f"file:{path.resolve()}?mode=ro", uri=True, timeout=30)
    try:
        integrity = con.execute("PRAGMA integrity_check").fetchone()[0]
        quick = con.execute("PRAGMA quick_check").fetchone()[0]
        user_version = con.execute("PRAGMA user_version").fetchone()[0]
        tables = {r[0]: con.execute(f'SELECT COUNT(*) FROM "{r[0]}"').fetchone()[0]
                  for r in con.execute("SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'")}
    finally:
        con.close()
    return {"path": str(path), "integrity": integrity, "quick_check": quick, "user_version": user_version,
            "size": path.stat().st_size, "sha256": journal.database_sha256(path),
            "logical_sha256": logical_sha256(path), "tables": tables}


def restore(db: Path, backup: Path, confirmation: str) -> dict:
    src = verify(backup)
    if src["integrity"] != "ok" or src["quick_check"] != "ok":
        raise RuntimeError("refusing restore: backup failed integrity checks")
    if confirmation.lower() != src["sha256"].lower():
        raise ValueError("--confirm must equal the full backup SHA-256 printed by verify")
    db.parent.mkdir(parents=True, exist_ok=True)
    safety = None
    if db.exists():
        current = verify(db)
        if current["integrity"] != "ok":
            raise RuntimeError("refusing restore over a corrupt destination; move it aside manually")
        safety = journal.backup_database(db, db.parent / "backups", "pre-restore")
    fd, tmp_name = tempfile.mkstemp(prefix=db.name + ".restore.", suffix=".tmp", dir=db.parent)
    os.close(fd)
    tmp = Path(tmp_name)
    try:
        source = sqlite3.connect(f"file:{backup.resolve()}?mode=ro", uri=True, timeout=30)
        target = sqlite3.connect(tmp)
        try:
            source.backup(target)
        finally:
            target.close(); source.close()
        restored = verify(tmp)
        if restored["integrity"] != "ok" or restored["quick_check"] != "ok":
            raise RuntimeError("temporary restored database failed integrity_check")
        if restored["logical_sha256"] != src["logical_sha256"] or restored["tables"] != src["tables"]:
            raise RuntimeError("temporary restored database does not logically match the selected backup")
        os.replace(tmp, db)
    finally:
        tmp.unlink(missing_ok=True)
    result = verify(db)
    result["pre_restore_backup"] = str(safety) if safety else None
    result["restored_from"] = str(backup)
    return result


def roundtrip(db: Path, out: Path) -> dict:
    """Create a real backup, restore it to an isolated path, compare it, then remove the copy."""
    source = verify(db)
    if source["integrity"] != "ok" or source["quick_check"] != "ok":
        raise RuntimeError("refusing round-trip check: source database failed integrity checks")
    backup = journal.backup_database(db, out, "v3341-roundtrip")
    backup_check = verify(backup)
    with tempfile.TemporaryDirectory(prefix="v3341-restore-check-", dir=out) as td:
        restored_path = Path(td) / "restored.db"
        restored = restore(restored_path, backup, backup_check["sha256"])
        if backup_check["logical_sha256"] != restored["logical_sha256"]:
            raise RuntimeError("backup/restore round-trip logical SHA-256 mismatch")
        if backup_check["tables"] != restored["tables"]:
            raise RuntimeError("backup/restore round-trip table-count mismatch")
        if backup_check["user_version"] != restored["user_version"]:
            raise RuntimeError("backup/restore round-trip schema-version mismatch")
    return {
        "ok": True,
        "source": source,
        "backup": backup_check,
        "restore_verified": True,
        "comparison": "logical_sha256 + table_counts + user_version + integrity_check + quick_check",
        "temporary_restore_removed": True,
        "manifest": str(backup.with_suffix(".json")),
    }


def main():
    ap = argparse.ArgumentParser(description="Swing Cockpit SQLite backup/restore protection")
    sub = ap.add_subparsers(dest="command", required=True)
    for name in ("verify", "backup", "migrate", "roundtrip"):
        p = sub.add_parser(name)
        p.add_argument("--db", type=Path, default=Path("cockpit.db"))
        if name in ("backup", "roundtrip"):
            p.add_argument("--out", type=Path, default=Path("backups"))
    p = sub.add_parser("restore")
    p.add_argument("--db", type=Path, default=Path("cockpit.db"))
    p.add_argument("--backup", type=Path, required=True)
    p.add_argument("--confirm", required=True, help="full SHA-256 of the backup")
    args = ap.parse_args()

    if args.command == "verify":
        result = verify(args.db)
    elif args.command == "backup":
        dest = journal.backup_database(args.db, args.out, "manual")
        result = verify(dest)
        result["manifest"] = str(dest.with_suffix(".json"))
    elif args.command == "migrate":
        changed = journal.ensure_schema(args.db, backup_before_migrate=True)
        result = verify(args.db)
        result["migration_applied"] = changed
    elif args.command == "roundtrip":
        result = roundtrip(args.db, args.out)
    else:
        result = restore(args.db, args.backup, args.confirm)
    print(json.dumps(result, indent=2, sort_keys=True))
    check = result.get("backup") if args.command == "roundtrip" else result
    if check.get("integrity") != "ok" or check.get("quick_check") != "ok":
        raise SystemExit(2)


if __name__ == "__main__":
    main()
