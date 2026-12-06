

import csv
import fnmatch
import hashlib
import io
import json
import os
import re
import sqlite3
import tempfile
from collections import Counter
from dataclasses import dataclass, asdict
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Iterator
import time
import tracemalloc
import mysql.connector
from mysql.connector import Error


PIPELINE_NAME = "visit_ingestion"
ALLOWED_TARGETS = {"visit_fact"}
ALLOWED_KEYS = {"visit_id"}
REQUIRED_COLUMNS = ["visit_id", "member_id", "visit_date", "amount", "updated_at"]
DECIMAL_RE = re.compile(r"^\+?(?:\d+(?:\.\d*)?|\.\d+)$")
MAX_AMOUNT = Decimal("9999999999.99")


@dataclass
class Counts:
    rows_read: int = 0
    valid_rows: int = 0
    accepted_candidates: int = 0
    inserted: int = 0
    updated: int = 0
    stale: int = 0
    unchanged: int = 0
    duplicates_superseded: int = 0
    rejects: int = 0

    @property
    def rows_loaded(self):
        return self.inserted + self.updated

def start_performance_monitor():
    tracemalloc.start()
    return time.perf_counter()


def stop_performance_monitor(start_time):
    elapsed = time.perf_counter() - start_time

    current_memory, peak_memory = tracemalloc.get_traced_memory()
    tracemalloc.stop()

    print("\n========== PERFORMANCE REPORT ==========")
    print(f"Elapsed time       : {elapsed:.2f} seconds")
    print(f"Current memory     : {current_memory / (1024 * 1024):.2f} MB")
    print(f"Peak memory        : {peak_memory / (1024 * 1024):.2f} MB")
    print("========================================")
def mysql_config():
    return {
        "host": os.getenv("MYSQL_HOST", "127.0.0.1"),
        "port": int(os.getenv("MYSQL_PORT", "3306")),
        "user": os.getenv("MYSQL_USER", "root"),
        "password": os.getenv("MYSQL_PASSWORD", "Jishna@1999"),
        "database": os.getenv("MYSQL_DATABASE", "visit_ingestion"),
        "autocommit": False,
    }


def connect():
    return mysql.connector.connect(**mysql_config())


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def csv_line(fields) -> str:
    buf = io.StringIO()
    csv.writer(buf, lineterminator="").writerow(fields)
    return buf.getvalue()[:1000]


def validate(row: dict):
    """Return normalized record or a useful validation reason."""
    visit_id = (row.get("visit_id") or "").strip()
    member_id = (row.get("member_id") or "").strip()
    if not visit_id:
        return None, "visit_id is required"
    if len(visit_id) > 20:
        return None, "visit_id exceeds VARCHAR(20)"
    if not member_id:
        return None, "member_id is required"
    if len(member_id) > 20:
        return None, "member_id exceeds VARCHAR(20)"

    date_text = (row.get("visit_date") or "").strip()
    try:
        visit_date = datetime.strptime(date_text, "%Y-%m-%d").date()
        if visit_date.isoformat() != date_text:
            raise ValueError
    except ValueError:
        return None, "visit_date must be a real YYYY-MM-DD date"

    amount_text = (row.get("amount") or "").strip()
    if not DECIMAL_RE.fullmatch(amount_text):
        return None, "amount must be a finite nonnegative decimal"
    try:
        amount = Decimal(amount_text)
    except InvalidOperation:
        return None, "amount is not a valid decimal"
    if not amount.is_finite() or amount < 0:
        return None, "amount must be finite and nonnegative"
    if amount > MAX_AMOUNT or amount.quantize(Decimal("0.01")) != amount:
        return None, "amount does not fit DECIMAL(12,2) without rounding"
    amount = amount.quantize(Decimal("0.01"))

    updated_text = (row.get("updated_at") or "").strip()
    try:
        updated_at = datetime.strptime(updated_text, "%Y-%m-%d %H:%M:%S")
        if updated_at.strftime("%Y-%m-%d %H:%M:%S") != updated_text:
            raise ValueError
    except ValueError:
        return None, "updated_at must be a real YYYY-MM-DD HH:MM:SS timestamp"

    normalized = {
        "visit_id": visit_id,
        "member_id": member_id,
        "visit_date": visit_date.isoformat(),
        "amount": format(amount, ".2f"),
        "updated_at": updated_at.strftime("%Y-%m-%d %H:%M:%S"),
    }
    normalized["canonical"] = json.dumps(
        [normalized[k] for k in REQUIRED_COLUMNS], separators=(",", ":")
    )
    return normalized, None


def get_pipeline_config(conn):
    cur = conn.cursor(dictionary=True)
    cur.execute(
        """SELECT source_dir, file_pattern, target_table, key_column, is_active
           FROM pipeline_config WHERE pipeline_name=%s""",
        (PIPELINE_NAME,),
    )
    config = cur.fetchone()
    cur.close()
    if not config or not config["is_active"]:
        raise RuntimeError("Active visit_ingestion configuration was not found")
    # Never interpolate arbitrary config strings into SQL.
    if config["target_table"] not in ALLOWED_TARGETS:
        raise RuntimeError(f"Unsupported target_table: {config['target_table']}")
    if config["key_column"] not in ALLOWED_KEYS:
        raise RuntimeError(f"Unsupported key_column: {config['key_column']}")
    return config


def get_prior_watermark(conn, filename):
    cur = conn.cursor(dictionary=True)
    cur.execute(
        """SELECT status, checksum_sha256 FROM file_watermark
           WHERE pipeline_name=%s AND file_name=%s""",
        (PIPELINE_NAME, filename),
    )
    result = cur.fetchone()
    cur.close()
    return result


def add_reject(cur, filename, visit_id, raw, reason):
    cur.execute(
        """INSERT INTO visit_reject
           (source_file, visit_id, raw_line, reject_reason, rejected_at)
           VALUES (%s,%s,%s,%s,%s)""",
        (filename, visit_id or None, raw[:1000], reason[:255], datetime.now()),
    )


def create_stage():
    handle = tempfile.NamedTemporaryFile(prefix="visit_stage_", suffix=".sqlite", delete=False)
    handle.close()
    db = sqlite3.connect(handle.name)
    db.execute("""
        CREATE TABLE staged (
          row_id INTEGER PRIMARY KEY AUTOINCREMENT,
          visit_id TEXT NOT NULL,
          member_id TEXT NOT NULL,
          visit_date TEXT NOT NULL,
          amount TEXT NOT NULL,
          updated_at TEXT NOT NULL,
          canonical TEXT NOT NULL
        )
    """)
    db.execute("CREATE INDEX idx_stage_key_time ON staged(visit_id, updated_at)")
    return db, Path(handle.name)


def stream_into_stage(path, stage, cur, filename, counts, batch_size):
    """Read CSV incrementally; raw rows are never accumulated as a full list."""
    pending = []
    reject_pending = []
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle)
        if reader.fieldnames is None:
            return
        if reader.fieldnames != REQUIRED_COLUMNS:
            raise ValueError(
                f"Unexpected CSV header. Expected {REQUIRED_COLUMNS}, got {reader.fieldnames}"
            )
        for row in reader:
            counts.rows_read += 1
            fields = [row.get(c, "") or "" for c in REQUIRED_COLUMNS]
            raw = csv_line(fields)
            normalized, reason = validate(row)
            if reason:
                counts.rejects += 1
                reject_pending.append((filename, (row.get("visit_id") or "")[:20] or None,
                                       raw, reason, datetime.now()))
            else:
                counts.valid_rows += 1
                pending.append((
                    normalized["visit_id"], normalized["member_id"],
                    normalized["visit_date"], normalized["amount"],
                    normalized["updated_at"], normalized["canonical"]
                ))
            if len(pending) >= batch_size:
                stage.executemany(
                    """INSERT INTO staged
                       (visit_id,member_id,visit_date,amount,updated_at,canonical)
                       VALUES (?,?,?,?,?,?)""", pending
                )
                stage.commit()
                pending.clear()
            if len(reject_pending) >= batch_size:
                cur.executemany(
                    """INSERT INTO visit_reject
                       (source_file,visit_id,raw_line,reject_reason,rejected_at)
                       VALUES (%s,%s,%s,%s,%s)""", reject_pending
                )
                reject_pending.clear()
    if pending:
        stage.executemany(
            """INSERT INTO staged
               (visit_id,member_id,visit_date,amount,updated_at,canonical)
               VALUES (?,?,?,?,?,?)""", pending
        )
        stage.commit()
    if reject_pending:
        cur.executemany(
            """INSERT INTO visit_reject
               (source_file,visit_id,raw_line,reject_reason,rejected_at)
               VALUES (%s,%s,%s,%s,%s)""", reject_pending
        )


def process_stage(stage, cur, filename, counts):
    """Resolve global duplicates/conflicts from disk-backed staging."""
    keys = stage.execute("SELECT DISTINCT visit_id FROM staged ORDER BY visit_id")
    for (visit_id,) in keys:
        latest = stage.execute(
            "SELECT MAX(updated_at) FROM staged WHERE visit_id=?", (visit_id,)
        ).fetchone()[0]
        latest_rows = stage.execute(
            """SELECT member_id,visit_date,amount,updated_at,canonical
               FROM staged WHERE visit_id=? AND updated_at=?
               ORDER BY row_id""", (visit_id, latest)
        ).fetchall()
        total = stage.execute(
            "SELECT COUNT(*) FROM staged WHERE visit_id=?", (visit_id,)
        ).fetchone()[0]
        distinct_latest = {r[4] for r in latest_rows}
        if len(distinct_latest) > 1:
            # All distinct/latest-timestamp rows are rejected; older copies are superseded.
            counts.duplicates_superseded += total - len(latest_rows)
            counts.rejects += len(latest_rows)
            for rec in latest_rows:
                add_reject(cur, filename, visit_id,
                           csv_line([visit_id, rec[0], rec[1], rec[2], rec[3]]),
                           "conflicting records share the latest updated_at within file")
            continue

        counts.duplicates_superseded += total - 1
        rec = latest_rows[0]
        member_id, visit_date, amount, updated_at, _ = rec
        counts.accepted_candidates += 1

        cur.execute(
            """SELECT member_id,visit_date,amount,updated_at
               FROM visit_fact WHERE visit_id=%s FOR UPDATE""", (visit_id,)
        )
        existing = cur.fetchone()
        loaded_at = datetime.now()
        if existing is None:
            cur.execute(
                """INSERT INTO visit_fact
                   (visit_id,member_id,visit_date,amount,updated_at,source_file,loaded_at)
                   VALUES (%s,%s,%s,%s,%s,%s,%s)""",
                (visit_id, member_id, visit_date, amount, updated_at, filename, loaded_at),
            )
            counts.inserted += 1
            write_history(cur, visit_id, member_id, visit_date, amount,
                          updated_at, filename, loaded_at)
            continue

        old_member, old_date, old_amount, old_updated = existing
        incoming_updated = datetime.strptime(updated_at, "%Y-%m-%d %H:%M:%S")
        if incoming_updated > old_updated:
            cur.execute(
                """UPDATE visit_fact SET member_id=%s,visit_date=%s,amount=%s,
                   updated_at=%s,source_file=%s,loaded_at=%s WHERE visit_id=%s""",
                (member_id, visit_date, amount, updated_at, filename, loaded_at, visit_id),
            )
            counts.updated += 1
            write_history(cur, visit_id, member_id, visit_date, amount,
                          updated_at, filename, loaded_at)
        elif incoming_updated < old_updated:
            counts.stale += 1
        elif (old_member, str(old_date), Decimal(str(old_amount)).quantize(Decimal("0.01"))) == (
            member_id, visit_date, Decimal(amount)
        ):
            counts.unchanged += 1
        else:
            counts.rejects += 1
            add_reject(cur, filename, visit_id,
                       csv_line([visit_id, member_id, visit_date, amount, updated_at]),
                       "equal updated_at conflicts with existing visit_fact values")


def write_history(cur, visit_id, member_id, visit_date, amount, updated_at, filename, loaded_at):
    cur.execute(
        """INSERT INTO visit_history
           (visit_id,member_id,visit_date,amount,updated_at,source_file,loaded_at)
           VALUES (%s,%s,%s,%s,%s,%s,%s)""",
        (visit_id, member_id, visit_date, amount, updated_at, filename, loaded_at),
    )


def process_file(conn, path, batch_size=1000):
    filename = path.name
    checksum = sha256_file(path)
    prior = get_prior_watermark(conn, filename)
    if prior:
        if prior["checksum_sha256"] == checksum and prior["status"] == "SUCCESS":
            print(f"SKIP {filename}: unchanged successful file (sha256={checksum})")
            return "SKIPPED"
        raise RuntimeError(
            f"INTEGRITY ERROR: {filename} was previously successful but its checksum changed"
        )

    counts = Counts()
    stage, stage_path = create_stage()
    try:
        # conn.start_transaction()
        cur = conn.cursor()
        stream_into_stage(path, stage, cur, filename, counts, batch_size)
        process_stage(stage, cur, filename, counts)

        # Atomic success marker: only committed with all data changes.
        cur.execute(
            """INSERT INTO file_watermark
               (pipeline_name,file_name,status,checksum_sha256,rows_read,valid_rows,
                accepted_candidates,rows_loaded,rows_rejected,inserted,updated,stale,
                unchanged,duplicates_superseded,processed_at)
               VALUES (%s,%s,'SUCCESS',%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
            (PIPELINE_NAME, filename, checksum, counts.rows_read, counts.valid_rows,
             counts.accepted_candidates, counts.rows_loaded, counts.rejects,
             counts.inserted, counts.updated, counts.stale, counts.unchanged,
             counts.duplicates_superseded, datetime.now()),
        )
        conn.commit()
        cur.close()
        print(f"SUCCESS {filename}: {json.dumps(asdict(counts), sort_keys=True)}")
        return counts
    except Exception:
        conn.rollback()
        raise
    finally:
        stage.close()
        try:
            stage_path.unlink()
        except OSError:
            pass

def run(input_dir=None, batch_size=1000):
    con = connect()
    try:
        config = get_pipeline_config(con)
        source_dir = Path(input_dir or config["source_dir"])
        paths = sorted(
            p for p in source_dir.iterdir()
            if p.is_file() and fnmatch.fnmatch(p.name, config["file_pattern"])
        )
        for path in paths:
            process_file(con, path, batch_size=batch_size)
        if not paths:
            print("No matching input files found.")
    finally:
        con.close()


def main():
    #To calculate the performance of 1 lakh records timer starts here 
    performance_start = start_performance_monitor()
    input_dir = os.path.abspath("inbox")
    batch_size=1000
    run(input_dir,batch_size)
    #timer ends
    stop_performance_monitor(performance_start)


if __name__ == "__main__":
    main()
