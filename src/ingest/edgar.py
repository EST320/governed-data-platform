"""Download SEC EDGAR Financial Statement Data Sets and land them as Parquet.

Raw layout (Hive-style partitions, one file per table per quarter):

    data/raw/<table>/year=YYYY/quarter=Q/part-0.parquet

Design choices:
- Idempotent: re-running a quarter overwrites that partition only, so a rerun
  never duplicates rows and never touches other quarters.
- Raw means raw: every column is landed as string. Typing and cleaning belong
  to the transform layer, where they can be tested and changed without
  re-downloading anything.
- Each landed file gets two lineage columns, _source_file and _ingested_at,
  so any row can be traced back to the archive it came from.
- Lines with too many fields are never dropped silently. If the extra tab sits
  inside a double-quoted field the line is repaired; otherwise it is rejected.
  Both kinds are written, as the original line, to

      data/malformed/<table>/year=YYYY/quarter=Q/part-0.parquet
"""

from __future__ import annotations

import argparse
import io
import logging
import os
import time
import zipfile
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import requests

log = logging.getLogger("ingest.edgar")

BASE_URL = "https://www.sec.gov/files/dera/data/financial-statement-data-sets"
TABLES = ("sub", "num", "tag")


def quarter_name(year: int, quarter: int) -> str:
    if quarter not in (1, 2, 3, 4):
        raise ValueError(f"quarter must be 1-4, got {quarter}")
    if year < 2009:
        raise ValueError("EDGAR financial statement data sets start in 2009")
    return f"{year}q{quarter}"


def download(year: int, quarter: int, dest_dir: Path, user_agent: str,
             retries: int = 3, backoff: float = 5.0) -> Path:
    """Download one quarterly archive. Skips the download if the file exists."""
    name = quarter_name(year, quarter)
    dest_dir.mkdir(parents=True, exist_ok=True)
    target = dest_dir / f"{name}.zip"
    if target.exists() and zipfile.is_zipfile(target):
        log.info("archive %s already present, skipping download", target.name)
        return target

    url = f"{BASE_URL}/{name}.zip"
    headers = {"User-Agent": user_agent}
    for attempt in range(1, retries + 1):
        try:
            log.info("downloading %s (attempt %d/%d)", url, attempt, retries)
            with requests.get(url, headers=headers, stream=True, timeout=120) as r:
                r.raise_for_status()
                tmp = target.with_suffix(".part")
                with open(tmp, "wb") as fh:
                    for chunk in r.iter_content(chunk_size=1 << 20):
                        fh.write(chunk)
            tmp.replace(target)  # atomic: a half-written file never looks complete
            return target
        except requests.RequestException as exc:
            log.warning("download failed: %s", exc)
            if attempt == retries:
                raise
            time.sleep(backoff * attempt)
    raise RuntimeError("unreachable")


def merge_quoted_tabs(fields: list[str], n_columns: int) -> list[str] | None:
    """Rejoin a double-quoted field that was split by a tab inside it.

    Returns the repaired fields, or None if that does not give exactly
    n_columns. There is no guessing: without quotes around the tab, nothing in
    the line says which column the extra field belongs to.
    """
    merged: list[str] = []
    i = 0
    while i < len(fields):
        field = fields[i]
        i += 1
        if field.startswith('"'):
            # An odd number of quotes means the quoted field is still open.
            while field.count('"') % 2 and i < len(fields):
                field += "\t" + fields[i]
                i += 1
            if field.count('"') % 2:
                return None  # a stray quote, not a quoted field
        merged.append(field)
    return merged if len(merged) == n_columns else None


class _WellFormedLines(io.RawIOBase):
    """Byte stream of an EDGAR table without its over-long lines.

    pandas aborts the whole file on a line with too many fields, or can drop
    the line, which would break the row count. This sets such lines aside in
    `overlong` while streaming, so a multi-GB table never has to fit in memory
    twice.
    """

    def __init__(self, fh) -> None:
        self._lines = iter(fh)
        self._header = next(self._lines, b"").rstrip(b"\r\n")
        self.columns = self._header.decode("utf-8").split("\t")
        self.overlong: list[tuple[int, str]] = []  # (line number in the file, line)
        self.n_lines = 0                            # data lines, blank ones excluded
        self._buffer = self._header + b"\n"
        self._line_no = 1

    def readable(self) -> bool:
        return True

    def readinto(self, target) -> int:
        max_tabs = len(self.columns) - 1
        while not self._buffer:
            chunk = []
            size = 0
            for line in self._lines:
                self._line_no += 1
                line = line.rstrip(b"\r\n")
                if not line:
                    continue
                self.n_lines += 1
                if line.count(b"\t") > max_tabs:
                    self.overlong.append((self._line_no, line.decode("utf-8", "replace")))
                    continue
                chunk.append(line)
                size += len(line)
                if size >= 1 << 20:
                    break
            else:
                if not chunk:
                    return 0
            if chunk:
                self._buffer = b"\n".join(chunk) + b"\n"
        n = min(len(target), len(self._buffer))
        target[:n] = self._buffer[:n]
        self._buffer = self._buffer[n:]
        return n


def read_table(fh) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Parse one EDGAR table. Returns (rows, malformed lines).

    Every data line of the file ends up in rows, or in malformed with
    action = 'rejected'. Lines with action = 'repaired' are in both.
    """
    lines = _WellFormedLines(fh)
    df = pd.read_csv(
        io.BufferedReader(lines, buffer_size=1 << 20),
        sep="\t", dtype=str, keep_default_na=False,
        encoding="utf-8", encoding_errors="replace", lineterminator="\n",
        quoting=3,  # csv.QUOTE_NONE: EDGAR text fields contain stray quotes
    )
    repaired, malformed = [], []
    for line_no, text in lines.overlong:
        fields = text.split("\t")
        fixed = merge_quoted_tabs(fields, len(lines.columns))
        if fixed is not None:
            repaired.append(fixed)
        malformed.append((line_no, len(fields), "rejected" if fixed is None else "repaired", text))
    if repaired:
        df = pd.concat([df, pd.DataFrame(repaired, columns=df.columns, dtype=str)], ignore_index=True)
    rejected = len(malformed) - len(repaired)
    if len(df) + rejected != lines.n_lines:
        raise RuntimeError(f"row count mismatch: {lines.n_lines} lines read, "
                           f"{len(df)} rows + {rejected} rejected")
    return df, pd.DataFrame(malformed, columns=["line_no", "n_fields", "action", "raw_line"])


def _write_partition(df: pd.DataFrame, root: Path, table: str, year: int, quarter: int) -> None:
    """Replace one partition and nothing else."""
    part_dir = root / table / f"year={year}" / f"quarter={quarter}"
    for old in part_dir.glob("*.parquet"):
        old.unlink()
    part_dir.mkdir(parents=True, exist_ok=True)
    df.to_parquet(part_dir / "part-0.parquet", index=False)


def land(archive: Path, raw_root: Path, year: int, quarter: int) -> dict[str, int]:
    """Extract sub/num/tag from an archive and write them as Parquet partitions.

    Returns row counts per table, which the caller can log or check.
    """
    counts: dict[str, int] = {}
    ingested_at = datetime.now(timezone.utc).isoformat(timespec="seconds")
    with zipfile.ZipFile(archive) as zf:
        members = set(zf.namelist())
        for table in TABLES:
            member = f"{table}.txt"
            if member not in members:
                raise FileNotFoundError(f"{member} missing from {archive.name}")
            with zf.open(member) as fh:
                df, malformed = read_table(fh)
            for frame in (df, malformed):
                frame["_source_file"] = f"{archive.name}/{member}"
                frame["_ingested_at"] = ingested_at

            _write_partition(df, raw_root, table, year, quarter)
            _write_partition(malformed, raw_root.parent / "malformed", table, year, quarter)
            if len(malformed):
                log.warning("%s %dQ%d: %d malformed lines %s", table, year, quarter,
                            len(malformed), malformed["action"].value_counts().to_dict())
            counts[table] = len(df)
            log.info("landed %s %dQ%d: %d rows", table, year, quarter, len(df))
    return counts


def main() -> None:
    parser = argparse.ArgumentParser(description="Ingest one EDGAR quarter.")
    parser.add_argument("--year", type=int, required=True)
    parser.add_argument("--quarter", type=int, required=True)
    parser.add_argument("--data-dir", type=Path, default=Path("data"))
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    user_agent = os.environ.get("SEC_USER_AGENT")
    if not user_agent:
        raise SystemExit("Set SEC_USER_AGENT, e.g. 'Your Name you@example.com' (see .env.example)")

    archive = download(args.year, args.quarter, args.data_dir / "archives", user_agent)
    counts = land(archive, args.data_dir / "raw", args.year, args.quarter)
    log.info("done: %s", counts)


if __name__ == "__main__":
    main()
