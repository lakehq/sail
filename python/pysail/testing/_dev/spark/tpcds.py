# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

import ctypes
import hashlib
import json
import os
import re
import struct
import sys
import tarfile
from dataclasses import dataclass
from pathlib import Path

import pysail
from pysail.testing.spark.utils.plan import normalize_plan_text

PARQUET_MAGIC = b"PAR1"
FSCTL_SET_SPARSE = 0x000900C4
SPARSE_CHECK_MIN_LOGICAL_BYTES = 16 * 1024 * 1024

DEFAULT_SF3000_SPARSE_ARCHIVE = Path(__file__).resolve().parent / "data" / "tpcds_sf3000_sparse.tar.xz"

_FILE_GROUPS_RE = re.compile(r"file_groups=\{(\d+\s+groups?):\s*(\[.*?\])\}(?=,|\s|$)")
_PARQUET_SLICE_RE = re.compile(r"([^,\[\]\s/\\]+\.parquet)(:\d+\.\.\d+)?")


class SparseFileUnsupportedError(RuntimeError):
    """Raised when the target filesystem cannot materialize sparse files without zero-filling."""


@dataclass(frozen=True)
class SparseTpcdsDataset:
    scale_factor: float
    directory: Path
    tables: tuple[str, ...]


def _mark_windows_handle_sparse(file_obj) -> None:
    import msvcrt  # noqa: PLC0415

    handle = msvcrt.get_osfhandle(file_obj.fileno())
    bytes_returned = ctypes.c_ulong(0)
    ok = ctypes.windll.kernel32.DeviceIoControl(  # type: ignore[attr-defined]
        ctypes.c_void_p(handle),
        FSCTL_SET_SPARSE,
        None,
        0,
        None,
        0,
        ctypes.byref(bytes_returned),
        None,
    )
    if not ok:
        msg = "Windows DeviceIoControl(FSCTL_SET_SPARSE) failed on temporary directory"
        raise SparseFileUnsupportedError(msg)


def _verify_sparse_parquet_stat(path: Path, *, logical_bytes: int) -> None:
    st = path.stat()
    if st.st_size != logical_bytes:
        msg = f"Sparse file {path} reported st_size={st.st_size}, expected {logical_bytes}"
        raise RuntimeError(msg)

    if hasattr(st, "st_blocks") and logical_bytes >= SPARSE_CHECK_MIN_LOGICAL_BYTES:
        allocated_bytes = st.st_blocks * 512
        if allocated_bytes >= logical_bytes:
            msg = (
                f"Filesystem materialized dense blocks for {path.name} "
                f"(allocated={allocated_bytes}, logical={logical_bytes})"
            )
            raise SparseFileUnsupportedError(msg)


def _write_sparse_parquet_file(path: Path, *, logical_bytes: int, footer: bytes) -> None:
    footer_len = len(footer)
    if logical_bytes < len(PARQUET_MAGIC) + footer_len:
        msg = f"Invalid sparse Parquet size for {path.name}: logical_bytes={logical_bytes}, footer_len={footer_len}"
        raise ValueError(msg)
    if footer[-4:] != PARQUET_MAGIC:
        msg = f"Invalid Parquet footer magic for {path.name}"
        raise ValueError(msg)
    (metadata_len,) = struct.unpack("<I", footer[-8:-4])
    if metadata_len + 8 != footer_len:
        msg = f"Parquet footer length mismatch for {path.name}: {metadata_len + 8} != {footer_len}"
        raise ValueError(msg)

    try:
        with path.open("wb") as f:
            if sys.platform == "win32":
                _mark_windows_handle_sparse(f)
            f.write(PARQUET_MAGIC)
            f.seek(logical_bytes - footer_len)
            f.write(footer)

        _verify_sparse_parquet_stat(path, logical_bytes=logical_bytes)
    except BaseException:
        if path.exists():
            path.unlink(missing_ok=True)
        raise


def materialize_sparse_tpcds_dataset(
    output_dir: Path,
    archive_path: Path = DEFAULT_SF3000_SPARSE_ARCHIVE,
) -> SparseTpcdsDataset:
    """Materialize sparse footer-only TPC-DS Parquet files from a compressed .tar.xz archive."""
    output_dir.mkdir(parents=True, exist_ok=True)
    with tarfile.open(archive_path, mode="r:xz") as tar:
        manifest_member = tar.extractfile("manifest.json")
        if manifest_member is None:
            msg = f"Archive {archive_path} is missing manifest.json"
            raise ValueError(msg)
        manifest = json.loads(manifest_member.read().decode("utf-8"))

        table_names: list[str] = []
        for entry in manifest["tables"]:
            table = str(entry["table"])
            logical_bytes = int(entry["logical_bytes"])
            expected_footer_len = int(entry["footer_bytes"])
            expected_sha256 = str(entry["footer_sha256"])
            footer_member_path = str(entry["footer_path"])

            footer_file = tar.extractfile(footer_member_path)
            if footer_file is None:
                msg = f"Archive {archive_path} is missing {footer_member_path}"
                raise ValueError(msg)
            footer = footer_file.read()
            if len(footer) != expected_footer_len:
                msg = f"Footer byte length mismatch for {table}: {len(footer)} != {expected_footer_len}"
                raise ValueError(msg)
            if hashlib.sha256(footer).hexdigest() != expected_sha256:
                msg = f"Footer SHA-256 mismatch for {table}"
                raise ValueError(msg)

            out_file = output_dir / f"{table}.parquet"
            _write_sparse_parquet_file(out_file, logical_bytes=logical_bytes, footer=footer)
            table_names.append(table)

    return SparseTpcdsDataset(
        scale_factor=float(manifest["scale_factor"]),
        directory=output_dir,
        tables=tuple(table_names),
    )


def read_tpcds_sql_statements(query: str) -> list[str]:
    """Read non-empty SQL statements for a TPC-DS query (e.g. 'q1'..'q99')."""
    queries_dir = Path(pysail.__file__).resolve().parent / "data" / "tpcds" / "queries"
    sql_text = (queries_dir / f"{query}.sql").read_text(encoding="utf-8")
    statements: list[str] = []
    for raw_stmt in sql_text.split(";"):
        stmt = raw_stmt.strip()
        if not stmt:
            continue
        has_sql = any(line.strip() and not line.lstrip().startswith("--") for line in stmt.splitlines())
        if has_sql:
            statements.append(stmt)
    return statements


def collapse_plan_file_groups(plan_text: str) -> str:
    """Collapse verbose Parquet byte-range file_groups lists into deterministic file summaries."""

    def _replace(match: re.Match[str]) -> str:
        group_label = match.group(1)
        body = match.group(2)
        if body == "[]":
            return f"file_groups={{{group_label}: []}}"

        slices = _PARQUET_SLICE_RE.findall(body)
        if not slices:
            return match.group(0)

        filenames = sorted({os.path.basename(name) for name, _ in slices})
        return f"file_groups={{{group_label}: [{', '.join(filenames)}]}}"

    return _FILE_GROUPS_RE.sub(_replace, plan_text)


def summarize_physical_plan(plan_text: str) -> str:
    """Build a single-line structural digest header for a physical execution plan."""
    join_modes = {
        "CollectLeft": 0,
        "Partitioned": 0,
        "Auto": 0,
        "SortMerge": 0,
        "NestedLoop": 0,
    }
    hash_repartitions = 0
    shared_cte_scans = 0

    for raw_line in plan_text.splitlines():
        line = raw_line.strip()
        if line.startswith("HashJoinExec:"):
            if "mode=CollectLeft" in line:
                join_modes["CollectLeft"] += 1
            elif "mode=Partitioned" in line:
                join_modes["Partitioned"] += 1
            elif "mode=Auto" in line:
                join_modes["Auto"] += 1
        elif line.startswith("SortMergeJoinExec:"):
            join_modes["SortMerge"] += 1
        elif line.startswith("NestedLoopJoinExec:"):
            join_modes["NestedLoop"] += 1
        elif line.startswith("RepartitionExec:") and "partitioning=Hash(" in line:
            hash_repartitions += 1
        elif line.startswith("SharedCteScanExec:"):
            shared_cte_scans += 1

    total_joins = sum(join_modes.values())
    non_zero_modes = [f"{mode}={count}" for mode, count in join_modes.items() if count > 0]
    joins_desc = f"{total_joins} ({', '.join(non_zero_modes)})" if non_zero_modes else "0"
    return f"-- Summary: joins={joins_desc}, hash_repartitions={hash_repartitions}, shared_cte_scans={shared_cte_scans}"


def format_sparse_plan_snapshot(plan_text: str) -> str:
    """Normalize a physical plan from sparse Parquet tables and prepend a summary header."""
    collapsed = collapse_plan_file_groups(plan_text)
    normalized = normalize_plan_text(collapsed)
    summary = summarize_physical_plan(normalized)
    return f"{summary}\n{normalized}"
