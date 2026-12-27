"""PR 869 only. Generate a complete-order slice and check every provider receipt."""

import hashlib
import itertools
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path

# Independent DuckDB 1.4.4 reference. Compare logical values, never encoded bytes.
ROWS = 235610
EXPECTED = {
    "q6": "4840940.2024",
    "q12": "1289",
    "q3": "126797",
    "q19": "5112",
    "full": "9015427971.59",
}
TEST = "binary::date_layout::date_layout_authenticated_ab"


def generate():
    import duckdb

    if duckdb.__version__ != "1.1.3":
        raise RuntimeError("unexpected dbgen version")
    with duckdb.connect("sf5.db") as db:
        db.execute("SET threads=2; SET memory_limit='2GB'; SET temp_directory='spill'")
        db.execute("INSTALL tpch; LOAD tpch; CALL dbgen(sf=5)")
        if db.execute("SELECT count(*) FROM lineitem").fetchone() != (29999795,):
            raise RuntimeError("SF5 LINEITEM cardinality mismatch")
        db.execute("""
            COPY (
                SELECT l_shipdate, l_commitdate, l_receiptdate, l_shipmode, l_shipinstruct,
                       l_extendedprice, l_discount, l_quantity, l_orderkey, l_linenumber
                FROM lineitem WHERE l_orderkey % 127 = 31
                ORDER BY l_orderkey, l_linenumber
            ) TO 'sample.parquet' (FORMAT PARQUET, ROW_GROUP_SIZE 131072)
        """)
        counts = db.execute("""
            SELECT count(*), count(DISTINCT l_orderkey) FROM 'sample.parquet'
        """).fetchone()
        if counts != (ROWS, 59053):
            raise RuntimeError("complete-order sample cardinality mismatch")


def sample(directory):
    if shutil.disk_usage(directory).free < 10 << 30:
        raise RuntimeError("insufficient SF5 scratch space")
    with tempfile.TemporaryDirectory(dir=directory) as scratch:
        command = [sys.executable, str(Path(__file__).resolve()), "generate"]
        with subprocess.Popen(command, cwd=scratch) as child:
            while child.poll() is None:
                if shutil.disk_usage(directory).free < 3 << 30:
                    child.kill()
                    raise RuntimeError("SF5 disk reserve reached")
                time.sleep(0.5)
            if child.returncode:
                raise RuntimeError("SF5 generation failed")
        path = Path(directory) / "sample.parquet"
        (Path(scratch) / path.name).rename(path)
    size = path.stat().st_size
    if not 0 < size < 64 << 20:
        raise RuntimeError("invalid sample size")
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    print("date_layout_manifest", json.dumps({
        "duckdb_tpch": "1.1.3", "scale": 5, "lineitem": 29999795,
        "selection": "l_orderkey % 127 = 31", "order": ["l_orderkey", "l_linenumber"],
        "rows": ROWS, "orders": 59053, "bytes": size, "sha256": digest,
        "oracle_duckdb": "1.4.4", "provider_counters_only": True,
    }), flush=True)
    return path, digest


def validate(lines):
    missing = set(itertools.product(
        EXPECTED, ("base", "sorted"), ("default", "decoded_only", "page_index"), ("cold", "warm")
    ))
    for line in lines:
        _, marker, payload = line.partition("date_layout_reader ")
        if not marker:
            continue
        record = json.loads(payload)
        key = tuple(record[k] for k in ("query", "arm", "profile", "phase"))
        if key not in missing:
            raise RuntimeError("duplicate or unknown reader trial")
        missing.remove(key)
        if (
            record["rows"] != ROWS
            or record["typed_oracle"] is not True
            or record["result"] != EXPECTED[key[0]]
        ):
            raise RuntimeError("SF5 reference disagreement")
    if missing:
        raise RuntimeError(f"{len(missing)} missing reader trials")


def main():
    with tempfile.TemporaryDirectory(dir=os.environ["RUNNER_TEMP"]) as directory:
        path, digest = sample(directory)
        env = os.environ.copy()
        env["LAKESPACE_DATE_LAYOUT_SF5"] = str(path)
        env["LAKESPACE_DATE_LAYOUT_SHA256"] = digest
        run = subprocess.run(
            ["cargo", "test", "--workspace", "--locked", "--offline", "--test", "it",
             "--", "--ignored", "--exact", TEST, "--test-threads=1"],
            cwd=Path(__file__).resolve().parents[1],
            env=env,
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, check=False,
        )
        print(run.stdout, flush=True)
        run.check_returncode()
        validate(run.stdout.splitlines())
        print("date_layout_reader_verified=60")


if __name__ == "__main__":
    if sys.argv[1:] == ["generate"]:
        generate()
    else:
        main()
