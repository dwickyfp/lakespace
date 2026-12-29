"""The TPC-H gateway harness's comparator and exit gate (W5 R14).

A run passes only with every table loaded, both tracks, all queries and one
cold plus the warm attempts matching DuckDB, and no answer from the gateway's
result cache; it always writes its report. A StarRocks baseline must run, but
its wrong answers only leave queries out of the comparison.
"""

from __future__ import annotations

import json
import sys
import types
from contextlib import contextmanager
from typing import Any

import pyarrow as pa
import pytest

from tests.benchmark.engine import tpch_gateway as tpch
from tests.benchmark.engine.tpch_gateway import CONTRACTS, Contract, compare

Q4 = CONTRACTS[4]  # ORDER BY o_orderpriority


def test_trino_groups_q15_on_the_input_column_and_preserves_the_output_alias() -> None:
    query = (
        "WITH revenue AS (SELECT l_suppkey AS supplier_no FROM lineitem "
        "GROUP BY\n        supplier_no) SELECT supplier_no FROM revenue;"
    )
    assert tpch.trino_sql(query) == (
        "WITH revenue AS (SELECT l_suppkey AS supplier_no FROM lineitem "
        "GROUP BY l_suppkey) SELECT supplier_no FROM revenue"
    )
    other = "SELECT supplier_no FROM revenue GROUP BY supplier_no"
    assert tpch.trino_sql(other) == other
    assert tpch.starrocks_sql(query) == tpch.lakespace_sql(query) == query


def test_q4_rows_with_different_keys_in_the_wrong_order_mismatch() -> None:
    oracle = [("1-URGENT", 10594), ("2-HIGH", 10476)]
    engine = [("2-HIGH", 10476), ("1-URGENT", 10594)]
    verdict = compare(engine, oracle, Q4, [0])
    assert verdict["verdict"] == "mismatch"
    assert "ORDER BY key" in verdict["detail"]


def test_rows_tied_on_the_order_by_key_may_change_places() -> None:
    contract = Contract((("revenue", True),))
    oracle = [(9.0, "a"), (5.0, "b"), (5.0, "c"), (1.0, "d")]
    engine = [(9.0, "a"), (5.0, "c"), (5.0, "b"), (1.0, "d")]
    assert compare(engine, oracle, contract, [0]) == {
        "verdict": "match", "order": "ties_reordered", "values": "exact"}


def test_a_tied_group_with_other_rows_mismatches() -> None:
    contract = Contract((("revenue", True),))
    oracle = [(5.0, "b"), (5.0, "c")]
    engine = [(5.0, "c"), (5.0, "x")]
    assert compare(engine, oracle, contract, [0])["verdict"] == "mismatch"


def test_the_same_order_is_exact() -> None:
    oracle = [("1-URGENT", 10594), ("2-HIGH", 10476)]
    assert compare(list(oracle), oracle, Q4, [0]) == {
        "verdict": "match", "order": "exact", "values": "exact"}


def test_unordered_results_keep_multiplicity() -> None:
    contract = Contract(())
    assert compare([(2,), (1,), (1,)], [(1,), (1,), (2,)], contract, [])["order"] == "unordered"
    assert compare([(1,), (1,), (2,)], [(1,), (2,), (2,)], contract, [])["verdict"] == "mismatch"


def test_tolerance_is_reported_and_never_called_exact() -> None:
    contract = Contract(())
    near = compare([(100.0000001,)], [(100.0,)], contract, [])
    assert near == {"verdict": "match", "order": "unordered", "values": "within_tolerance"}
    assert compare([(100.5,)], [(100.0,)], contract, [])["verdict"] == "mismatch"
    assert compare([(None,)], [(0.0,)], contract, [])["verdict"] == "mismatch"


def test_a_limit_cut_may_keep_other_tied_rows_but_only_at_the_cut() -> None:
    contract = Contract((("total", True),), 2)
    oracle = [(9.0, "a"), (5.0, "b")]
    engine = [(9.0, "a"), (5.0, "z")]  # another row tied on 5.0 survived the LIMIT
    assert compare(engine, oracle, contract, [0])["order"] == "limit_boundary_tie"
    short = Contract((("total", True),), 3)  # fewer rows than the LIMIT: nothing was cut
    assert compare(engine, oracle, short, [0])["verdict"] == "mismatch"
    assert compare([(9.0, "z"), (5.0, "b")], oracle, contract, [0])["verdict"] == "mismatch"


def test_row_counts_must_match() -> None:
    assert compare([("a", 1)], [("a", 1), ("b", 2)], Q4, [0])["verdict"] == "mismatch"


def test_contracts_cover_22_queries_and_read_the_query_text() -> None:
    assert sorted(CONTRACTS) == list(range(1, 23))
    text = "select a, b from t group by a order by\n  b desc,\n  a\nlimit 10;"
    assert tpch.parsed_contract(text) == Contract((("b", True), ("a", False)), 10)
    assert tpch.parsed_contract("select sum(x) as s from t where y < 3;") == Contract(())
    assert tpch.contract_drift(["select 1"])[0].startswith("expected 22 queries")


def test_key_positions_name_result_columns() -> None:
    assert tpch.key_positions(CONTRACTS[9], ["nation", "o_year", "sum_profit"]) == [0, 1]
    with pytest.raises(ValueError):
        tpch.key_positions(CONTRACTS[9], ["nation", "year"])


def entry(**fields: Any) -> dict[str, Any]:
    return {"outcome": "match", "order": "exact", "values": "exact", "attempts": 6} | fields


def full(names: tuple[str, ...] = tpch.TRACKS, count: int = 22) -> dict[str, Any]:
    return {name: {f"Q{n}": entry() for n in range(1, count + 1)} for name in names}


TABLES = {"region": 5, "nation": 25}
LOAD = {"region": {"rows": 5}, "nation": {"rows": 25}}


@pytest.mark.parametrize(("tracks", "load", "expected"), [
    (full(), LOAD, None),
    (full() | {"iceberg": full()["iceberg"] | {"Q3": entry(outcome="error", error="boom",
                                                                attempts=1)}},
     LOAD, "iceberg Q3: error: boom"),
    (full() | {"parquet": full()["parquet"] | {"Q4": entry(outcome="mismatch",
                                                                detail="row 1")}},
     LOAD, "parquet Q4: mismatch: row 1"),
    (full() | {"parquet": full()["parquet"] | {"Q7": entry(attempts=5)}},
     LOAD, "parquet Q7: 5 of 6 attempts"),
    (full(("parquet",)), LOAD, "track iceberg: not run"),
    ({"iceberg": full()["iceberg"], "parquet": full(count=21)["parquet"]}, LOAD,
     "parquet Q22: not run"),
    (full(), {"region": {"error": "refused"}, "nation": {"rows": 25}}, "load region: refused"),
    (full(), {"region": {"rows": 4}, "nation": {"rows": 25}}, "load region: 4 rows, expected 5"),
])
def test_gate_fails_every_incomplete_or_wrong_run(tracks, load, expected) -> None:
    failures = tpch.gate(load, TABLES, tracks, list(tpch.TRACKS), [], 22, 6, {}, [])
    assert failures == ([] if expected is None else [expected])


def test_a_result_cache_answer_fails_the_run() -> None:
    failures = tpch.gate(LOAD, TABLES, full(), list(tpch.TRACKS), [], 22, 6,
                         {"gateway": 0, "ballista": 3}, [])
    assert failures == ["ballista gateway: 3 results came from its result cache"]


def test_a_baseline_must_run_but_its_wrong_answers_do_not_fail_the_run() -> None:
    baselines = list(tpch.BASELINE_TRACKS)
    tracks = full() | {"starrocks_iceberg": full(("x",))["x"]
                       | {"Q9": entry(outcome="mismatch", detail="row 1")}}
    assert tpch.gate(LOAD, TABLES, tracks, list(tpch.TRACKS), baselines, 22, 6, {}, []) == [
        "baseline starrocks_native: not run"]


def test_comparisons_use_only_queries_both_engines_answered() -> None:
    def timed(ms: float, **fields: Any) -> dict[str, Any]:
        return entry(cold_ms=ms * 2, warm_p50_ms=ms, **fields)

    tracks = {
        "iceberg": {"Q1": timed(100), "Q2": timed(50), "Q3": timed(10)},
        "starrocks_iceberg": {"Q1": timed(200), "Q2": timed(25),
                              "Q3": timed(1, outcome="mismatch")},
    }
    [found] = tpch.comparisons(tracks)
    assert found["other"] == "starrocks_iceberg" and found["compared"] == 2
    assert [q["warm_ratio"] for q in found["queries"]] == [2.0, 0.5]
    assert found["lakespace_faster"] == 1 and found["warm_ratio_geomean"] == 1.0
    assert found["lakespace_warm_total_s"] == 0.15 and found["other_warm_total_s"] == 0.23


def test_partial_totals_are_marked() -> None:
    track = full()["iceberg"] | {"Q2": entry(outcome="error", error="x", attempts=0)}
    for number in range(1, 23):
        track[f"Q{number}"] |= {"cold_ms": 100.0, "warm_p50_ms": 90.0}
    del track["Q2"]["cold_ms"], track["Q2"]["warm_p50_ms"]
    summary = tpch.summarize(track, 22)
    assert summary["totals"] == "partial"
    assert summary["passed"] == 21 and summary["errors"] == 1
    assert summary["cold_total_s"] == 2.1
    assert tpch.summarize({k: v for k, v in full()["iceberg"].items()}, 22)["totals"] == "complete"


# ── main() end to end, with a fake gateway ────────────────────────────────

QUERIES = {
    n: (f"select {', '.join(name for name, _ in c.order) or 'total'} from t"
        + (" order by " + ", ".join(f"{name}{' desc' if desc else ''}" for name, desc in c.order)
           if c.order else "")
        + (f" limit {c.limit}" if c.limit else "") + ";")
    for n, c in CONTRACTS.items()
}


class Cursor:
    def __init__(self, sql: str) -> None:
        number = next(n for n, q in QUERIES.items() if q == sql)
        names = [name for name, _ in CONTRACTS[number].order] or ["total"]
        self.description = [(name,) for name in names]
        self.rows = [tuple(1 for _ in names)]

    def fetchall(self) -> list[tuple]:
        return self.rows


class Oracle:
    def execute(self, sql: str) -> Cursor:
        return Cursor(sql)


class Result:
    def __init__(self, rows: list[tuple], width: int) -> None:
        arrays = [pa.array([row[i] for row in rows]) for i in range(width)]
        self.batches = [pa.RecordBatch.from_arrays(arrays, names=[f"c{i}" for i in range(width)])]


class Session:
    """Answers each query like DuckDB, except where ``faults`` says: a
    ``(track, query number, attempt)`` raises or swaps rows."""

    def __init__(self, faults: dict[tuple[str, int, int], str]) -> None:
        self.faults, self.schema, self.calls = faults, "", {}
        self.statements: list[str] = []

    def query(self, sql: str) -> Result:
        if sql.startswith("USE SCHEMA "):
            self.schema = sql.split()[-1]
        if sql.startswith(("USE ", "CREATE ", "DROP ", "ALTER SESSION ")):
            self.statements.append(sql)
            return Result([], 0)
        if sql.startswith("SELECT count(*)"):
            return Result([(TABLES_COUNTS[sql.split(".")[-1]],)], 1)
        number = next(n for n, q in QUERIES.items() if q == sql)
        key = ("parquet" if self.schema.startswith("tpch_src") else "iceberg", number)
        attempt = self.calls.get(key, 0)
        self.calls[key] = attempt + 1
        fault = self.faults.get((*key, attempt))
        if fault == "error":
            raise RuntimeError("engine refused the statement")
        width = len(CONTRACTS[number].order) or 1
        return Result([tuple(2 if fault == "wrong" else 1 for _ in range(width))], width)

    def close(self) -> None:
        pass


TABLES_COUNTS = {table: 10 for table in tpch.TABLES}


class StarRocks:
    """A MySQL connection that answers like DuckDB, except that Q2 is wrong."""

    def __init__(self) -> None:
        self.statements: list[str] = []

    @contextmanager
    def cursor(self):
        yield StarRocksCursor(self)


class StarRocksCursor:
    def __init__(self, connection: StarRocks) -> None:
        self.connection = connection
        self.description: list[tuple] | None = None
        self.rows: list[tuple] = []

    def execute(self, sql: str) -> None:
        self.connection.statements.append(sql)
        if sql.startswith("SELECT current_version()"):
            self.description, self.rows = [("v",)], [("4.2.0",)]
        elif sql.startswith("SELECT count(*)"):
            self.description, self.rows = [("n",)], [(10,)]
        elif sql in QUERIES.values():
            number = next(n for n, q in QUERIES.items() if q == sql)
            width = len(CONTRACTS[number].order) or 1
            self.description = [(f"c{i}",) for i in range(width)]
            self.rows = [tuple(3 if number == 2 else 1 for _ in range(width))]
        else:
            self.description, self.rows = None, []

    def fetchall(self) -> list[tuple]:
        return self.rows


class Duck:
    """DuckDB with the iceberg extension: answers like the oracle, except
    that Q3 is wrong; records every statement."""

    statements: list[str] = []

    def execute(self, sql: str, *args: Any) -> Duck:
        Duck.statements.append(sql)
        self.rows: list[tuple] = []
        if sql.startswith("SELECT extension_version"):
            self.rows = [("abc123",)]
        elif sql.startswith("SELECT current_setting"):
            self.rows = [(4,)]
        elif sql.startswith("SELECT count(*)"):
            self.rows = [(10,)]
        elif sql in QUERIES.values():
            number = next(n for n, q in QUERIES.items() if q == sql)
            width = len(CONTRACTS[number].order) or 1
            self.rows = [tuple(3 if number == 3 else 1 for _ in range(width))]
        return self

    def fetchall(self) -> list[tuple]:
        return self.rows

    def fetchone(self) -> tuple | None:
        return self.rows[0] if self.rows else None

    def close(self) -> None:
        pass


VENDED = {"s3.access-key-id": "AKIDBENCH", "s3.secret-access-key": "vended-secret",
          "s3.session-token": "vended-token", "s3.endpoint": "http://127.0.0.1:9000"}


def fake_polaris(values, schema):
    return {table: {"metadata": f"s3://lake/warehouse/{schema}/{table}/metadata/00001-x"
                                ".metadata.json", "storage": dict(VENDED)}
            for table in tpch.TABLES}


def run_main(tmp_path, monkeypatch, faults, gateway_starts: bool = True,
             extra: tuple[str, ...] = (),
             values: dict[str, str] | None = None) -> tuple[int, dict[str, Any]]:
    session = Session(faults)
    client = types.SimpleNamespace(open_session=lambda assertion: session, close=lambda: None)

    @contextmanager
    def fake_gateway(config, work, log="gateway.log"):
        if not gateway_starts:
            raise RuntimeError("the gateway exited before listening")
        gateways.append(config)
        yield "127.0.0.1:1"

    @contextmanager
    def fake_ballista(values, database, executors, work, cache_bytes=0):
        evidence = work / "evidence"
        evidence.mkdir()
        yield "127.0.0.1:2", evidence

    @contextmanager
    def fake_starrocks(image, work, secrets):
        yield StarRocks()

    gateways: list[dict[str, Any]] = []

    Duck.statements = []
    monkeypatch.setitem(sys.modules, "duckdb",
                        types.SimpleNamespace(__version__="fake", connect=Duck))
    monkeypatch.setattr(tpch, "polaris_tables", fake_polaris)
    monkeypatch.setenv("LAKESPACE_INSPECT_TEST_CATALOG", str(tmp_path))
    monkeypatch.setattr(tpch, "stack_values", lambda directory: values or {
        "LAKESPACE_CATALOG_S3_ENDPOINT": "e"})
    monkeypatch.setattr(tpch, "iceberg_config", lambda values: {
        "engine_db": "x", "uri": "u", "warehouse": "w", "credential": "id:secret"})
    monkeypatch.setattr(tpch, "result_cache_hits", lambda metrics: 0)
    # Each read of the scan counters finds one more catalog load and manifest.
    reads = {"catalog_loads": 0, "manifest_reads": 0, "footer_bytes": 0}

    def fake_scan_io(metrics: str) -> dict[str, int]:
        for kind in reads:
            reads[kind] += 1 if kind != "footer_bytes" else 2048
        return dict(reads)

    monkeypatch.setattr(tpch, "scan_io", fake_scan_io)
    monkeypatch.setattr(tpch, "ballista", fake_ballista)
    monkeypatch.setattr(tpch, "starrocks", fake_starrocks)
    monkeypatch.setattr(tpch, "generate", lambda duckdb, scale, directory: (
        Oracle(), dict(TABLES_COUNTS), [QUERIES[n] for n in range(1, 23)]))
    monkeypatch.setattr(tpch, "gateway", fake_gateway)
    monkeypatch.setattr(tpch, "GatewayClient", lambda *a, **k: client)
    monkeypatch.setattr(tpch, "sign_assertion", lambda *a, **k: "assertion")
    monkeypatch.setattr(sys, "argv", ["tpch", "--warm", "5", "--out", str(tmp_path / "out"),
                                      *extra])
    code = tpch.main()
    if gateway_starts:
        # Warm passes run every query: kept results are turned off.
        assert session.statements[0] == "ALTER SESSION SET USE_CACHED_RESULT = FALSE"
    out = tmp_path / "out"
    assert (out / "report.md").is_file() and (out / "raw_results.jsonl").is_file()
    return code, json.loads((out / "summary.json").read_text())


@pytest.mark.parametrize("codec", [None, "SNAPPY", "ZSTD", "UNCOMPRESSED"])
def test_iceberg_creation_codec(monkeypatch, codec):
    extra = [] if codec is None else ["--iceberg-codec", codec]
    monkeypatch.setattr(sys, "argv", ["tpch", "--out", "unused", *extra])
    args = tpch.parse_args()
    assert args.iceberg_codec == codec
    sql = tpch.iceberg_ctas("db.tpch", "src.tpch", "orders", args.iceberg_codec)
    option = "" if codec is None else f" PARQUET_COMPRESSION = {codec}"
    assert sql == f"CREATE TABLE db.tpch.orders{option} AS SELECT * FROM src.tpch.orders"


@pytest.mark.parametrize("extra", [
    ["--iceberg-codec", "GZIP"],
    ["--iceberg-codec", "ZSTD; DROP TABLE orders"],
    ["--iceberg-codec", "SNAPPY", "--iceberg-codec", "ZSTD"],
])
def test_invalid_codec_stops_before_setup(monkeypatch, extra):
    monkeypatch.setattr(sys, "argv", ["tpch", "--out", "unused", *extra])
    with pytest.raises(SystemExit) as error:
        tpch.main()
    assert error.value.code == 2


def test_main_passes_a_complete_run(tmp_path, monkeypatch) -> None:
    code, summary = run_main(tmp_path, monkeypatch, {})
    assert code == 0 and summary["status"] == "pass"
    assert summary["tracks"]["iceberg"]["totals"] == "complete"
    raw = (tmp_path / "out" / "raw_results.jsonl").read_text().splitlines()
    # iceberg and parquet, then iceberg again with the data block cache on
    # (512 MiB, then 64 MiB without and with its disk tier).
    assert len(raw) == 5 * 22 * 6
    for track in ("iceberg_data_cache", "iceberg_small_cache", "iceberg_data_disk"):
        assert summary["tracks"][track]["totals"] == "complete"
    # The gateway's reads per statement: cold and last warm attempt per query.
    iceberg = summary["tracks"]["iceberg"]
    assert iceberg["queries"]["Q1"]["io_cold"] == {"catalog_loads": 1, "manifest_reads": 1,
                                                    "footer_bytes": 2048}
    assert iceberg["io_warm_total"]["catalog_loads"] == 22
    assert "io_cold" not in summary["tracks"]["parquet"]["queries"]["Q1"]
    report = (tmp_path / "out" / "report.md").read_text()
    assert "Reads per statement" in report
    assert ("| Q1 | 1 / 0 / 0 / 1 / 0 / 0 / 0 / 0 / 0 / 0 / 0 / 0 / 2.0 / 0.0 "
            "| 1 / 0 / 0 / 1 / 0 / 0 / 0 / 0 / 0 / 0 / 0 / 0 / 2.0 / 0.0 |") in report


@pytest.mark.parametrize(("faults", "failure"), [
    ({("iceberg", 5, 3): "error"}, "iceberg Q5: error: engine refused the statement"),
    ({("iceberg", 8, 2): "wrong"}, "iceberg Q8: mismatch"),
])
def test_main_fails_on_a_warm_attempt_after_a_good_cold_one(tmp_path, monkeypatch, faults,
                                                             failure) -> None:
    code, summary = run_main(tmp_path, monkeypatch, faults)
    assert code == 1 and summary["status"] == "fail"
    assert any(f.startswith(failure) for f in summary["failures"]), summary["failures"]
    assert summary["tracks"]["iceberg"]["totals"] == "partial"
    assert "FAILED" in (tmp_path / "out" / "report.md").read_text()


def test_main_still_reports_when_the_run_aborts(tmp_path, monkeypatch) -> None:
    code, summary = run_main(tmp_path, monkeypatch, {}, gateway_starts=False)
    assert code == 1
    assert summary["failures"][0] == ("run aborted: RuntimeError: "
                                      "the gateway exited before listening")
    assert "track iceberg: not run" in summary["failures"]
    assert "Not run." in (tmp_path / "out" / "report.md").read_text()


def test_main_runs_ballista_and_starrocks_after_the_gateway(tmp_path, monkeypatch) -> None:
    code, summary = run_main(tmp_path, monkeypatch, {}, extra=(
        "--ballista", "2", "--starrocks-image", "starrocks/allin1-ubuntu@sha256:0"))
    assert code == 0, summary["failures"]
    assert set(summary["tracks"]) == {"iceberg", "parquet", "iceberg_data_cache",
                                      "iceberg_small_cache", "iceberg_data_disk",
                                      "iceberg_ballista", "starrocks_iceberg",
                                      "starrocks_native"}
    ballista = summary["tracks"]["iceberg_ballista"]["queries"]
    assert all(q["cluster_scans"] == 0 for q in ballista.values())
    # StarRocks' wrong Q2 is reported and left out of the comparison.
    assert summary["tracks"]["starrocks_iceberg"]["mismatches"] == 1
    labels = sorted((c["lakespace"], c["other"], c["compared"]) for c in summary["comparisons"])
    assert labels == sorted([
        ("iceberg", "starrocks_iceberg", 21), ("iceberg", "starrocks_native", 21),
        ("iceberg_ballista", "starrocks_iceberg", 21), ("iceberg_ballista", "iceberg", 22),
        ("iceberg_data_cache", "iceberg", 22), ("iceberg_data_cache", "starrocks_native", 21),
        ("iceberg_data_disk", "iceberg_small_cache", 22)])
    assert summary["baseline_load"]["native"]["lineitem"]["rows"] == 10
    assert summary["result_cache_hits"] == {"gateway": 0, "data_cache": 0, "small_cache": 0,
                                            "data_disk": 0, "ballista": 0}
    report = (tmp_path / "out" / "report.md").read_text()
    assert "LakeSpace (gateway) vs StarRocks on the same Iceberg tables" in report
    assert "PASSED" in report


def test_the_starrocks_catalog_secret_never_reaches_the_report(tmp_path, monkeypatch) -> None:
    def refuse(self, sql):
        if sql.startswith("CREATE EXTERNAL CATALOG"):
            raise RuntimeError(f"bad catalog statement: {sql}")
        original(self, sql)

    original = StarRocksCursor.execute
    monkeypatch.setattr(StarRocksCursor, "execute", refuse)
    code, summary = run_main(
        tmp_path, monkeypatch, {},
        extra=("--starrocks-image", "starrocks/allin1-ubuntu@sha256:0"),
        values={"LAKESPACE_PLANNER_CLIENT_SECRET": "secret", "LAKESPACE_CATALOG_S3_ENDPOINT": "e"})
    assert code == 1
    assert "baseline starrocks_iceberg: not run" in summary["failures"]
    out = tmp_path / "out"
    for name in ("summary.json", "report.md", "raw_results.jsonl"):
        assert "secret" not in (out / name).read_text()


def test_memory_peaks_add_up_per_track_and_show_in_the_report(monkeypatch) -> None:
    from tests.benchmark.engine import tpch_gateway as t

    found = [
        {"rss_peak_mib": {"gateway": 410.0, "executor-1": 200.0}, "pool_peak_mib": 96.0,
         "spill_peak_mib": 0.0, "pool_rejections": 0},
        {"rss_peak_mib": {"gateway": 512.5, "executor-1": None}, "pool_peak_mib": 128.0,
         "spill_peak_mib": 8.0, "pool_rejections": 1},
    ]
    total = t.memory_total(found)
    assert total == {"rss_peak_mib": {"gateway": 512.5, "executor-1": 200.0},
                     "pool_peak_mib": 128.0, "spill_peak_mib": 8.0, "pool_rejections": 1}
    assert t.rss_cell(total) == "gateway 512.5, executor-1 200.0"
    assert t.pool_cell(total) == "128.0 / 8.0"
    assert t.pool_cell({}) == "—"

    # The probe keeps the highest pool reading and counts refusals during the query.
    readings = iter([(0, 0, 2, {}), (64 << 20, 0, 2, {"data": 12, "decoded": 1}),
                     (32 << 20, 16 << 20, 3, {"data": 4, "decoded": 10})])
    last = (0, 0, 3, {})
    monkeypatch.setattr(t, "pool_gauges", lambda _m: next(readings, last))
    monkeypatch.setattr(t, "METRICS", {"gateway": "127.0.0.1:1"})
    monkeypatch.setattr(t, "WATCHED", {})
    probe = t.MemoryProbe()
    probe.start()
    probe._sample()
    probe._sample()
    result = probe.stop()
    assert result["pool_peak_mib"] == 64.0
    assert result["spill_peak_mib"] == 16.0
    assert result["pool_rejections"] == 1
    assert result["cache_at_peak_bytes"] == {"gateway": {"data": 4, "decoded": 10}}
    probe.start()
    assert "cache_at_peak_bytes" not in probe.stop()


def test_stage_times_show_per_query_beside_the_client_time() -> None:
    reads = {"stage_statements": 1, "stage_prepare": 12_000, "catalog_micros": 9_500,
             "stage_handoff": 1_000, "stage_first_batch": 30_000, "stage_execute": 80_000,
             "stage_transfer": 2_000, "row_groups_planned": 49, "row_groups_pruned": 40,
             "row_groups_pruned_dynamic": 3, "page_rows_pruned": 100, "filter_rows_pruned": 7,
             "pages_pruned": 2, "rows_decoded": 57, "rows_out": 50,
             "decompressed_bytes": 3 * 1048576}
    track = {"queries": {"Q1": {"io_warm": reads, "io_warm_ms": 100.0},
                         "Q2": {"io_warm": {"catalog_loads": 1}}}}
    lines = tpch.stage_lines(track)
    assert ("| Q1 | 100.0 | 12.0 | 9.5 | 1.0 | 30.0 | 80.0 | 2.0 | 5.0 | 49 / 40 / 3 | "
            "2 / 100 | 57 / 7 / 50 | 3.0 |") in lines
    assert not any(line.startswith("| Q2 ") for line in lines)
    assert lines[-1].startswith("| Total | 100.0 | 12.0 | 9.5 | 1.0 | 30.0 | 80.0 | 2.0 |")
    # A gateway without stage counters adds nothing.
    assert tpch.stage_lines({"queries": {"Q2": {"io_warm": {"catalog_loads": 1}}}}) == []


def test_duckdb_reads_the_same_iceberg_tables_as_a_baseline(tmp_path, monkeypatch) -> None:
    code, summary = run_main(tmp_path, monkeypatch, {}, extra=(
        "--duckdb-iceberg", "--starrocks-image", "starrocks/allin1-ubuntu@sha256:0"))
    assert code == 0, summary["failures"]
    assert summary["required"]["baselines"] == ["starrocks_iceberg", "starrocks_native",
                                                "duckdb_iceberg"]
    duck = summary["tracks"]["duckdb_iceberg"]
    # Its wrong Q3 is reported, does not fail the run, and is left out.
    assert duck["mismatches"] == 1 and duck["passed"] == 21
    pair = next(c for c in summary["comparisons"] if c["other"] == "duckdb_iceberg")
    assert pair["lakespace"] == "iceberg" and pair["compared"] == 21
    # Each table is a view over its current metadata file, with a secret
    # scoped to the table's location from the vended credentials.
    views = [s for s in Duck.statements if s.startswith("CREATE VIEW")]
    assert len(views) == 8 and "iceberg_scan('s3://lake/warehouse/" in views[0]
    secret = next(s for s in Duck.statements if s.startswith("CREATE SECRET bench_0"))
    assert "ENDPOINT '127.0.0.1:9000'" in secret and "USE_SSL false" in secret
    assert "SCOPE 's3://lake/warehouse/" in secret and "SESSION_TOKEN 'vended-token'" in secret
    # The queries ran in DuckDB's own text, as the planner principal's snapshot.
    assert QUERIES[1] in Duck.statements
    environment = json.loads((tmp_path / "out" / "environment.json").read_text())
    assert environment["duckdb"]["iceberg_extension"] == "abc123"
    assert summary["baseline_load"]["duckdb_iceberg"]["lineitem"] == {"rows": 10,
                                                                      "expected": 10}
    # Memory during its track is this process's, not the idle gateway's.
    assert set(duck["queries"]["Q1"]["memory"]["rss_peak_mib"]) == {"duckdb"}
    assert "duckdb" not in summary["tracks"]["iceberg"]["queries"]["Q1"]["memory"]["rss_peak_mib"]
    report = (tmp_path / "out" / "report.md").read_text()
    assert "## Every engine, warm p50 ms" in report
    assert ("| Query | LakeSpace | LakeSpace, cache on | DuckDB on Iceberg | "
            "StarRocks on Iceberg | "
            "StarRocks native | Fastest |") in report
    assert "| Q3 | " in report and "LakeSpace (gateway) vs DuckDB on the same Iceberg" in report
    assert "DuckDB (CI-only baseline): version fake, iceberg extension abc123" in report
    for name in ("summary.json", "report.md", "raw_results.jsonl", "environment.json"):
        text = (tmp_path / "out" / name).read_text()
        assert "vended-secret" not in text and "vended-token" not in text


def test_a_duckdb_setup_failure_never_shows_the_vended_secret(tmp_path, monkeypatch) -> None:
    def refuse(self, sql, *args):
        if sql.startswith("CREATE SECRET"):
            raise RuntimeError(f"bad secret: {sql}")
        return original(self, sql, *args)

    original = Duck.execute
    monkeypatch.setattr(Duck, "execute", refuse)
    code, summary = run_main(tmp_path, monkeypatch, {}, extra=("--duckdb-iceberg",))
    assert code == 1
    assert "baseline duckdb_iceberg: not run" in summary["failures"]
    for name in ("summary.json", "report.md", "raw_results.jsonl"):
        text = (tmp_path / "out" / name).read_text()
        assert "vended-secret" not in text and "vended-token" not in text


def test_polaris_tables_read_each_table_with_vended_credentials(monkeypatch) -> None:
    calls: list[tuple[str, dict[str, str] | None, dict[str, str] | None]] = []

    def fake_http(url, token=None, form=None, headers=None):
        calls.append((url, form, headers))
        if url.endswith("/oauth/tokens"):
            return {"access_token": "t"}
        if "/config?" in url:
            return {"overrides": {"prefix": "lake cat"}}
        table = url.rsplit("/", 1)[-1]
        return {"metadata-location": f"s3://b/{table}/metadata/1.metadata.json",
                "config": {"s3.endpoint": "http://e:9000"},
                "storage-credentials": [{"prefix": "s3://b", "config": {
                    "s3.access-key-id": "k", "s3.secret-access-key": "s"}}]}

    monkeypatch.setattr(tpch, "http_json", fake_http)
    monkeypatch.setattr(tpch, "iceberg_config", lambda values: {
        "uri": "http://polaris/api/catalog/", "warehouse": "lake", "credential": "id:sec"})
    found = tpch.polaris_tables({}, "tpch")
    assert found["orders"] == {"metadata": "s3://b/orders/metadata/1.metadata.json",
                               "storage": {"s3.endpoint": "http://e:9000",
                                           "s3.access-key-id": "k",
                                           "s3.secret-access-key": "s"}}
    assert calls[0][1]["scope"] == "PRINCIPAL_ROLE:ALL"
    assert calls[2][0] == "http://polaris/api/catalog/v1/lake%20cat/namespaces/tpch/tables/region"
    assert calls[2][2] == {"X-Iceberg-Access-Delegation": "vended-credentials"}


def ab_harness(monkeypatch, slow: dict[str, float], wrong: str | None = None):
    """``run_ab`` with both gateways faked: each statement on ``side`` takes
    ``slow[side]`` on a fake clock, and ``wrong`` answers wrongly. Returns
    the order the sides ran in."""
    order: list[str] = []
    clock = {"now": 0.0}

    @contextmanager
    def fake_gateway(config, work, log="gateway.log", binary=None):
        yield "base" if binary else "change"

    class FakeClient:
        def __init__(self, address, timeout_seconds):
            self.side = address.removeprefix("grpc://")

        def close(self):
            pass

    class FakeSession:
        def __init__(self, side):
            self.side = side

        def close(self):
            pass

    def on_schema(session, schema):
        def run(sql):
            order.append(session.side)
            clock["now"] += slow[session.side]
            return [("x",)] if session.side == wrong else [("ok",)]
        return run

    monkeypatch.setattr(tpch, "gateway", fake_gateway)
    monkeypatch.setattr(tpch, "GatewayClient", FakeClient)
    monkeypatch.setattr(tpch, "open_session", lambda client, database: FakeSession(client.side))
    monkeypatch.setattr(tpch, "on_schema", on_schema)
    monkeypatch.setattr(tpch, "free_port", lambda: 1)
    monkeypatch.setattr(tpch.time, "perf_counter", lambda: clock["now"])
    monkeypatch.setattr(tpch, "CONTRACTS", {1: Contract(()), 2: Contract(())})
    return order


def test_the_ab_alternates_sides_and_reports_the_change_over_its_base(monkeypatch, tmp_path):
    order = ab_harness(monkeypatch, {"change": 0.010, "base": 0.020})
    config = {"coordinator": {"name": "c"}}
    result = tpch.run_ab(config, tmp_path, "d", "d.s", ["q1", "q2"], [[("ok",)], [("ok",)]],
                         [[0], [0]], "/base")
    # One filling pass per side, then rounds that alternate which side goes first.
    assert order[:4] == ["change", "change", "base", "base"]
    first_round = order[4:4 + 2 * tpch.AB_PASSES]
    second_round = order[4 + 2 * tpch.AB_PASSES:4 + 4 * tpch.AB_PASSES]
    assert first_round[0] == "base" and second_round[0] == "change"
    q1 = result["queries"]["Q1"]
    assert len(q1["change_ms"]) == len(q1["base_ms"]) == tpch.AB_ROUNDS * tpch.AB_PASSES
    assert (q1["change_median_ms"], q1["base_median_ms"], q1["ratio"]) == (10.0, 20.0, 0.5)
    assert result["geomean_ratio"] == 0.5


def test_a_wrong_answer_on_either_side_stops_the_ab(monkeypatch, tmp_path):
    ab_harness(monkeypatch, {"change": 0.01, "base": 0.01}, wrong="base")
    with pytest.raises(RuntimeError, match="A/B base Q1"):
        tpch.run_ab({"coordinator": {"name": "c"}}, tmp_path, "d", "d.s", ["q1"],
                    [[("ok",)]], [[0]], "/base")


def test_subset_keeps_source_query_ids_on_attempts_and_failures() -> None:
    from io import StringIO

    raw = StringIO()
    track = tpch.run_track(lambda _: [(1,)], "subset", "parquet", ["a", "b"],
                           [[(1,)], [(2,)]], [[], []], 1, raw,
                           contracts={1: Contract((), 100), 2: Contract((), 100)},
                           query_ids=[3, 96])
    assert [json.loads(line)["query"] for line in raw.getvalue().splitlines()] == [
        "Q3", "Q3", "Q96"]
    failures = tpch.gate({}, {}, {"subset": track}, ["subset"], [], 2, 2, {}, [], [3, 96])
    assert len(failures) == 1
    assert failures[0].startswith("subset Q96: mismatch")


def test_cluster_partition_timings_are_per_attempt_and_exclude_paths(tmp_path) -> None:
    from io import StringIO

    event = {"rows": 2, "bytes_read": 5, "elapsed_micros": 1000, "table": "private",
             "snapshot_id": 123456789, "partitions": 2,
             "works": [{"file": "private", "length": 12, "delete_files": 1}]}
    path = tmp_path / "exec-0.jsonl"
    path.write_text(json.dumps(event) + "\n")

    def scan(_: str) -> list[tuple]:
        for i, elapsed in enumerate([1000, 4000]):
            with (tmp_path / f"exec-{i}.jsonl").open("a") as out:
                print(json.dumps(event | {"elapsed_micros": elapsed, "partition": i}), file=out)
        return [(1,)]

    raw = StringIO()
    q = tpch.run_track(scan, "cluster", "iceberg", ["a"], [[(1,)]], [[]], 1, raw,
                       evidence=tmp_path, contracts={1: Contract((), 100)})["Q1"]
    assert q["cluster_scans"] == 4
    first, second = q["partitions"]
    assert first == second
    assert [first[k] for k in ("p50_ms", "p95_ms", "max_ms")] == [1, 4, 4]
    assert first["workers"]["exec-1"] == {"scans": 1, "rows": 2, "bytes_read": 5}
    assert first["excluded_groups"] == 0
    group, = first["scan_groups"]
    assert group["median_ms"] == 2.5
    assert group["max_ms"] == 4
    assert group["samples"][1] == {"ms": 4, "rows": 2, "bytes_read": 5,
                                    "range_bytes": 12, "delete_files": 1}
    assert "private" not in raw.getvalue() + json.dumps(q)
    assert "123456789" not in raw.getvalue() + json.dumps(q)


def test_partition_skew_excludes_repeated_and_incomplete_scans(tmp_path) -> None:
    def event(snapshot: int, part: int, ms: int) -> dict:
        return {"table": "same", "snapshot_id": snapshot, "partitions": 2,
                "partition": part, "elapsed_micros": ms * 1000, "rows": 2,
                "bytes_read": 5, "works": []}

    records = [event(1, 0, 1), event(1, 1, 2), event(2, 0, 90), event(2, 1, 110),
               event(3, 1, 9), event(4, 0, 6), event(4, 0, 7)]
    (tmp_path / "exec-0.jsonl").write_text("".join(json.dumps(e) + "\n" for e in records))
    result = tpch.partition_metrics(tmp_path, {})
    assert result["scans"] == 7
    assert result["excluded_groups"] == 2
    assert [g["median_ms"] for g in result["scan_groups"]] == [1.5, 100]


def test_cache_weights_are_distinct_from_pool_reservations(monkeypatch) -> None:
    from io import BytesIO

    payload = b"""lakespace_gateway_pool_memory_bytes{pool="default"} 100
lakespace_gateway_cache_weight_bytes{tier="data"} 30
lakespace_gateway_cache_weight_bytes{tier="decoded"} 50
lakespace_gateway_pool_spill_bytes{pool="default"} 7
lakespace_gateway_pool_rejected_total{pool="default"} 1
"""
    monkeypatch.setattr(tpch.urllib.request, "urlopen", lambda url, timeout: BytesIO(payload))
    assert tpch.pool_gauges("gateway") == (100, 7, 1, {"data": 30, "decoded": 50})


def test_a_base_refusing_the_changes_migrations_is_not_comparable(tmp_path):
    migrations = tmp_path / "lakespace-gateway" / "migrations"
    migrations.mkdir(parents=True)
    (migrations / "0042_stream_pipelines.sql").write_text("")
    refusal = RuntimeError(
        "the gateway exited before listening:\nlakespace-gateway: the engine database has "
        "migrations this gateway does not know: lakespace-gateway/0042_stream_pipelines.sql; "
        "use a compatible gateway build or restore a verified compatible checkpoint")
    assert tpch.newer_schema(refusal, tmp_path) == ["lakespace-gateway/0042_stream_pipelines.sql"]


@pytest.mark.parametrize("named", [
    "lakespace-gateway/0099_elsewhere.sql",
    "lakespace-gateway/../0042_stream_pipelines.sql",
    "0042_stream_pipelines.sql",
])
def test_any_other_base_refusal_still_fails_the_ab(tmp_path, named):
    migrations = tmp_path / "lakespace-gateway" / "migrations"
    migrations.mkdir(parents=True)
    (migrations / "0042_stream_pipelines.sql").write_text("")
    refusal = RuntimeError(
        f"the engine database has migrations this gateway does not know: {named}; use ...")
    assert tpch.newer_schema(refusal, tmp_path) is None
    assert tpch.newer_schema(RuntimeError("the gateway exited before listening:"),
                             tmp_path) is None


def test_the_checkouts_engine_crates_hold_the_gateway_migrations():
    assert (tpch.ENGINE_CRATES / "lakespace-gateway" / "migrations").is_dir()
