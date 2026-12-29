"""Check the native baseline independently of the change/base ratio."""

import unittest

from paired_report import QUERIES, native_performance


def comparison():
    return {"comparisons": [{
        "lakespace": "iceberg_data_cache",
        "other": "starrocks_native",
        "queries": [{
            "query": q,
            "lakespace_warm_p50_ms": 2,
            "other_warm_p50_ms": 4,
            "lakespace_cold_ms": 4,
            "other_cold_ms": 4,
        } for q in QUERIES],
    }]}


class NativePerformance(unittest.TestCase):
    def test_warm_must_exceed_threshold_and_cold_must_keep_up(self):
        data = comparison()
        self.assertTrue(native_performance(data)["meets_target"])
        rows = data["comparisons"][0]["queries"]
        rows[0]["lakespace_cold_ms"] = 5
        self.assertFalse(native_performance(data)["meets_target"])
        rows[0]["lakespace_cold_ms"] = 4
        for row in rows:
            row["other_warm_p50_ms"] = 3
        self.assertFalse(native_performance(data)["meets_target"])

    def test_partial_or_invalid_data_cannot_meet_the_target(self):
        self.assertIsNone(native_performance({}))
        data = comparison()
        rows = data["comparisons"][0]["queries"]
        for value in (0, -1, None, float("nan"), float("inf")):
            rows[-1]["other_warm_p50_ms"] = value
            self.assertIsNone(native_performance(data))
        rows[-1] = rows[0]
        self.assertIsNone(native_performance(data))
        rows.pop()
        self.assertIsNone(native_performance(data))
