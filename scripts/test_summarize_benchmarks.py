import unittest

from scripts.summarize_benchmarks import KEYS, summarize


def inputs():
    config = dict(zip(KEYS, ("Q02", "end_to_end", "random", "batch",
                             "optimized", "8192", "1"), strict=True))
    return [
        dict(config, trial=index, runtime_ns=index + 1,
             peak_rss_bytes=100 + index, setup_peak_rss_bytes=50,
             selected_row_groups="3")
        for index in range(10)
    ]


class BenchmarkSummaryTests(unittest.TestCase):
    def test_median_and_nearest_rank_p95_are_order_independent(self):
        row, = summarize(reversed(inputs()))
        self.assertEqual(row["samples"], 10)
        self.assertEqual(row["median_runtime_ns"], 5.5)
        self.assertEqual(row["p95_runtime_ns"], 10)
        self.assertEqual(row["median_peak_rss_bytes"], 104.5)
        self.assertEqual(row["selected_row_groups"], "3")

    def test_duplicate_trial_is_rejected(self):
        rows = inputs()
        rows[-1]["trial"] = rows[0]["trial"]
        with self.assertRaisesRegex(ValueError, "missing or duplicate repetitions"):
            list(summarize(rows))

    def test_inconsistent_scan_counts_are_rejected(self):
        rows = inputs()
        rows[-1]["selected_row_groups"] = "2"
        with self.assertRaisesRegex(ValueError, "inconsistent selected_row_groups"):
            list(summarize(rows))
