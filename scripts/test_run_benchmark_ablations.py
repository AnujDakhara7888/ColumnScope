import unittest
from collections import Counter

from scripts.run_benchmark_ablations import configurations
from scripts.run_benchmark_matrix import shuffled_rounds


class AblationScheduleTests(unittest.TestCase):
    def test_required_cases_appear_once_per_round(self):
        cases = configurations()
        self.assertEqual(len(cases), len(set(cases)))
        self.assertEqual(Counter(case[4] for case in cases), {"random": 30, "clustered": 20})
        for workload in ("Q09", "Q11"):
            self.assertEqual(
                {case[5] for case in cases if case[0] == workload},
                {1024, 8192, 65536},
            )
        schedule = list(shuffled_rounds(cases, 3, 10, 42))
        self.assertEqual(len(schedule), 650)
        self.assertEqual(sum(warmup for warmup, _, _ in schedule), 150)
        self.assertEqual(Counter(case for warmup, _, case in schedule if not warmup),
                         {case: 10 for case in cases})
