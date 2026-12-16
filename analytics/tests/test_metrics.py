import unittest
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from metrics import gender_wage_gap, normalize_fips, weighted_mean, weighted_rate


class IndicatorTests(unittest.TestCase):
    def test_weighted_mean_uses_survey_weights(self):
        self.assertAlmostEqual(weighted_mean([10, 20], [1, 3]), 17.5)

    def test_weighted_rate_ignores_missing_values_and_invalid_weights(self):
        self.assertAlmostEqual(weighted_rate([True, False, None], [1, 3, 100]), 0.25)
        self.assertIsNone(weighted_rate([True, False], [0, -1]))

    def test_gender_wage_gap_is_fraction_of_male_mean(self):
        self.assertAlmostEqual(gender_wage_gap(50_000, 40_000), 0.2)
        self.assertIsNone(gender_wage_gap(0, 40_000))

    def test_normalize_fips_preserves_county_width(self):
        self.assertEqual(normalize_fips("6", "37"), "06037")
        self.assertIsNone(normalize_fips("CA", "037"))


if __name__ == "__main__":
    unittest.main()
