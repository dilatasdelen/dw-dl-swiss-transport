"""Offline checks for final-dashboard coverage and forecast selection."""

from datetime import timedelta
import unittest

from src.processing.dashboard.check_weather_opportunities import exact_comparison, group_key
from src.processing.dashboard.luzern_pilot_match import DAY, make_pairs


class WeatherOpportunityTest(unittest.TestCase):
    def test_denominator_excludes_unobserved_and_incomplete_weeks(self):
        metadata = {"group_key": "g", "canton": "LU", "stop_name": "Test stop",
                    "stop_id": "stop", "reference_feed_version": "20261104",
                    "route_namespace": "istdaten_line", "route_key": "line",
                    "day_class": "weekday", "local_hour": 5}
        key = group_key(metadata)
        normal = {"observation_count": 100, "eligible_weeks": 20, "valid_weeks": 5,
                  "weeks_above_threshold": 3, "observed_weeks": 11,
                  "incomplete_version_weeks_observed": 1}
        adverse = dict(normal, observed_weeks=12, weeks_above_threshold=2)
        groups = {key: {"all": metadata, "normal": normal, "adverse": adverse}}
        found = {key: {"normal": normal, "adverse": adverse}}
        row, = exact_comparison(found, groups)
        self.assertEqual(row["normal_opportunity_weeks"], 10)
        self.assertFalse(row["normal_old_coverage"])
        self.assertTrue(row["normal_new_coverage"])
        self.assertTrue(row["normal_persistent"])
        self.assertFalse(row["adverse_new_coverage"])
        self.assertFalse(row["adverse_persistent"])


class ForecastAvailabilityTest(unittest.TestCase):
    def test_prediction_at_each_lead_time_is_available_by_cutoff(self):
        scheduled = DAY.replace(hour=7, minute=20)
        observed = scheduled + timedelta(seconds=120)
        key = ("2", "ch:1:sloid:8450:1", scheduled)
        actual = {key: [{"journey": "journey", "actual": observed}]}
        def forecast(minutes, delay, seconds=0):
            available = scheduled - timedelta(minutes=minutes) + timedelta(seconds=seconds)
            return available, available, scheduled + timedelta(seconds=delay)
        groups = {key: {("trip", "route", "version"): [
            forecast(6, 60), forecast(4, 90), forecast(1, 110), forecast(1, 200, 1),
        ]}}
        pairs, _, ambiguous = make_pairs(actual, groups)
        row, = pairs
        self.assertEqual(row["actual_delay_s"], 120)
        self.assertEqual([x["delay_s"] for x in row["horizons"]], [60, 90, 90, 90, 110])
        self.assertEqual(ambiguous["2"], 0)

    def test_ambiguous_platform_time_is_excluded(self):
        scheduled = DAY.replace(hour=7, minute=20)
        key = ("2", "ch:1:sloid:8450:1", scheduled)
        actual = {key: [dict(journey="first", actual=scheduled),
                        dict(journey="second", actual=scheduled)]}
        groups = {key: {("trip", "route", "version"): []}}
        pairs, _, ambiguous = make_pairs(actual, groups)
        self.assertEqual(pairs, [])
        self.assertEqual(ambiguous["2"], 1)


if __name__ == "__main__":
    unittest.main()
