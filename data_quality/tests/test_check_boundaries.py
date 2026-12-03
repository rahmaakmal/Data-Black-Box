import sys
import unittest

import yaml
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from checks import check_range, check_row_count, check_required_rows


EXCEPTION = {
    "where": (
        "plant_id = '4136001' AND "
        "event_date BETWEEN '2020-05-21' AND '2020-05-28'"
    ),
    "min": 18,
    "max": 18,
    "note": "Known Plant 2 source issue",
}

INVERTER_PARAMS = {
    "min": 22,
    "max": 22,
    "max_violations": 0,
    "exceptions": [EXCEPTION],
}


class FakeCursor:
    def __init__(self, answers):
        self.answers = list(answers)
        self.queries = []

    def execute(self, query, args=None):
        self.queries.append((query, args))

    def fetchone(self):
        return (self.answers.pop(0),)


class FakeCtx:
    def __init__(self, params=None, answers=None, metric_value=None):
        self.params = params or {}
        self.column = "inverter_count"
        self.cur = FakeCursor(answers or [])
        self.metric_value = metric_value

    def num_expr(self, column):
        return f'"{column}"'

    def from_where(self):
        return "gold.daily_generation WHERE TRUE", []

    def metric(self, name, column=None):
        return self.metric_value

    def baseline(self, name, column):
        return None

    def anomaly(self, expected, actual, message, details=None):
        return {
            "expected": expected,
            "actual": actual,
            "message": message,
            "details": details,
        }


class RangeCheckTests(unittest.TestCase):

    def test_exact_22_outside_exception_is_valid(self):
        ctx = FakeCtx(INVERTER_PARAMS, answers=[0, 0])

        result = check_range(ctx)

        self.assertEqual(result, [])
        self.assertEqual(len(ctx.cur.queries), 2)

    def test_value_below_22_outside_exception_is_anomaly(self):
        ctx = FakeCtx(INVERTER_PARAMS, answers=[1, 0])

        result = check_range(ctx)

        self.assertEqual(len(result), 1)
        self.assertIn("Out-of-range", result[0]["message"])

    def test_value_above_22_outside_exception_is_anomaly(self):
        ctx = FakeCtx(INVERTER_PARAMS, answers=[1, 0])

        result = check_range(ctx)

        self.assertEqual(len(result), 1)

    def test_valid_18_inside_exception_is_accepted(self):
        ctx = FakeCtx(INVERTER_PARAMS, answers=[0, 0])

        result = check_range(ctx)

        self.assertEqual(result, [])
        exception_query = ctx.cur.queries[1][0]
        self.assertIn(EXCEPTION["where"], exception_query)
        self.assertIn('< 18.0', exception_query)
        self.assertIn('> 18.0', exception_query)

    def test_value_below_18_inside_exception_is_anomaly(self):
        ctx = FakeCtx(INVERTER_PARAMS, answers=[0, 1])

        result = check_range(ctx)

        self.assertEqual(len(result), 1)
        self.assertIn("Known-issue window", result[0]["message"])

    def test_value_above_18_inside_exception_is_anomaly(self):
        ctx = FakeCtx(INVERTER_PARAMS, answers=[0, 1])

        result = check_range(ctx)

        self.assertEqual(len(result), 1)
        self.assertIn("Known-issue window", result[0]["message"])

    def test_max_violations_threshold_is_respected(self):
        params = {
            "min": 22,
            "max": 22,
            "max_violations": 1,
        }

        ctx = FakeCtx(params, answers=[1])

        self.assertEqual(check_range(ctx), [])

    def test_exceeding_max_violations_threshold_is_anomaly(self):
        params = {
            "min": 22,
            "max": 22,
            "max_violations": 1,
        }

        ctx = FakeCtx(params, answers=[2])

        self.assertEqual(len(check_range(ctx)), 1)


EXPECTED_PLANT2_DAYS = [
    {"plant_id": "4136001", "event_date": "2020-05-21"},
    {"plant_id": "4136001", "event_date": "2020-05-22"},
    {"plant_id": "4136001", "event_date": "2020-05-23"},
    {"plant_id": "4136001", "event_date": "2020-05-24"},
    {"plant_id": "4136001", "event_date": "2020-05-25"},
    {"plant_id": "4136001", "event_date": "2020-05-26"},
    {"plant_id": "4136001", "event_date": "2020-05-27"},
    {"plant_id": "4136001", "event_date": "2020-05-28"},
]


class InverterRuleConfigTests(unittest.TestCase):

    def test_production_rule_requires_exact_18_in_exception(self):
        config = yaml.safe_load(
            (ROOT / "config" / "rules.yaml").read_text(encoding="utf-8")
        )

        rule = next(
            item for item in config["rules"]
            if item.get("check") == "range"
            and item.get("column") == "inverter_count"
        )

        exception = rule["params"]["exceptions"][0]
        self.assertEqual(rule["params"]["min"], 22)
        self.assertEqual(rule["params"]["max"], 22)
        self.assertEqual(exception["min"], 18)
        self.assertEqual(exception["max"], 18)
        self.assertEqual(rule["severity"], "high")

    def test_production_rule_requires_all_eight_plant2_days(self):
        config = yaml.safe_load(
            (ROOT / "config" / "rules.yaml").read_text(encoding="utf-8")
        )

        rule = next(
            item for item in config["rules"]
            if item.get("check") == "required_rows"
        )

        self.assertEqual(
            rule["params"]["expected_rows"],
            EXPECTED_PLANT2_DAYS,
        )
        self.assertEqual(rule["severity"], "high")


class RequiredRowsCheckTests(unittest.TestCase):

    def test_all_eight_expected_days_present_once(self):
        ctx = FakeCtx(
            {"expected_rows": EXPECTED_PLANT2_DAYS},
            answers=[1] * 8,
        )

        result = check_required_rows(ctx)

        self.assertEqual(result, [])
        self.assertEqual(len(ctx.cur.queries), 8)

    def test_missing_expected_day_is_anomaly(self):
        ctx = FakeCtx(
            {"expected_rows": EXPECTED_PLANT2_DAYS},
            answers=[1] * 7 + [0],
        )

        result = check_required_rows(ctx)

        self.assertEqual(len(result), 1)
        self.assertIn("missing", result[0]["message"].lower())

    def test_duplicate_expected_day_is_anomaly(self):
        ctx = FakeCtx(
            {"expected_rows": EXPECTED_PLANT2_DAYS},
            answers=[1] * 7 + [2],
        )

        result = check_required_rows(ctx)

        self.assertEqual(len(result), 1)
        self.assertIn("duplicated", result[0]["message"].lower())

    def test_expected_values_are_bound_parameters(self):
        ctx = FakeCtx(
            {"expected_rows": [EXPECTED_PLANT2_DAYS[0]]},
            answers=[1],
        )

        check_required_rows(ctx)

        query, params = ctx.cur.queries[0]
        self.assertIn('"plant_id" IS NOT DISTINCT FROM %s', query)
        self.assertIn('"event_date" IS NOT DISTINCT FROM %s', query)
        self.assertEqual(params, ["4136001", "2020-05-21"])



class RejectedRecordsTests(unittest.TestCase):

    def test_empty_required_rejected_table_is_allowed(self):
        ctx = FakeCtx({"max_rows": 0}, metric_value=0)

        self.assertEqual(check_row_count(ctx), [])

    def test_any_rejected_row_is_anomaly(self):
        ctx = FakeCtx({"max_rows": 0}, metric_value=1)

        result = check_row_count(ctx)

        self.assertEqual(len(result), 1)
        self.assertIn("exceeds", result[0]["message"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
