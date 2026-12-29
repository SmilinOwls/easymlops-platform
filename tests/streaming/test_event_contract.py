import json
import os
import sys
import unittest

ROOT = os.path.join(os.path.dirname(__file__), "..", "..")
sys.path.insert(0, os.path.join(ROOT, "src", "streaming"))
import event_contract as ec  # noqa: E402

VALID = {
    "event_time": "2019-10-01 00:00:00 UTC",
    "event_type": "view",
    "product_id": 1005073,
    "category_id": 2232732093077520756,
    "category_code": None,
    "brand": None,
    "price": 10.5,
    "user_id": 530834332,
    "user_session": "abc",
}


class Contract(unittest.TestCase):
    def test_valid_events(self):
        for change in ({}, {"brand": "apple", "category_code": "a.b"}, {"price": 7},
                       {"event_time": 1569888000000000}, {"event_time": "2019-10-01T00:00:00Z"},
                       {"category_id": "2232732093077520756"}, {"extra": 1}):
            with self.subTest(change):
                self.assertIsNone(ec.contract_error({**VALID, **change}))

    def test_each_required_field(self):
        for name in ec.REQUIRED:
            with self.subTest(name):
                self.assertIn(name, ec.contract_error({k: v for k, v in VALID.items() if k != name}))
                self.assertIn(name, ec.contract_error({**VALID, name: None}))

    def test_invalid_values(self):
        for change in ({"price": -100}, {"price": 0}, {"price": "5"}, {"price": float("nan")},
                       {"price": float("inf")}, {"price": True}, {"event_type": "hack"}, {"event_type": ["view"]},
                       {"event_time": "hôm qua"}, {"event_time": -1}, {"user_id": 0}, {"user_id": True},
                       {"product_id": "1"}, {"user_session": "  "}, {"brand": 5}):
            with self.subTest(change):
                self.assertIn(next(iter(change)), ec.contract_error({**VALID, **change}))

    def test_payload_must_be_object(self):
        for payload in (None, [], "x", {}):
            self.assertIsNotNone(ec.contract_error(payload))

    def test_matches_producer_schema(self):
        path = os.path.join(ROOT, "src", "producer", "avro_schemas", "ecommerce_events.avsc")
        with open(path) as f:
            fields = json.load(f)["fields"]
        optional = {x["name"] for x in fields if isinstance(x["type"], list) and "null" in x["type"]}
        self.assertEqual({x["name"] for x in fields} - optional, set(ec.REQUIRED))
        self.assertEqual(optional, set(ec.OPTIONAL_TEXT))

    def test_job_enforces_contract(self):
        with open(os.path.join(ROOT, "src", "streaming", "jobs", "schema_validation_job.py")) as f:
            self.assertIn("contract_error(payload)", f.read())


if __name__ == "__main__":
    unittest.main()
