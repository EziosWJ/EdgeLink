import json
import unittest
from pathlib import Path

from jsonschema import Draft202012Validator

HERE = Path(__file__).resolve().parent
PACKAGE = HERE.parents[1] / "examples/devices/feeder-iiia"


class SchemaTests(unittest.TestCase):
    def check_file(self, path, invalid):
        schema = json.loads((HERE / (Path(path).name + ".schema.json")).read_text())
        Draft202012Validator.check_schema(schema)
        validator = Draft202012Validator(schema)
        original = (PACKAGE / (path + ".json")).read_text()
        validator.validate(json.loads(original))
        for keys, bad in invalid:
            with self.subTest(path=path, keys=keys, bad=bad):
                document = json.loads(original)
                target = document
                for key in keys[:-1]:
                    target = target[key]
                target[keys[-1]] = bad
                self.assertFalse(validator.is_valid(document))

    def test_manifest(self):
        self.check_file("manifest", [
            (["schema_version"], 2), (["package_version"], "1.0.0-01"),
            (["manufacturer"], "../escape"), (["requires", "features"], [1]),
            (["capabilities"], ["unknown"]), (["capabilities"], ["realtime"] * 2),
            (["endpoint"], "localhost"),
        ])

    def test_template(self):
        self.check_file("template", [
            (["scripts", 0, "source_file"], "../business.lua"),
            (["scripts", 0, "source"], "return true"),
            (["points", 0, "task_id"], ""),
            (["tasks", 0, "quantity"], 126),
            (["control_templates", 0, "steps", 0, "address"], 65536),
            (["control_templates", 0, "steps", 0, "function_code"], 3),
            (["control_templates", 0, "steps", 1, "quantity"], 0),
        ])

    def test_registers(self):
        self.check_file("simulator/registers", [
            (["blocks", 0, "initial"], [65536]), (["blocks", 0, "access"], "rwX"),
        ])

    def test_scenarios(self):
        self.check_file("tests/scenarios", [
            ([0, "timeout_ms"], 0), ([0, "actions"], []),
            ([0, "source"], "other.md#F01"), ([0, "expect", "requests", 1, "quantity"], 126),
            ([0, "expect", "requests", 0, "address"], -1),
        ])


if __name__ == "__main__":
    unittest.main()
