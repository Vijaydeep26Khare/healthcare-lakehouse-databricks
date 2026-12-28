import json
import unittest
from pathlib import Path

from src.lakehouse_pipeline import _validate_config


ROOT = Path(__file__).resolve().parents[1]


def read_config(name: str) -> dict:
    with (ROOT / "config" / name).open(encoding="utf-8") as config_file:
        return json.load(config_file)


class ConfigValidationTests(unittest.TestCase):
    def test_demo_configuration_is_valid(self) -> None:
        _validate_config(read_config("demo.json"))

    def test_connected_source_example_is_valid(self) -> None:
        _validate_config(read_config("connected_sources.example.json"))

    def test_rejects_missing_entity(self) -> None:
        config = read_config("demo.json")
        config["sources"] = config["sources"][:-1]
        with self.assertRaisesRegex(ValueError, "Missing required entity sources"):
            _validate_config(config)

    def test_rejects_plaintext_password(self) -> None:
        config = read_config("connected_sources.example.json")
        config["sources"][0]["options"]["password"] = "not-a-secret-reference"
        with self.assertRaisesRegex(ValueError, "must use a Databricks secret"):
            _validate_config(config)

    def test_rejects_duplicate_canonical_mapping(self) -> None:
        config = read_config("connected_sources.example.json")
        config["sources"][0]["column_map"]["ALT_MRN"] = "patient_id"
        with self.assertRaisesRegex(ValueError, "multiple source columns mapped to one target"):
            _validate_config(config)

if __name__ == "__main__":
    unittest.main()
