"""Nạp JSON Schema trong thư mục schemas/ và validate message theo khoá topic logic."""
import json
from pathlib import Path

from jsonschema import Draft202012Validator

SCHEMA_DIR = Path(__file__).resolve().parent.parent / "schemas"
LOGICAL_TOPICS = ["station_info", "station_status", "vehicle_status", "weather", "dlq"]
SCHEMA_VERSION = "1.0"


class SchemaRegistry:
    def __init__(self, directory=SCHEMA_DIR):
        self.validators = {}
        for name in LOGICAL_TOPICS:
            schema = json.loads((Path(directory) / f"{name}.v1.json").read_text(encoding="utf-8"))
            Draft202012Validator.check_schema(schema)
            self.validators[name] = Draft202012Validator(schema)

    def validate(self, logical, msg):
        """Trả về None nếu hợp lệ, ngược lại là chuỗi mô tả lỗi đầu tiên."""
        errors = sorted(self.validators[logical].iter_errors(msg), key=lambda e: list(e.path))
        if not errors:
            return None
        e = errors[0]
        path = "$" + "".join(f".{p}" for p in e.path)
        return f"{path}: {e.message}"
