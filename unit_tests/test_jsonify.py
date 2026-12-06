from dataclasses import dataclass
from datetime import date
from enum import Enum

from robyn.jsonify import jsonify


class Colour(Enum):
    RED = "red"


@dataclass
class Item:
    name: str


def test_jsonify_is_compact_and_preserves_unicode():
    assert jsonify({"message": "héllo", "items": [1, 2]}) == '{"message":"héllo","items":[1,2]}'


def test_jsonify_encodes_common_python_values():
    assert jsonify({"date": date(2026, 12, 6), "colour": Colour.RED, "item": Item("x")}) == (
        '{"date":"2026-12-06","colour":"red","item":{"name":"x"}}'
    )
