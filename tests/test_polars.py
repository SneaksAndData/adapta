from dataclasses import dataclass
from datetime import date, datetime
from enum import Enum
from typing import Literal

import polars

from adapta.utils.polars import get_polars_schema


class TestEnum(Enum):
    A = "a"
    B = "b"


def test_polars_schema():
    @dataclass
    class Test:
        value_int: int
        value_string: str
        value_bool: bool
        value_datetime: datetime
        value_date: date
        value_float: float
        value_enum: TestEnum
        value_literal: Literal["a", "b"]
        value_optional: datetime | None
        value_optional_none: datetime | None = None

    assert get_polars_schema(Test) == {
        "value_int": polars.Int64,
        "value_string": polars.String,
        "value_bool": polars.Boolean,
        "value_datetime": polars.Datetime,
        "value_date": polars.Date,
        "value_float": polars.Float64,
        "value_enum": polars.Enum(TestEnum),
        "value_literal": polars.String,
        "value_optional": polars.Datetime,
        "value_optional_none": polars.Datetime,
    }


def test_nested_polars_schema():
    @dataclass
    class TestField:
        id: int
        value: str | None = None

    @dataclass
    class Test:
        date: date
        items: list[TestField]

    assert get_polars_schema(Test) == {
        "date": polars.Date,
        "items": polars.List(polars.Struct({"id": polars.Int64, "value": polars.String})),
    }
