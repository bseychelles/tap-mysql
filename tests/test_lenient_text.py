"""Unit tests for LenientText (no database needed)."""
# flake8: noqa

import logging

import pytest
import sqlalchemy
from sqlalchemy.dialects import mysql

from tap_mysql.client import LenientText


def _decode(raw, calls=None):
    on_fallback = (lambda: calls.append(1)) if calls is not None else None
    return LenientText(on_fallback=on_fallback).process_result_value(raw, None)


@pytest.mark.parametrize(
    "text",
    ["", "plain ascii", "René Müller", "Ørsted", "€ 1 000", "emoji 😀 🇫🇷"],
)
def test_valid_utf8_is_unchanged_and_not_counted(text):
    calls = []
    assert _decode(text.encode("utf-8"), calls) == text
    assert calls == []


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        (b"Ren\xe9", "René"),
        (b"\x80", "€"),
        (b"\xd8", "Ø"),
        (b"\xd8rsted \x80 caf\xe9", "Ørsted € café"),
    ],
)
def test_cp1252_fallback(raw, expected):
    calls = []
    assert _decode(raw, calls) == expected
    assert calls == [1]


@pytest.mark.parametrize("byte", [0x81, 0x8D, 0x8F, 0x90, 0x9D])
def test_cp1252_undefined_bytes_fall_back_to_latin1(byte):
    calls = []
    raw = b"a" + bytes([byte]) + b"\xe9"
    assert _decode(raw, calls) == "a" + chr(byte) + "é"
    assert calls == [1]


def test_every_byte_decodes_without_raising():
    raw = bytes(range(256))
    assert len(_decode(raw)) == 256  # one character per byte, no exception


def test_none_and_str_pass_through():
    calls = []
    assert _decode(None, calls) is None
    assert _decode("already str", calls) == "already str"
    assert calls == []


def test_select_keeps_column_name_and_casts_to_binary():
    table = sqlalchemy.table("t", sqlalchemy.column("name", LenientText()))
    query = sqlalchemy.select(table.c.name).order_by(table.c.name)
    query = query.filter(table.c.name >= "x")
    sql = str(query.compile(dialect=mysql.dialect()))
    assert sql.startswith(
        "SELECT CASE WHEN (charset(t.name) IN (__[POSTCOMPILE_charset_1])) "
        "THEN CAST(t.name AS BINARY) "
        "ELSE CAST(CAST(t.name AS CHAR CHARACTER SET utf8mb4) AS BINARY) END AS name"
    )
    # Filtering and sorting still use the raw column, not the binary cast.
    assert "WHERE t.name >= %s ORDER BY t.name" in sql


def test_column_expression_keeps_lenient_type():
    # Without this, the result would be processed as BINARY and stay bytes.
    lenient = LenientText()
    expr = lenient.column_expression(sqlalchemy.column("name", lenient))
    assert expr.type is lenient


def test_fallback_warns_once_per_column_and_counts(caplog):
    from types import SimpleNamespace

    from tap_mysql.client import MySQLStream

    stream = SimpleNamespace(name="db-people", logger=logging.getLogger("t"))
    counts = {}
    with caplog.at_level(logging.WARNING, logger="t"):
        for column in ("name", "name", "iban", "name"):
            MySQLStream._on_decode_fallback(stream, counts, column)
    assert counts == {"name": 3, "iban": 1}
    assert [r.getMessage() for r in caplog.records] == [
        "Stream 'db-people', column 'name': value is not valid UTF-8, decoded as "
        "cp1252/latin-1 (further occurrences are counted at the end of the stream).",
        "Stream 'db-people', column 'iban': value is not valid UTF-8, decoded as "
        "cp1252/latin-1 (further occurrences are counted at the end of the stream).",
    ]
