# ruff: noqa: E501

import os
import time
from typing import Any

import pytest
import snowflake.connector
import snowflake.connector.cursor
import snowflake.connector.pandas_tools
import sqlglot
from snowflake.connector.cursor import ResultMetadata

import fakesnow.cursor
from tests.matchers import IsResultMetadata


def test_describe(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute(
        """
        create or replace table example (
            XBOOLEAN BOOLEAN, XDOUBLE DOUBLE, XFLOAT FLOAT,
            XNUMBER82 NUMBER(8,2), XNUMBER NUMBER, XDECIMAL DECIMAL, XNUMERIC NUMERIC,
            XINT INT, XINTEGER INTEGER, XBIGINT BIGINT, XSMALLINT SMALLINT, XTINYINT TINYINT, XBYTEINT BYTEINT,
            XVARCHAR20 VARCHAR(20), XVARCHAR VARCHAR, XTEXT TEXT,
            XTIMESTAMP TIMESTAMP, XTIMESTAMP_NTZ TIMESTAMP_NTZ, XTIMESTAMP_NTZ9 TIMESTAMP_NTZ(9), XTIMESTAMP_TZ TIMESTAMP_TZ, XDATE DATE, XTIME TIME,
            XBINARY BINARY, /* XARRAY ARRAY, XOBJECT OBJECT */ XVARIANT VARIANT
        )
        """
    )
    # for type_code mappings see indexes in FIELD_TYPES
    # https://github.com/snowflakedb/snowflake-connector-python/blob/2f346e490eb9e78e0c2e6c23ec55c3236fe4450b/src/snowflake/connector/constants.py#L126
    # fmt: off
    expected_metadata = [
        ResultMetadata(name='XBOOLEAN', type_code=13, display_size=None, internal_size=None, precision=None, scale=None, is_nullable=True),
        # TODO: is_nullable should be False for non-boolean columns
        ResultMetadata(name='XDOUBLE', type_code=1, display_size=None, internal_size=None, precision=None, scale=None, is_nullable=True),
        ResultMetadata(name='XFLOAT', type_code=1, display_size=None, internal_size=None, precision=None, scale=None, is_nullable=True),
        ResultMetadata(name='XNUMBER82', type_code=0, display_size=None, internal_size=None, precision=8, scale=2, is_nullable=True),
        ResultMetadata(name='XNUMBER', type_code=0, display_size=None, internal_size=None, precision=38, scale=0, is_nullable=True),
        ResultMetadata(name='XDECIMAL', type_code=0, display_size=None, internal_size=None, precision=38, scale=0, is_nullable=True),
        ResultMetadata(name='XNUMERIC', type_code=0, display_size=None, internal_size=None, precision=38, scale=0, is_nullable=True),
        ResultMetadata(name='XINT', type_code=0, display_size=None, internal_size=None, precision=38, scale=0, is_nullable=True),
        ResultMetadata(name='XINTEGER', type_code=0, display_size=None, internal_size=None, precision=38, scale=0, is_nullable=True),
        ResultMetadata(name='XBIGINT', type_code=0, display_size=None, internal_size=None, precision=38, scale=0, is_nullable=True),
        ResultMetadata(name='XSMALLINT', type_code=0, display_size=None, internal_size=None, precision=38, scale=0, is_nullable=True),
        ResultMetadata(name='XTINYINT', type_code=0, display_size=None, internal_size=None, precision=38, scale=0, is_nullable=True),
        ResultMetadata(name='XBYTEINT', type_code=0, display_size=None, internal_size=None, precision=38, scale=0, is_nullable=True),
        # TODO: store actual size, ie: internal_size=20
        IsResultMetadata(name='XVARCHAR20', type_code=2, precision=None, scale=None, is_nullable=True),
        ResultMetadata(name='XVARCHAR', type_code=2, display_size=16777216, internal_size=16777216, precision=None, scale=None, is_nullable=True),
        ResultMetadata(name='XTEXT', type_code=2, display_size=16777216, internal_size=16777216, precision=None, scale=None, is_nullable=True),
        ResultMetadata(name='XTIMESTAMP', type_code=8, display_size=None, internal_size=None, precision=0, scale=9, is_nullable=True),
        ResultMetadata(name='XTIMESTAMP_NTZ', type_code=8, display_size=None, internal_size=None, precision=0, scale=9, is_nullable=True),
        ResultMetadata(name='XTIMESTAMP_NTZ9', type_code=8, display_size=None, internal_size=None, precision=0, scale=9, is_nullable=True),
        ResultMetadata(name='XTIMESTAMP_TZ', type_code=7, display_size=None, internal_size=None, precision=0, scale=9, is_nullable=True),
        ResultMetadata(name='XDATE', type_code=3, display_size=None, internal_size=None, precision=None, scale=None, is_nullable=True),
        ResultMetadata(name='XTIME', type_code=12, display_size=None, internal_size=None, precision=0, scale=9, is_nullable=True),
        ResultMetadata(name='XBINARY', type_code=11, display_size=None, internal_size=8388608, precision=None, scale=None, is_nullable=True),
        # TODO: handle ARRAY and OBJECT see https://github.com/tekumara/fakesnow/issues/26
        # ResultMetadata(name='XARRAY', type_code=10, display_size=None, internal_size=16777216, precision=None, scale=None, is_nullable=True),
        # ResultMetadata(name='XOBJECT', type_code=9, display_size=None, internal_size=None, precision=None, scale=None, is_nullable=True),
        ResultMetadata(name='XVARIANT', type_code=5, display_size=None, internal_size=None, precision=None, scale=None, is_nullable=True),
    ]
    # fmt: on

    assert cur.describe("select * from example") == expected_metadata
    cur.execute("select * from example")
    assert cur.description == expected_metadata

    # test with params
    assert cur.describe("select * from example where XNUMBER = %s", (1,)) == expected_metadata
    cur.execute("select * from example where XNUMBER = %s", (1,))
    assert cur.description == expected_metadata


def test_describe_semi_structured_access(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    # test semi-structured ops return variant ie: type_code=5
    # fmt: off
    assert (
        cur.describe("SELECT ['A', 'B'][0] as array_index, OBJECT_CONSTRUCT('k','v1')['k'] as object_key, ARRAY_CONSTRUCT('foo')::VARIANT[0] as variant_key")
        == [
            ResultMetadata(name="ARRAY_INDEX", type_code=5, display_size=None, internal_size=None, precision=None, scale=None, is_nullable=True),
            ResultMetadata(name="OBJECT_KEY", type_code=5, display_size=None, internal_size=None, precision=None, scale=None, is_nullable=True),
            ResultMetadata(name="VARIANT_KEY", type_code=5, display_size=None, internal_size=None, precision=None, scale=None, is_nullable=True),
        ]
    )
    # fmt: on


def test_describe_timestamp_ltz_cast(cur: snowflake.connector.cursor.SnowflakeCursor):
    # duckdb has one type for both, snowflake describes them with their own type codes, see
    # https://docs.snowflake.com/en/developer-guide/python-connector/python-connector-api#label-python-connector-type-codes
    cur.execute("select '2026-10-26 01:02:03'::timestamp_ltz as l, '2026-10-26 01:02:03'::timestamp_tz as z")

    assert [(d.name, d.type_code) for d in (cur.description or ())] == [("L", 6), ("Z", 7)]


def test_describe_current_timestamp(cur: snowflake.connector.cursor.SnowflakeCursor):
    # see https://docs.snowflake.com/en/sql-reference/functions/current_timestamp
    cur.execute("select current_timestamp as c, getdate() as g, systimestamp() as s")

    assert [(d.name, d.type_code) for d in (cur.description or ())] == [("C", 6), ("G", 6), ("S", 6)]


def test_describe_timestamp_ltz_column(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create table example (l timestamp_ltz, z timestamp_tz)")

    assert [(d.name, d.type_code) for d in (cur.describe("select * from example") or ())] == [("L", 6), ("Z", 7)]


@pytest.mark.parametrize("table", ["example", "db1.schema1.example"])
def test_describe_timestamp_ltz_temporary_column(cur: snowflake.connector.cursor.SnowflakeCursor, table: str):
    cur.execute("create temporary table example (l timestamp_ltz, z timestamp_tz)")
    cur.execute(f"select l, z from {table}")

    assert [(d.name, d.type_code) for d in (cur.description or ())] == [("L", 6), ("Z", 7)]


def test_describe_timestamp_ltz_temporary_shadows_permanent(cur: snowflake.connector.cursor.SnowflakeCursor):
    # The temporary table takes precedence over a permanent table of the same name.
    cur.execute("create table example (ts timestamp_tz)")
    cur.execute("create temporary table example (ts timestamp_ltz)")
    cur.execute("select ts from example")

    assert [(d.name, d.type_code) for d in (cur.description or ())] == [("TS", 6)]


@pytest.mark.parametrize("current_schema", ["schema1", "other"])
@pytest.mark.parametrize(
    "permanent_type,temporary_type,expected",
    [("timestamp_tz", "timestamp_ltz", 7), ("timestamp_ltz", "timestamp_tz", 6)],
)
def test_describe_timestamp_ltz_permanent_beside_temporary_in_another_schema(
    cur: snowflake.connector.cursor.SnowflakeCursor,
    current_schema: str,
    permanent_type: str,
    temporary_type: str,
    expected: int,
):
    cur.execute(f"create table example (ts {permanent_type})")
    cur.execute("create schema other")
    cur.execute(f"create temporary table other.example (ts {temporary_type})")
    cur.execute(f"use schema {current_schema}")
    cur.execute("select ts from db1.schema1.example")

    assert [(d.name, d.type_code) for d in (cur.description or ())] == [("TS", expected)]


def test_describe_timestamp_ltz_cte_shadows_temporary(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create temporary table example (ts timestamp_ltz)")
    cur.execute("with example as (select null::timestamp_tz as ts) select * from example")

    assert [(d.name, d.type_code) for d in (cur.description or ())] == [("TS", 7)]


@pytest.mark.parametrize("table", ['"MiXeD"', 'db1.schema1."MiXeD"'])
def test_describe_timestamp_ltz_temporary_quoted(cur: snowflake.connector.cursor.SnowflakeCursor, table: str):
    cur.execute('create temporary table "MiXeD" ("lColumn" timestamp_ltz)')
    cur.execute(f'select "lColumn" from {table}')

    assert [(d.name, d.type_code) for d in (cur.description or ())] == [("lColumn", 6)]


def test_describe_table_timestamp_ltz(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create table example (l timestamp_ltz, z timestamp_tz)")

    cur.execute("describe table example")
    assert [(r[0], r[1]) for r in cur.fetchall()] == [("L", "TIMESTAMP_LTZ(9)"), ("Z", "TIMESTAMP_TZ(9)")]


def test_describe_table(dcur: snowflake.connector.cursor.DictCursor):
    dcur.execute(
        """
        create or replace table example (
            XBOOLEAN BOOLEAN, XDOUBLE DOUBLE, XFLOAT FLOAT,
            XNUMBER82 NUMBER(8,2), XNUMBER NUMBER, XDECIMAL DECIMAL, XNUMERIC NUMERIC,
            XINT INT, XINTEGER INTEGER, XBIGINT BIGINT, XSMALLINT SMALLINT, XTINYINT TINYINT, XBYTEINT BYTEINT,
            XVARCHAR20 VARCHAR(20), XVARCHAR VARCHAR, XTEXT TEXT,
            XTIMESTAMP TIMESTAMP, XTIMESTAMP_NTZ TIMESTAMP_NTZ, XTIMESTAMP_NTZ9 TIMESTAMP_NTZ(9), XTIMESTAMP_TZ TIMESTAMP_TZ, XDATE DATE, XTIME TIME,
            XBINARY BINARY, XARRAY ARRAY, XOBJECT OBJECT, XVARIANT VARIANT
        )
        """
    )
    # this table's columns shouldn't appear when describing the example table
    dcur.execute("create table derived as select XVARCHAR20 from example")

    common = {
        "kind": "COLUMN",
        "null?": "Y",
        "default": None,
        "primary key": "N",
        "unique key": "N",
        "check": None,
        "expression": None,
        "comment": None,
        "policy name": None,
        "privacy domain": None,
    }
    expected = [
        {"name": "XBOOLEAN", "type": "BOOLEAN", **common},
        {"name": "XDOUBLE", "type": "FLOAT", **common},
        {"name": "XFLOAT", "type": "FLOAT", **common},
        {"name": "XNUMBER82", "type": "NUMBER(8,2)", **common},
        {"name": "XNUMBER", "type": "NUMBER(38,0)", **common},
        {"name": "XDECIMAL", "type": "NUMBER(38,0)", **common},
        {"name": "XNUMERIC", "type": "NUMBER(38,0)", **common},
        {"name": "XINT", "type": "NUMBER(38,0)", **common},
        {"name": "XINTEGER", "type": "NUMBER(38,0)", **common},
        {"name": "XBIGINT", "type": "NUMBER(38,0)", **common},
        {"name": "XSMALLINT", "type": "NUMBER(38,0)", **common},
        {"name": "XTINYINT", "type": "NUMBER(38,0)", **common},
        {"name": "XBYTEINT", "type": "NUMBER(38,0)", **common},
        {"name": "XVARCHAR20", "type": "VARCHAR(20)", **common},
        {"name": "XVARCHAR", "type": "VARCHAR(16777216)", **common},
        {"name": "XTEXT", "type": "VARCHAR(16777216)", **common},
        {"name": "XTIMESTAMP", "type": "TIMESTAMP_NTZ(9)", **common},
        {"name": "XTIMESTAMP_NTZ", "type": "TIMESTAMP_NTZ(9)", **common},
        {"name": "XTIMESTAMP_NTZ9", "type": "TIMESTAMP_NTZ(9)", **common},
        {"name": "XTIMESTAMP_TZ", "type": "TIMESTAMP_TZ(9)", **common},
        {"name": "XDATE", "type": "DATE", **common},
        {"name": "XTIME", "type": "TIME(9)", **common},
        {"name": "XBINARY", "type": "BINARY(8388608)", **common},
        {"name": "XARRAY", "type": "ARRAY", **common},
        {"name": "XOBJECT", "type": "OBJECT", **common},
        {"name": "XVARIANT", "type": "VARIANT", **common},
    ]

    assert dcur.execute("describe table example").fetchall() == expected
    assert dcur.execute("describe table schema1.example").fetchall() == expected
    assert dcur.execute("describe table db1.schema1.example").fetchall() == expected
    assert [r.name for r in (dcur.description or ())] == [
        "name",
        "type",
        "kind",
        "null?",
        "default",
        "primary key",
        "unique key",
        "check",
        "expression",
        "comment",
        "policy name",
        "privacy domain",
    ]

    assert dcur.execute("describe table db1.schema1.derived").fetchall() == [
        # TODO: preserve varchar size when derived - this should be VARCHAR(20)
        {"name": "XVARCHAR20", "type": "VARCHAR(16777216)", **common},
    ]

    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        dcur.execute("describe table this_does_not_exist")

    # TODO: actual snowflake error is:
    # 002003 (42S02): SQL compilation error:
    # Table 'THIS_DOES_NOT_EXIST' does not exist or not authorized.
    assert "002003 (42S02): Catalog Error: Table with name THIS_DOES_NOT_EXIST does not exist!" in str(excinfo.value)


def test_describe_table_multi_column_primary_key(dcur: snowflake.connector.cursor.DictCursor) -> None:
    dcur.execute("create table example (id int, version int, name varchar, primary key (id, version))")

    dcur.execute("describe table example")

    assert [(row["name"], row["primary key"]) for row in dcur.fetchall()] == [
        ("ID", "Y"),
        ("VERSION", "Y"),
        ("NAME", "N"),
    ]


def test_describe_table_unique_key(dcur: snowflake.connector.cursor.DictCursor) -> None:
    dcur.execute("create table example (id int primary key, code varchar unique, name varchar)")

    dcur.execute("describe table example")

    assert [(row["name"], row["unique key"]) for row in dcur.fetchall()] == [
        ("ID", "N"),
        ("CODE", "Y"),
        ("NAME", "N"),
    ]


def test_describe_table_keys_ignore_same_named_table_in_other_schema(
    dcur: snowflake.connector.cursor.DictCursor,
) -> None:
    dcur.execute("create table example (id int, code varchar)")
    dcur.execute("create schema other")
    dcur.execute("create table other.example (id int primary key, code varchar unique)")

    dcur.execute("describe table schema1.example")

    assert [(row["name"], row["primary key"], row["unique key"]) for row in dcur.fetchall()] == [
        ("ID", "N", "N"),
        ("CODE", "N", "N"),
    ]


def test_describe_table_temporary_table_keys(dcur: snowflake.connector.cursor.DictCursor) -> None:
    dcur.execute("create temporary table example (id int primary key, code varchar unique, name varchar)")

    dcur.execute("describe table example")

    assert [(row["name"], row["primary key"], row["unique key"]) for row in dcur.fetchall()] == [
        ("ID", "Y", "N"),
        ("CODE", "N", "Y"),
        ("NAME", "N", "N"),
    ]


def test_describe_view(dcur: snowflake.connector.cursor.DictCursor):
    dcur.execute(
        """
        create or replace table example (
            XVARCHAR VARCHAR
            -- ,XVARCHAR20 VARCHAR(20) -- TODO: preserve varchar size
        )
        """
    )

    common = {
        "kind": "COLUMN",
        "null?": "Y",
        "default": None,
        "primary key": "N",
        "unique key": "N",
        "check": None,
        "expression": None,
        "comment": None,
        "policy name": None,
        "privacy domain": None,
    }
    expected = [
        {"name": "XVARCHAR", "type": "VARCHAR(16777216)", **common},
        # TODO: preserve varchar size
        # {"name": "XVARCHAR20", "type": "VARCHAR(20)", **common},
    ]

    dcur.execute("create view v1 as select * from example")
    assert dcur.execute("describe view v1").fetchall() == expected
    assert [r.name for r in (dcur.description or ())] == [
        "name",
        "type",
        "kind",
        "null?",
        "default",
        "primary key",
        "unique key",
        "check",
        "expression",
        "comment",
        "policy name",
        "privacy domain",
    ]


## descriptions are needed for ipython-sql/jupysql which describes every statement
def test_description_create_drop_database(dcur: snowflake.connector.cursor.DictCursor):
    dcur.execute("create database example")
    assert dcur.fetchall() == [{"status": "Database EXAMPLE successfully created."}]
    assert dcur.description == [ResultMetadata(name='status', type_code=2, display_size=16777216, internal_size=16777216, precision=None, scale=None, is_nullable=True)]  # fmt: skip
    # TODO: support drop database
    # dcur.execute("drop database example")
    # assert dcur.fetchall() == [{"status": "EXAMPLE successfully dropped."}]
    # assert dcur.description == [ResultMetadata(name='status', type_code=2, display_size=16777216, internal_size=16777216, precision=None, scale=None, is_nullable=True)]


def test_description_create_drop_schema(dcur: snowflake.connector.cursor.DictCursor):
    dcur.execute("create schema example")
    assert dcur.fetchall() == [{"status": "Schema EXAMPLE successfully created."}]
    assert dcur.description == [ResultMetadata(name='status', type_code=2, display_size=16777216, internal_size=16777216, precision=None, scale=None, is_nullable=True)]  # fmt: skip
    # drop current schema
    dcur.execute("drop schema schema1")
    assert dcur.fetchall() == [{"status": "SCHEMA1 successfully dropped."}]
    assert dcur.description == [ResultMetadata(name='status', type_code=2, display_size=16777216, internal_size=16777216, precision=None, scale=None, is_nullable=True)]  # fmt: skip


def test_description_create_alter_drop_table(dcur: snowflake.connector.cursor.DictCursor):
    dcur.execute("create table example (x int)")
    assert dcur.fetchall() == [{"status": "Table EXAMPLE successfully created."}]
    assert dcur.description == [ResultMetadata(name='status', type_code=2, display_size=16777216, internal_size=16777216, precision=None, scale=None, is_nullable=True)]  # fmt: skip
    dcur.execute("alter table example add column name varchar(20)")
    assert dcur.fetchall() == [{"status": "Statement executed successfully."}]
    assert dcur.description == [ResultMetadata(name='status', type_code=2, display_size=16777216, internal_size=16777216, precision=None, scale=None, is_nullable=True)]  # fmt: skip
    dcur.execute("drop table example")
    assert dcur.fetchall() == [{"status": "EXAMPLE successfully dropped."}]
    assert dcur.description == [ResultMetadata(name='status', type_code=2, display_size=16777216, internal_size=16777216, precision=None, scale=None, is_nullable=True)]  # fmt: skip


def test_description_create_drop_view(dcur: snowflake.connector.cursor.DictCursor):
    dcur.execute("create view example(id) as select 1")
    assert dcur.fetchall() == [{"status": "View EXAMPLE successfully created."}]
    assert dcur.description == [ResultMetadata(name='status', type_code=2, display_size=16777216, internal_size=16777216, precision=None, scale=None, is_nullable=True)]  # fmt: skip
    dcur.execute("drop view example")
    assert dcur.fetchall() == [{"status": "EXAMPLE successfully dropped."}]
    assert dcur.description == [ResultMetadata(name='status', type_code=2, display_size=16777216, internal_size=16777216, precision=None, scale=None, is_nullable=True)]  # fmt: skip


def test_description_delete(dcur: snowflake.connector.cursor.DictCursor):
    dcur.execute("create table example (x int)")
    dcur.execute("insert into example values (1), (2), (3)")
    dcur.execute("delete from example where x>1")
    assert dcur.fetchall() == [{"number of rows deleted": 2}]
    # TODO: Snowflake is actually precision=19, is_nullable=False
    # fmt: off
    assert dcur.description == [
        ResultMetadata(name='number of rows deleted', type_code=0, display_size=None, internal_size=None, precision=38, scale=0, is_nullable=True),
    ]
    # fmt: on


def test_description_insert(dcur: snowflake.connector.cursor.DictCursor):
    dcur.execute("create table example (x int)")
    dcur.execute("insert into example values (1), (2)")
    assert dcur.fetchall() == [{"number of rows inserted": 2}]
    # TODO: Snowflake is actually precision=19, is_nullable=False
    assert dcur.description == [ResultMetadata(name='number of rows inserted', type_code=0, display_size=None, internal_size=None, precision=38, scale=0, is_nullable=True)]  # fmt: skip


def test_description_int128(dcur: snowflake.connector.cursor.DictCursor):
    # duckdb count_if returns int128 / hugeint
    dcur.execute("SELECT COUNT_IF(TRUE) AS n FROM (SELECT * FROM (VALUES (1), (2)))")

    # TODO: Snowflake is actually precision=13
    assert dcur.description == [ResultMetadata(name="N", type_code=0, display_size=None, internal_size=None, precision=38, scale=0, is_nullable=True)]  # fmt: skip


def test_description_uint64(cur: snowflake.connector.cursor.DictCursor):
    cur.execute("""select array_size(parse_json('["a","b"]')) as c""")

    # TODO: Snowflake is actually precision=9
    assert cur.description == [ResultMetadata(name='C', type_code=0, display_size=None, internal_size=None, precision=38, scale=0, is_nullable=True)]  # fmt: skip


def test_description_select(dcur: snowflake.connector.cursor.DictCursor):
    dcur.execute("SELECT DATEDIFF( DAY, '2023-04-02'::DATE, '2023-04-05'::DATE) as days")
    assert dcur.fetchall() == [{"DAYS": 3}]
    # TODO: Snowflake is actually precision=9, is_nullable=False
    # fmt: off
    assert dcur.description == [
        ResultMetadata(name='DAYS', type_code=0, display_size=None, internal_size=None, precision=38, scale=0, is_nullable=True),
    ]
    # fmt: on


def test_description_update(dcur: snowflake.connector.cursor.DictCursor):
    dcur.execute("create table example (x int)")
    dcur.execute("insert into example values (1), (2), (3)")
    dcur.execute("update example set x=420 where x > 1")
    assert dcur.fetchall() == [{"number of rows updated": 2, "number of multi-joined rows updated": 0}]
    # TODO: Snowflake is actually precision=19, is_nullable=False
    # fmt: off
    assert dcur.description == [
        ResultMetadata(name='number of rows updated', type_code=0, display_size=None, internal_size=None, precision=38, scale=0, is_nullable=True),
        ResultMetadata(name='number of multi-joined rows updated', type_code=0, display_size=None, internal_size=None, precision=38, scale=0, is_nullable=True)
    ]
    # fmt: on


@pytest.mark.parametrize("kind", ["table", "temporary table"])
@pytest.mark.parametrize(
    ("declared", "described"),
    [
        ("array", "ARRAY"),
        ("varchar(10)", "VARCHAR(10)"),
        ("timestamp_tz", "TIMESTAMP_TZ(9)"),
        ("timestamp_ltz", "TIMESTAMP_LTZ(9)"),
    ],
)
def test_describe_table_of_many_columns(
    cur: snowflake.connector.cursor.SnowflakeCursor, kind: str, declared: str, described: str
):
    # the columns' metadata is written in one statement, not a row at a time
    start = time.monotonic()
    cur.execute(f"create {kind} example (" + ", ".join(f"x{i} {declared}" for i in range(1501)) + ")")
    assert time.monotonic() - start < 2

    cur.execute("describe table example")
    assert [(r[0], r[1]) for r in cur.fetchall()] == [(f"X{i}", described) for i in range(1501)]


@pytest.mark.parametrize(
    "query",
    [
        "select l from example",
        "select * from (select * from example)",
        "with c as (select * from example) select * from c",
        "select dateadd(day, 1, l) from example",
    ],
)
def test_describe_timestamp_ltz_projection(cur: snowflake.connector.cursor.SnowflakeCursor, query: str):
    cur.execute("create table example (l timestamp_ltz)")
    cur.execute(query)
    assert [d.type_code for d in (cur.description or ())] == [6]


@pytest.mark.parametrize(
    "expression",
    [
        "coalesce(l, z)",
        "coalesce(z, l)",
        "nvl(l, z)",
        "nvl2(l, l, z)",
        "iff(true, l, z)",
        "case when true then l else z end",
        "decode(1, 1, l, z)",
        "greatest(l, z)",
        "least(z, l)",
        "dateadd(day, 1, z)",
        "coalesce(null::timestamp_ltz, '2026-10-26 01:02:03+09:00'::timestamp_tz)",
    ],
)
def test_describe_timestamp_ltz_mixed_with_tz(cur: snowflake.connector.cursor.SnowflakeCursor, expression: str):
    # snowflake types an expression of a TIMESTAMP_LTZ and a TIMESTAMP_TZ as TIMESTAMP_TZ
    cur.execute("create table example (l timestamp_ltz, z timestamp_tz)")
    cur.execute(f"select {expression} from example")
    assert [d.type_code for d in (cur.description or ())] == [7]


@pytest.mark.parametrize(
    "query",
    [
        "select coalesce(l, l) from example",
        "select iff(true, l, l) from example",
        "select case when true then l else l end from example",
        "select decode(1, 1, l, l) from example",
        # sqlglot types NVL2 from 30.41
        "select nvl2(l, l, l) from example",
        "select greatest(l, l), least(l, l) from example",
        "select min(l), max(l) from example",
        "select l from example union all select l from example",
        "select x from (select coalesce(l, l) x from example)",
    ],
)
def test_describe_timestamp_ltz_of_ltz_inputs(cur: snowflake.connector.cursor.SnowflakeCursor, query: str):
    cur.execute("create table example (l timestamp_ltz, z timestamp_tz)")
    cur.execute(query)
    assert {d.type_code for d in (cur.description or ())} == {6}


@pytest.mark.parametrize(
    "query",
    [
        "select x from (select coalesce(l, z) x from example)",
        "with c as (select iff(true, l, z) x from example) select x from c",
        "select z from example union all select l from example",
    ],
)
def test_describe_timestamp_ltz_mixed_with_tz_in_a_source(cur: snowflake.connector.cursor.SnowflakeCursor, query: str):
    cur.execute("create table example (l timestamp_ltz, z timestamp_tz)")
    cur.execute(query)
    assert [d.type_code for d in (cur.description or ())] == [7]


@pytest.mark.xfail(
    strict=True,
    reason="snowflake types these as TIMESTAMP_LTZ, fakesnow infers LTZ only for an expression sqlglot types as LTZ "
    "whose every timestamp input is LTZ",
)
@pytest.mark.parametrize(
    "expression",
    ["coalesce(l, null)", "coalesce(l, n)", "greatest(l, '2026-10-26'::date)", "date_trunc('day', l)"],
)
def test_describe_timestamp_ltz_with_other_inputs(cur: snowflake.connector.cursor.SnowflakeCursor, expression: str):
    cur.execute("create table example (l timestamp_ltz, n timestamp_ntz)")
    cur.execute(f"select {expression} from example")
    assert [d.type_code for d in (cur.description or ())] == [6]


def test_describe_timestamp_ltz_quoted(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("""create table "MiXeD" ("l'Column" timestamp_ltz)""")
    cur.execute("""select "l'Column" from "MiXeD" """)
    assert [(d.name, d.type_code) for d in (cur.description or ())] == [("l'Column", 6)]


@pytest.mark.parametrize(
    "ddl,query",
    [
        ("create table if not exists example (l timestamp_tz)", "select l from example"),
        ("alter table example add column if not exists l timestamp_tz", "select l from example"),
        ("alter table example rename column l to m", "select m from example"),
        ("alter table example rename to renamed", "select l from renamed"),
    ],
)
def test_describe_timestamp_ltz_preserved(cur: snowflake.connector.cursor.SnowflakeCursor, ddl: str, query: str):
    cur.execute("create table example (l timestamp_ltz)")
    cur.execute(ddl)
    cur.execute(query)
    assert [d.type_code for d in (cur.description or ())] == [6]


def test_describe_timestamp_ltz_replaced(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create table example (l timestamp_ltz)")
    cur.execute("create or replace table example (l timestamp_tz)")
    cur.execute("select l from example")
    assert [d.type_code for d in (cur.description or ())] == [7]


def test_describe_timestamp_ltz_dropped_column(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create table example (l timestamp_ltz, n int)")
    cur.execute("alter table example drop column l")
    cur.execute("alter table example add column l timestamp_tz")
    cur.execute("select l from example")
    assert [d.type_code for d in (cur.description or ())] == [7]


@pytest.mark.parametrize("kind", ["table", "view"])
def test_describe_timestamp_ltz_created_as_cast(cur: snowflake.connector.cursor.SnowflakeCursor, kind: str):
    cur.execute(f"create {kind} example as select '2026-10-26'::timestamp_ltz as l")
    cur.execute("select l from example")
    assert [d.type_code for d in (cur.description or ())] == [6]


def test_describe_timestamp_ltz_renamed_view(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create view example as select '2026-10-26'::timestamp_ltz as l")
    cur.execute("alter view example rename to renamed")
    cur.execute("select l from renamed")
    assert [d.type_code for d in (cur.description or ())] == [6]


def test_describe_timestamp_ltz_temporary_table_added_columns(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create temporary table example (id int)")
    cur.execute("alter table example add column l1 timestamp_ltz, l2 timestamp_ltz")
    cur.execute("select l1, l2 from example")
    assert [(d.name, d.type_code) for d in (cur.description or ())] == [("L1", 6), ("L2", 6)]


def test_describe_timestamp_ltz_set_data_type(cur: snowflake.connector.cursor.SnowflakeCursor):
    # local-only: Snowflake rejects changing TIMESTAMP_LTZ to TIMESTAMP_NTZ, see
    # https://docs.snowflake.com/en/sql-reference/sql/alter-table-column, but where fakesnow allows it
    # the column mustn't keep describing as LTZ.
    cur.execute("create table example (l timestamp_ltz)")
    cur.execute("alter table example alter column l set data type timestamp_ntz")
    cur.execute("select coalesce(l, '2026-10-26'::timestamp_tz) c from example")
    assert [d.type_code for d in (cur.description or ())] == [7]


@pytest.mark.parametrize(
    "setup",
    [
        ['create schema "lower_s"', 'use schema "lower_s"'],
        ['create database "lower_d"', 'use database "lower_d"', "create schema s", "use schema s"],
    ],
    ids=["schema", "database"],
)
def test_describe_timestamp_ltz_quoted_current_namespace(
    cur: snowflake.connector.cursor.SnowflakeCursor, setup: list[str]
):
    for statement in setup:
        cur.execute(statement)
    cur.execute("create table example (l timestamp_ltz)")
    cur.execute("select l from example")
    assert [d.type_code for d in (cur.description or ())] == [6]


def test_describe_timestamp_ltz_temporary_without_executing(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create temporary table example (l timestamp_ltz, z timestamp_tz)")

    assert [(d.name, d.type_code) for d in (cur.describe("select * from example") or ())] == [("L", 6), ("Z", 7)]


@pytest.mark.parametrize("kind", ["table", "view"])
def test_describe_timestamp_ltz_rename_of_missing_source(cur: snowflake.connector.cursor.SnowflakeCursor, kind: str):
    cur.execute("create table example (l timestamp_ltz)")
    cur.execute(f"alter {kind} if exists missing rename to example")
    cur.execute("select l from example")
    assert [d.type_code for d in (cur.description or ())] == [6]


@pytest.mark.parametrize(
    "query",
    [
        "select a.z from example a(z, l)",
        "select d.z from (select l, z from example) d(z, l)",
    ],
)
def test_describe_timestamp_ltz_through_colliding_column_aliases(
    cur: snowflake.connector.cursor.SnowflakeCursor, query: str
):
    # snowflake binds a column alias that's also a column's name to that column, not to the column at its position
    cur.execute("create temporary table example (l timestamp_ltz, z timestamp_tz)")
    cur.execute(query)
    assert [d.type_code for d in (cur.description or ())] == [7]


@pytest.mark.xfail(
    strict=True,
    reason="snowflake types these as TIMESTAMP_LTZ, fakesnow doesn't infer LTZ through column alias lists or BY NAME",
)
@pytest.mark.parametrize(
    "query",
    [
        "select a.l from example a(z, l)",
        "select a.x from example a(x, y)",
        "select d.x from (select l, z from example) d(x, y)",
        "with c(z, l) as (select l, z from example) select z from c",
        "with c(x, y) as (select l, z from example) select x from c",
        "select a from (select l a from example union all by name select l a from example)",
    ],
)
def test_describe_timestamp_ltz_through_column_aliases(cur: snowflake.connector.cursor.SnowflakeCursor, query: str):
    cur.execute("create temporary table example (l timestamp_ltz, z timestamp_tz)")
    cur.execute(query)
    assert [d.type_code for d in (cur.description or ())] == [6]


@pytest.mark.parametrize(
    "query",
    [
        "select * from example join keys using (k)",
        "select * from example natural join keys",
        "select * from example join example b using (l, z)",
        "select * from example join keys using (k) union all select * from example join keys using (k)",
    ],
)
def test_describe_timestamp_ltz_star_of_join_using(cur: snowflake.connector.cursor.SnowflakeCursor, query: str):
    # sqlglot's star puts the join's key columns first, duckdb's keeps the table's order: don't pair them up wrongly
    cur.execute("create table example (l timestamp_ltz, z timestamp_tz, k int)")
    cur.execute("create table keys (k int)")
    cur.execute(query)
    assert {d.name: d.type_code for d in (cur.description or ())}["Z"] == 7


@pytest.mark.xfail(
    strict=True, reason="fakesnow lists a USING join's star in the table's order and doesn't infer LTZ through it"
)
def test_describe_timestamp_ltz_star_of_join_using_as_snowflake(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create table example (l timestamp_ltz, z timestamp_tz, k int)")
    cur.execute("create table keys (k int)")
    cur.execute("select * from example join keys using (k)")
    assert [(d.name, d.type_code) for d in (cur.description or ())] == [("K", 0), ("L", 6), ("Z", 7)]


_FLATTEN = "table(flatten(input => parse_json('[1]'))) f"


@pytest.mark.xfail(
    strict=True,
    reason="snowflake rejects a set operation of a TIMESTAMP_LTZ and a TIMESTAMP_TZ column, fakesnow runs it",
)
@pytest.mark.parametrize(
    "query",
    [
        f"select f.*, l y from example, {_FLATTEN} "
        f"union all select f.seq, l, f.path, f.index, f.value, f.this, z from example, {_FLATTEN}",
        f"with c as (select f.*, l y from example, {_FLATTEN} "
        f"union all select f.seq, l, f.path, f.index, f.value, f.this, z from example, {_FLATTEN}) select y from c",
    ],
)
def test_describe_timestamp_ltz_union_with_tz_beside_unexpanded_star(
    cur: snowflake.connector.cursor.SnowflakeCursor, query: str
):
    cur.execute("create table example (l timestamp_ltz, z timestamp_tz)")
    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        cur.execute(query)
    assert (excinfo.value.errno, excinfo.value.sqlstate) == (1790, "42601")


@pytest.mark.parametrize(
    "query",
    [
        f"select f.*, z y from example, {_FLATTEN}",
        f"with c as (select f.*, l x, z y from example, {_FLATTEN}) select x, y from c",
        f"select f.*, z y from example, {_FLATTEN} union all select f.*, z from example, {_FLATTEN}",
        f"select f.*, z y from example, {_FLATTEN} "
        f"union all select f.seq, f.key, f.path, f.index, f.value, f.this, z from example, {_FLATTEN}",
    ],
)
def test_describe_timestamp_ltz_beside_unexpanded_star(cur: snowflake.connector.cursor.SnowflakeCursor, query: str):
    # f.* is several columns, so the selects don't line up with the result's columns by position: don't report the
    # TIMESTAMP_TZ column Y as LTZ
    cur.execute("create table example (l timestamp_ltz, z timestamp_tz)")
    cur.execute(query)
    assert {d.name: d.type_code for d in (cur.description or ())}["Y"] == 7


@pytest.mark.xfail(strict=True, reason="fakesnow doesn't infer LTZ in a query with a star it can't expand")
def test_describe_timestamp_ltz_with_flatten_star(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create table example (l timestamp_ltz)")
    cur.execute(f"select l, f.* from example, {_FLATTEN}")
    assert [(d.name, d.type_code) for d in (cur.description or ())][:1] == [("L", 6)]


def _cte_chain(levels: int, data_type: str) -> str:
    first = "c0 as (select " + ", ".join(f"null::{data_type} x{i}" for i in range(6)) + ")"
    rest = [f"c{i} as (select * from c{i - 1})" for i in range(1, levels)]
    return "with " + ", ".join([first, *rest]) + f" select x0 from c{levels - 1}"


@pytest.mark.parametrize(("data_type", "type_code"), [("timestamp_tz", 7), ("timestamp_ltz", 6)])
def test_describe_timestamp_ltz_through_cte_chain(
    cur: snowflake.connector.cursor.SnowflakeCursor, data_type: str, type_code: int
):
    # each CTE's columns are typed once, however many columns read them
    start = time.monotonic()
    cur.execute(_cte_chain(10, data_type))
    assert time.monotonic() - start < 2
    assert [d.type_code for d in (cur.description or ())] == [type_code]


@pytest.mark.parametrize(
    "width",
    [
        1500,
        pytest.param(
            6000,
            marks=pytest.mark.skipif(
                bool(os.getenv("TEST_SERVER")),
                reason="fakesnow takes longer than fakesnow.server's 1s default query timeout to run 6,000 columns",
            ),
        ),
    ],
)
def test_describe_timestamp_ltz_of_a_wide_query(
    cur: snowflake.connector.cursor.SnowflakeCursor, monkeypatch: pytest.MonkeyPatch, width: int
):
    # a statement with nothing TIMESTAMP_LTZ in it skips the inference. fakesnow itself takes some seconds to run
    # 6,000 columns, so only the 1,500 must run in under 2s.
    inferring = []
    describe = fakesnow.cursor.FakeSnowflakeCursor._describe_timestamp_ltz  # noqa: SLF001

    def timed(self: fakesnow.cursor.FakeSnowflakeCursor, *args: Any) -> list:
        start = time.monotonic()
        try:
            return describe(self, *args)
        finally:
            inferring.append(time.monotonic() - start)

    monkeypatch.setattr(fakesnow.cursor.FakeSnowflakeCursor, "_describe_timestamp_ltz", timed)
    start = time.monotonic()
    cur.execute("select * from (select " + ", ".join(f"null::timestamp_tz x{i}" for i in range(width)) + ")")
    elapsed = time.monotonic() - start

    assert {d.type_code for d in (cur.description or ())} == {7}
    assert sum(inferring) < 2
    assert width > 1500 or elapsed < 2


@pytest.mark.parametrize(
    "query",
    [
        "select cast('2024-01-01 00:00:00' as timestamp_ltz)",
        "select try_cast('2024-01-01 00:00:00' as timestamp_ltz)",
        "select to_timestamp_ltz('2024-01-01 00:00:00')",
        "select '2024-01-01 00:00:00'::timestamp_ltz",
        "select l, 'tag' from example",
        "select l, i::varchar from example",
    ],
)
def test_describe_timestamp_ltz_unaliased(cur: snowflake.connector.cursor.SnowflakeCursor, query: str):
    # qualify names an unaliased cast or literal by what's in it, duckdb by its own SQL for it
    cur.execute("create table example (l timestamp_ltz, i int)")
    cur.execute(query)
    assert [d.type_code for d in (cur.description or ())][:1] == [6]


def _ltz_columns(width: int) -> str:
    return ", ".join(f"null::timestamp_ltz x{i}" for i in range(width))


@pytest.mark.skipif(
    bool(os.getenv("TEST_SERVER")),
    reason="fakesnow takes about as long as fakesnow.server's 1s default network timeout to run 1,500 columns",
)
def test_describe_timestamp_ltz_of_a_wide_select(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute(f"select {_ltz_columns(1500)}")
    assert {d.type_code for d in (cur.description or ())} == {6}


_QUERIES_TOO_LARGE_TO_INFER = pytest.mark.parametrize(
    "query",
    [
        f"with c0 as (select {_ltz_columns(1500)}), c1 as (select * from c0), c2 as (select * from c1) select * from c2",
        f"with c0 as (select {_ltz_columns(500)}), "
        + ", ".join(f"c{i} as (select * from c{i - 1})" for i in range(1, 10))
        + " select * from c9",
    ],
    ids=["3-ctes-of-1500", "10-ctes-of-500"],
)


@pytest.mark.skipif(
    bool(os.getenv("TEST_SERVER")),
    reason="fakesnow takes about as long as fakesnow.server's 1s default network timeout to run these, without inferring",
)
@_QUERIES_TOO_LARGE_TO_INFER
def test_describe_timestamp_ltz_of_a_query_too_large_to_infer(
    cur: snowflake.connector.cursor.SnowflakeCursor, monkeypatch: pytest.MonkeyPatch, query: str
):
    # local-only: qualifying and typing a statement this large takes longer than running it, so it isn't
    qualified = []
    monkeypatch.setattr(fakesnow.cursor, "qualify", lambda *args, **kwargs: qualified.append(args))
    start = time.monotonic()
    cur.execute(query)
    assert time.monotonic() - start < 2
    assert qualified == []


@pytest.mark.xfail(strict=True, reason="fakesnow doesn't infer TIMESTAMP_LTZ for a statement this large")
@_QUERIES_TOO_LARGE_TO_INFER
def test_describe_timestamp_ltz_of_a_large_query(cur: snowflake.connector.cursor.SnowflakeCursor, query: str):
    cur.execute(query)
    assert {d.type_code for d in (cur.description or ())} == {6}


def _too_large_statement() -> str:
    query = "select " + ", ".join(f"null::timestamp_tz x{i}" for i in range(1500))
    for _ in range(6):
        query = f"select * from ({query})"
    # current_timestamp is a TIMESTAMP_LTZ, so the statement isn't skipped for having none
    return f"with unused as (select current_timestamp) {query}"


@pytest.mark.skipif(
    bool(os.getenv("TEST_SERVER")),
    reason="fakesnow takes about as long as fakesnow.server's 1s default network timeout to run it; see test_server",
)
def test_describe_timestamp_ltz_of_a_statement_too_large_to_infer(
    cur: snowflake.connector.cursor.SnowflakeCursor, monkeypatch: pytest.MonkeyPatch
):
    qualified = []
    monkeypatch.setattr(fakesnow.cursor, "qualify", lambda *args, **kwargs: qualified.append(args))
    cur.execute(_too_large_statement())
    assert {d.type_code for d in (cur.description or ())} == {7}
    assert qualified == []


def test_describe_timestamp_ltz_of_stars_too_large_to_infer(
    cur: snowflake.connector.cursor.SnowflakeCursor, monkeypatch: pytest.MonkeyPatch
):
    # a star is as many columns as it expands to: 1,500 through 13 queries is too many to infer
    cur.execute("create table example (" + ", ".join(f"x{i} timestamp_tz" for i in range(1500)) + ", l timestamp_ltz)")
    query = "select * exclude (l) from example"
    for _ in range(12):
        query = f"select * from ({query})"
    qualified = []
    monkeypatch.setattr(fakesnow.cursor, "qualify", lambda *args, **kwargs: qualified.append(args))
    start = time.monotonic()
    cur.execute(query)
    assert time.monotonic() - start < 2
    assert {d.type_code for d in (cur.description or ())} == {7}
    assert qualified == []


@pytest.mark.parametrize(
    ("query", "type_codes"),
    [
        # a's small is the table, the outer small is the CTE that reads a
        ("with a as (select * from small), small as (select * from a) select * from small", [0, 6, 7]),
        ("select * from (small a join other b on a.id = b.id)", [0, 6, 7, 0]),
        ("select a.* from (small a join other b on a.id = b.id)", [0, 6, 7]),
        ("select * from ((small a join other b on a.id = b.id) join third c on c.id = a.id)", [0, 6, 7, 0, 0]),
    ],
    ids=[
        "cte-named-like-an-earlier-table",
        "parenthesised-join",
        "parenthesised-join-alias-star",
        "left-nested-parenthesised-join",
    ],
)
def test_describe_timestamp_ltz_through_star_sources(
    cur: snowflake.connector.cursor.SnowflakeCursor, query: str, type_codes: list[int]
):
    cur.execute("create table small (id int, l timestamp_ltz, z timestamp_tz)")
    cur.execute("create table other (id int)")
    cur.execute("create table third (id int)")
    cur.execute(query)
    assert [d.type_code for d in (cur.description or ())] == type_codes


def test_describe_timestamp_ltz_of_stars_over_same_named_tables(
    cur: snowflake.connector.cursor.SnowflakeCursor, monkeypatch: pytest.MonkeyPatch
):
    # local-only: each table of the same name counts, so 10 tables of 301 columns are too many to infer
    for i in range(10):
        cur.execute(f"create schema db1.s{i}")
        cur.execute(
            f"create table db1.s{i}.t (" + ", ".join(f"x{j} timestamp_tz" for j in range(300)) + ", l timestamp_ltz)"
        )
    qualified = []
    monkeypatch.setattr(fakesnow.cursor, "qualify", lambda *args, **kwargs: qualified.append(args))
    cur.execute("select * from " + ", ".join(f"db1.s{i}.t" for i in range(10)))
    assert qualified == []


def _star_under_a_cte_named_like_its_table() -> str:
    # the inner example is only that CTE's, so the outer stars read the table of 1,501 columns
    query = "select * exclude (l) from example"
    for _ in range(36):
        query = f"select * from ({query})"
    return f"with unused as (with example as (select 1 x) select * from example) {query}"


def test_describe_timestamp_ltz_of_stars_beside_a_cte_named_like_their_table(
    cur: snowflake.connector.cursor.SnowflakeCursor, monkeypatch: pytest.MonkeyPatch
):
    cur.execute("create table example (" + ", ".join(f"x{i} timestamp_tz" for i in range(1500)) + ", l timestamp_ltz)")
    qualified = []
    monkeypatch.setattr(fakesnow.cursor, "qualify", lambda *args, **kwargs: qualified.append(args))
    cur.execute(_star_under_a_cte_named_like_its_table())
    assert {d.type_code for d in (cur.description or ())} == {7}
    assert qualified == []


def test_describe_timestamp_ltz_of_stars_over_a_join_to_a_derived_table(
    cur: snowflake.connector.cursor.SnowflakeCursor, monkeypatch: pytest.MonkeyPatch
):
    # local-only: the derived table's join to a table of 1,500 columns counts, so 13 levels are too many to infer
    cur.execute("create table small (id int, l timestamp_ltz, z timestamp_tz)")
    cur.execute("create table wide (" + ", ".join(f"x{i} timestamp_tz" for i in range(1500)) + ")")
    query = "select * from ((select * from small) a join wide b on true)"
    for _ in range(12):
        query = f"select * from ({query})"
    qualified = []
    monkeypatch.setattr(fakesnow.cursor, "qualify", lambda *args, **kwargs: qualified.append(args))
    start = time.monotonic()
    cur.execute(query)
    assert time.monotonic() - start < 2
    assert qualified == []


@pytest.mark.parametrize(
    ("query", "too_large"),
    [
        ("select * from small", False),
        ("select * from (small a join other b on a.id = b.id)", False),
        ("select * from ((select * from small) a join other b on true)", False),
        ("select * from (select * from small union all select * from small)", False),
        ("select l, count(*) from small group by l", False),
        ("select * from small, lateral flatten(input => parse_json('[1]')) f", True),
        ("select * from table(flatten(input => parse_json('[1]'))) f", True),
        ("select * from (values (1)) v", True),
        ("select * from small pivot (max(id) for z in ('a')) p", True),
        ("select * from ((select * from small)) pivot (max(id) for z in ('a'))", True),
        ("select * from small s join ((select * from small)) pivot (max(id) for z in ('a')) p on true", True),
        ("select * from small unpivot (v for k in (l, z))", True),
        ("select * from small sample (10)", True),
        ("select * from unknown", True),
        ("select object_construct(*) from unknown", True),
        ("select * from (select * from small union all by name select * from unknown)", True),
    ],
)
def test_describe_timestamp_ltz_statement_size(query: str, too_large: bool):
    # the width of the stars of a statement too large to infer is never under-estimated: a source it doesn't
    # recognise counts as too many columns
    small = [("DB1", "SCHEMA1", "SMALL", column, None) for column in ("ID", "L", "Z")]
    other = [("DB1", "SCHEMA1", "OTHER", "ID", None)]
    statement = sqlglot.parse_one(query, dialect="snowflake")
    assert fakesnow.cursor._too_large_to_infer(statement, small + other) is too_large  # noqa: SLF001


def _stars_over_a_pivot() -> str:
    # the pivot has 1,501 columns, though it reads 3
    query = "select * from narrow pivot (max(z) for k in (" + ", ".join(str(i) for i in range(1500)) + "))"
    for _ in range(36):
        query = f"select * from ({query})"
    return query


@pytest.mark.skipif(
    bool(os.getenv("TEST_SERVER")),
    reason="fakesnow takes about as long as fakesnow.server's 1s default network timeout to run it; see test_server",
)
def test_describe_timestamp_ltz_of_stars_over_a_pivot(
    cur: snowflake.connector.cursor.SnowflakeCursor, monkeypatch: pytest.MonkeyPatch
):
    # local-only: a pivot's columns aren't counted, so it's too many to infer
    cur.execute("create table narrow (k int, z timestamp_tz, l timestamp_ltz)")
    qualified = []
    monkeypatch.setattr(fakesnow.cursor, "qualify", lambda *args, **kwargs: qualified.append(args))
    start = time.monotonic()
    cur.execute(_stars_over_a_pivot())
    assert time.monotonic() - start < 2
    assert qualified == []


def test_describe_timestamp_ltz_of_a_cte_named_like_a_wide_table(cur: snowflake.connector.cursor.SnowflakeCursor):
    # the CTE is the example the star reads, not the table of 1,501 columns
    cur.execute("create table example (" + ", ".join(f"x{i} timestamp_tz" for i in range(1500)) + ", l timestamp_ltz)")
    cur.execute("with example as (select current_timestamp() l) select * from example")
    assert [d.type_code for d in (cur.description or ())] == [6]
