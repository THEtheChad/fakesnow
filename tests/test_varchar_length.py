"""VARCHAR(n) lengths: Snowflake rejects a string longer than its column or sized cast, it never truncates one."""

from __future__ import annotations

import contextlib
import os
import tempfile

import pandas as pd
import pytest
import snowflake.connector
import snowflake.connector.cursor
import snowflake.connector.pandas_tools
from snowflake.connector.errors import ProgrammingError

# Snowflake rejects these too, but only a value that's directly a string literal or a bind parameter is checked, see
# fakesnow.transforms.text_length.is_checked
NOT_CHECKED = pytest.mark.xfail(
    raises=pytest.fail.Exception,
    reason="only a string literal, bind parameter or stored text column is checked, not an expression",
    strict=True,
)


# Snowflake rejects these too, but a value read from a column isn't checked: the text stored in it may be DuckDB's for a
# value Snowflake formats differently, eg: '1.0' where Snowflake stores '1'
COLUMN_NOT_CHECKED = pytest.mark.xfail(
    raises=pytest.fail.Exception,
    reason="a value read from a column isn't checked, as the text stored in it may be DuckDB's",
    strict=True,
)


def message(error: ProgrammingError) -> str:
    """The error as str() gives it in-process, without the request id the connector appends to a server's."""
    return f"{error.errno:06d} ({error.sqlstate}): {error.raw_msg}"


def test_insert(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create table example (id int, name varchar(5))")

    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute("insert into example (name, id) values ('abcdef', 1)")

    assert message(excinfo.value) == (
        "100078 (22000): DML operation to table EXAMPLE failed on column NAME with error: "
        "String 'abcdef' is too long and would be truncated"
    )


def test_insert_writes_no_rows(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create table example (id int, name varchar(5))")

    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute("insert into example values (1, 'abc'), (2, 'abcdef')")
    assert (excinfo.value.errno, excinfo.value.sqlstate) == (100078, "22000")

    cur.execute("select count(*) from example")
    assert cur.fetchall() == [(0,)]


@pytest.mark.parametrize(
    "value",
    [
        "'abcdef'",
        pytest.param("other", marks=COLUMN_NOT_CHECKED),
        pytest.param("name || 'def'", marks=NOT_CHECKED),
    ],
)
def test_update(cur: snowflake.connector.cursor.SnowflakeCursor, value: str):
    cur.execute("create table example (id int, name varchar(5), other varchar)")
    cur.execute("insert into example values (1, 'abc', 'abcdef')")

    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute(f"update example set name = {value} where id = 1")

    assert message(excinfo.value) == (
        "100078 (22000): DML operation to table EXAMPLE failed on column NAME with error: "
        "String 'abcdef' is too long and would be truncated"
    )
    cur.execute("select name from example")
    assert cur.fetchall() == [("abc",)]


@pytest.mark.parametrize(
    ("table", "expected"),
    [
        ('"EXAMPLE"', "EXAMPLE"),
        ("db1.schema1.example", "DB1.SCHEMA1.EXAMPLE"),
        ('"Mixed table"', '"Mixed table"'),
        ('schema1."Mixed table"', 'SCHEMA1."Mixed table"'),
    ],
)
def test_error_names(cur: snowflake.connector.cursor.SnowflakeCursor, table: str, expected: str):
    # Snowflake names the table as written, with unquoted parts upper-cased, and the column unquoted.
    cur.execute('create table example ("name" varchar(5))')
    cur.execute('create table "Mixed table" ("name" varchar(5))')

    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute(f"insert into {table} values ('abcdef')")

    assert message(excinfo.value) == (
        f"100078 (22000): DML operation to table {expected} failed on column name with error: "
        "String 'abcdef' is too long and would be truncated"
    )


@pytest.mark.parametrize(
    ("value", "shown"),
    [
        ("x" * 200, "x" * 200),
        ("x" * 201, "x" * 200 + "..."),
        ("é" * 101, "é" * 100 + "..."),
        ("a" * 199 + "é", "a" * 199 + "..."),
    ],
    ids=["200 bytes", "201 bytes", "multibyte", "split character"],
)
def test_error_value_shortened(cur: snowflake.connector.cursor.SnowflakeCursor, value: str, shown: str):
    # Snowflake shows at most the first 200 bytes of the value, without splitting a character.
    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute(f"select '{value}'::varchar(5)")

    assert message(excinfo.value) == f"100078 (22000): String '{shown}' is too long and would be truncated"


def test_error_column_contains_message(cur: snowflake.connector.cursor.SnowflakeCursor):
    # Shorten only the value, even when the column contains the message's delimiter.
    column = "String '" + "a" * 210
    cur.execute(f'create table example ("{column}" varchar(2))')

    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute("insert into example values ('abc')")

    assert message(excinfo.value) == (
        f"100078 (22000): DML operation to table EXAMPLE failed on column {column} with error: "
        "String 'abc' is too long and would be truncated"
    )


def test_counts_characters(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create table example (name varchar(5))")

    # five 2-byte characters fit in VARCHAR(5), the length is in characters not bytes
    cur.execute("insert into example values ('ééééé')")

    cur.execute("select name from example")
    assert cur.fetchall() == [("ééééé",)]


def test_counts_trailing_spaces(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create table example (name varchar(5))")

    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute("insert into example values ('abcde ')")

    assert message(excinfo.value) == (
        "100078 (22000): DML operation to table EXAMPLE failed on column NAME with error: "
        "String 'abcde ' is too long and would be truncated"
    )


def test_after_alter_set_data_type(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create table example (name varchar(5))")
    cur.execute("alter table example alter column name set data type varchar(10)")

    cur.execute("insert into example values ('abcdef')")

    cur.execute("select name from example")
    assert cur.fetchall() == [("abcdef",)]


def test_of_dropped_table(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create table example (name varchar(5))")
    cur.execute("drop table example")
    cur.execute("create table example as select 'abc'::varchar as name")

    cur.execute("insert into example values ('abcdef')")

    cur.execute("select name from example order by name")
    assert cur.fetchall() == [("abc",), ("abcdef",)]


@pytest.mark.parametrize(
    "source",
    [
        "select 'abcdef'",
        "select 'abcdef' as v",
        pytest.param("select v from source", marks=COLUMN_NOT_CHECKED),
        pytest.param("select s.v as w from source s", marks=COLUMN_NOT_CHECKED),
        pytest.param("select * from source", marks=COLUMN_NOT_CHECKED),
        pytest.param("select 'abc' union all select 'abcdef'", marks=NOT_CHECKED),
        pytest.param("with src as (select 'abcdef' as name) select name from src", marks=NOT_CHECKED),
        pytest.param("select v from (select v from source)", marks=NOT_CHECKED),
        pytest.param("select lower(v) from source", marks=NOT_CHECKED),
    ],
)
def test_insert_query(cur: snowflake.connector.cursor.SnowflakeCursor, source: str):
    cur.execute('create table example ("name" varchar(5))')
    cur.execute("create table source (v varchar)")
    cur.execute("insert into source values ('abcdef')")

    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute(f'insert into db1.schema1.example ("name") {source}')

    assert message(excinfo.value) == (
        "100078 (22000): DML operation to table DB1.SCHEMA1.EXAMPLE failed on column name with error: "
        "String 'abcdef' is too long and would be truncated"
    )
    cur.execute("select count(*) from example")
    assert cur.fetchall() == [(0,)]


def test_insert_query_within_limit(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create table example (id int, name varchar(5), other varchar)")
    cur.execute("create table source (id int, name varchar, other varchar)")
    cur.execute("insert into source values (2, 'def', 'y'), (1, 'abcde', 'x')")

    cur.execute("insert into example select * from source order by id")
    cur.execute("insert into example (other, name) select other, name from source where id = 1")

    cur.execute("select * from example order by id nulls last")
    assert cur.fetchall() == [(1, "abcde", "x"), (2, "def", "y"), (None, "abcde", "x")]


@pytest.mark.parametrize("value", ["123", "NULL"])
def test_insert_conversion(cur: snowflake.connector.cursor.SnowflakeCursor, value: str):
    cur.execute("create table example (name varchar(5))")
    cur.execute(f"insert into example values ({value})")
    cur.execute("select name from example")
    assert cur.fetchall() == [(None if value == "NULL" else value,)]


def test_update_conversion(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create table example (name varchar(5))")
    cur.execute("insert into example values ('abc')")
    cur.execute("update example set name = 123")
    cur.execute("select name from example")
    assert cur.fetchall() == [("123",)]


@pytest.mark.xfail(
    raises=pytest.fail.Exception,
    reason="only text is checked: DuckDB formats other values differently from Snowflake, eg: 100.0 as '100.0'",
    strict=True,
)
@pytest.mark.parametrize("statement", ["insert into example values (123456)", "update example set name = 123456"])
def test_numeric_overflow(cur: snowflake.connector.cursor.SnowflakeCursor, statement: str):
    cur.execute("create table example (name varchar(5))")
    cur.execute("insert into example values ('abc')")

    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute(statement)

    assert message(excinfo.value) == (
        "100078 (22000): DML operation to table EXAMPLE failed on column NAME with error: "
        "String '123456' is too long and would be truncated"
    )


@pytest.mark.parametrize("statement", ["insert into example values (default)", "update example set name = default"])
def test_default(cur: snowflake.connector.cursor.SnowflakeCursor, statement: str):
    cur.execute("create table example (name varchar(5) default 'abc')")
    cur.execute("insert into example values ('abc')")
    cur.execute(statement)
    cur.execute("select distinct name from example")
    assert cur.fetchall() == [("abc",)]


@pytest.mark.parametrize("statement", ["insert into example values (default)", "update example set name = default"])
def test_default_too_long(cur: snowflake.connector.cursor.SnowflakeCursor, statement: str):
    # Snowflake accepts a DEFAULT longer than its column, and checks it when it's written
    cur.execute("create table example (name varchar(3) default 'abcd')")
    cur.execute("insert into example values ('abc')")

    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute(statement)

    assert message(excinfo.value) == (
        "100078 (22000): DML operation to table EXAMPLE failed on column NAME with error: "
        "String 'abcd' is too long and would be truncated"
    )


@pytest.mark.xfail(
    raises=pytest.fail.Exception, reason="the DEFAULT of a column an INSERT leaves out isn't checked", strict=True
)
def test_default_too_long_omitted_column(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create table example (id int, name varchar(3) default 'abcd')")

    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute("insert into example (id) values (1)")

    assert message(excinfo.value) == (
        "100078 (22000): DML operation to table EXAMPLE failed on column NAME with error: "
        "String 'abcd' is too long and would be truncated"
    )


@pytest.mark.parametrize(
    "query",
    [
        "select 'abcdef'::varchar(5)",
        "select cast('abcdef' as varchar(5))",
        pytest.param("select ('abcdef'::varchar(5))::varchar(10)", marks=NOT_CHECKED),
        pytest.param("select try_cast('abcdef'::varchar(5) as varchar(10))", marks=NOT_CHECKED),
        "select 'abcdef'::char(5)",
        "select 'abcdef'::character(5)",
        "select 'abcdef'::text(5)",
        "select 'abcdef'::nvarchar(5)",
        "select 'abcdef'::character varying(5)",
    ],
)
def test_cast(cur: snowflake.connector.cursor.SnowflakeCursor, query: str):
    # https://docs.snowflake.com/en/sql-reference/functions/cast
    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute(query)
    assert message(excinfo.value) == "100078 (22000): String 'abcdef' is too long and would be truncated"


def test_cast_char_without_length(cur: snowflake.connector.cursor.SnowflakeCursor):
    # CHAR is CHAR(1)
    cur.execute("select 'a'::char")
    assert cur.fetchall() == [("a",)]

    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute("select 'ab'::char")
    assert message(excinfo.value) == "100078 (22000): String 'ab' is too long and would be truncated"


@pytest.mark.xfail(
    raises=pytest.fail.Exception,
    reason="only text is checked: DuckDB formats other values differently from Snowflake, eg: 100.0 as '100.0'",
    strict=True,
)
@pytest.mark.parametrize("value", ["123456", "1.5", "true", "'2020-01-01'::date"])
def test_cast_converts_first(cur: snowflake.connector.cursor.SnowflakeCursor, value: str):
    # Snowflake checks the value's text
    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute(f"select {value}::varchar(2)")
    assert (excinfo.value.errno, excinfo.value.sqlstate) == (100078, "22000")


@pytest.mark.xfail(
    raises=pytest.fail.Exception,
    reason="only text Snowflake gives as DuckDB does is checked, not text made from a number, eg: TO_VARCHAR",
    strict=True,
)
@pytest.mark.parametrize(
    "query",
    [
        "select to_varchar(123456)::varchar(3)",
        "select x::varchar(3) from (select to_varchar(n) as x from source)",
    ],
)
def test_cast_formatted_text(cur: snowflake.connector.cursor.SnowflakeCursor, query: str):
    # Snowflake checks text it formats from a number too
    cur.execute("create table source (v varchar, n number(5, 1))")
    cur.execute("insert into source values ('abcd', 100.0)")
    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute(query)
    assert (excinfo.value.errno, excinfo.value.sqlstate) == (100078, "22000")


@pytest.mark.xfail(
    raises=pytest.fail.Exception,
    reason="only text Snowflake gives as DuckDB does is checked, not text made from a number, eg: a scalar subquery's",
    strict=True,
)
def test_update_scalar_subquery(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create table source (v varchar)")
    cur.execute("insert into source values ('abcd')")
    cur.execute("create table example (v varchar(3))")
    cur.execute("insert into example values ('ab')")
    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute("update example set v = (select v from source)")
    assert (excinfo.value.errno, excinfo.value.sqlstate) == (100078, "22000")


@pytest.mark.parametrize(
    "query",
    [
        "select (100.0::varchar)::varchar(3)",
        "select to_char(100.0)::varchar(3)",
        "select ('a' || 1.0)::varchar(3)",
        "select concat('a', 1.0)::varchar(3)",
    ],
)
def test_cast_text_snowflake_formats_shorter(cur: snowflake.connector.cursor.SnowflakeCursor, query: str):
    # text made from a number, which Snowflake formats shorter than DuckDB, eg: 'a1', isn't checked
    cur.execute(query)
    assert len(cur.fetchall()) == 1


def test_cast_to_varchar_number_back(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("select to_varchar(100.0)::varchar(3)::number as n")
    assert cur.fetchall() == [(100,)]


@pytest.mark.parametrize(
    ("query", "value"),
    [
        pytest.param("select v::varchar(3) from source", "abcd", marks=COLUMN_NOT_CHECKED),
        pytest.param("select s.v::varchar(3) as x from source s", "abcd", marks=COLUMN_NOT_CHECKED),
        pytest.param("select upper('abcdef')::varchar(3)", "ABCDEF", marks=NOT_CHECKED),
        pytest.param("select substr('abcdef', 1, 4)::varchar(3)", "abcd", marks=NOT_CHECKED),
        pytest.param("select ('ab' || 'cd')::varchar(3)", "abcd", marks=NOT_CHECKED),
        pytest.param("select trim('  abcd  ')::varchar(3)", "abcd", marks=NOT_CHECKED),
        pytest.param("select coalesce(null, 'abcd')::varchar(3)", "abcd", marks=NOT_CHECKED),
        pytest.param("select iff(true, 'abcd', 'x')::varchar(3)", "abcd", marks=NOT_CHECKED),
        pytest.param("select x::varchar(3) from (select v as x from source)", "abcd", marks=NOT_CHECKED),
        pytest.param(
            "with c as (select upper(v) as x from source) select x::varchar(3) from c", "ABCD", marks=NOT_CHECKED
        ),
    ],
)
def test_cast_text(cur: snowflake.connector.cursor.SnowflakeCursor, query: str, value: str):
    # a sized cast of a string literal is checked, of a column or any other expression isn't
    cur.execute("create table source (v varchar, n number(5, 1))")
    cur.execute("insert into source values ('abcd', 100.0)")
    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute(query)
    assert message(excinfo.value) == f"100078 (22000): String '{value}' is too long and would be truncated"


@pytest.mark.parametrize(
    "statement",
    [
        # Snowflake gives a VALUES column one type, a number here, so '01' is written as '1'
        "insert into example values ('01'), (2)",
        "update example set v = to_varchar(100.0)",
        "insert into example select to_char(n) from source",
    ],
)
def test_write_text_snowflake_formats_shorter(cur: snowflake.connector.cursor.SnowflakeCursor, statement: str):
    cur.execute("create table source (n number(4, 0))")
    cur.execute("insert into source values (100)")
    cur.execute("create table example (v varchar(3))")
    cur.execute("insert into example values ('ab')")
    cur.execute(statement)


def test_write_values_text(cur: snowflake.connector.cursor.SnowflakeCursor):
    # a VALUES column of text, or NULL, is text
    cur.execute("create table example (v varchar(3))")
    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute("insert into example values ('abcd'), (null)")
    assert message(excinfo.value) == (
        "100078 (22000): DML operation to table EXAMPLE failed on column V with error: "
        "String 'abcd' is too long and would be truncated"
    )


@pytest.mark.parametrize(
    "query",
    [
        "select 100.0::varchar(3)",
        "select (100.0::float)::varchar(3)",
        "select (1.0::float)::varchar(1)",
        "select sum(1)::varchar(1)",
        "select cast(100.0 as varchar(3)) as v",
    ],
)
def test_cast_number_snowflake_formats_shorter(cur: snowflake.connector.cursor.SnowflakeCursor, query: str):
    # Snowflake formats these as '100' and '1', which fit, where DuckDB's text, eg: '100.0', wouldn't
    cur.execute(query)
    assert len(cur.fetchall()) == 1


@pytest.mark.parametrize("value", ["100.0", "100.0::float"])
def test_write_number_snowflake_formats_shorter(cur: snowflake.connector.cursor.SnowflakeCursor, value: str):
    cur.execute("create table example (v varchar(3))")
    cur.execute(f"insert into example values ({value})")
    cur.execute(f"update example set v = {value}")
    cur.execute("select count(*) from example")
    assert cur.fetchall() == [(1,)]


@pytest.mark.parametrize("type_", ["varchar", "string", "text"])
def test_cast_without_length(cur: snowflake.connector.cursor.SnowflakeCursor, type_: str):
    cur.execute(f"select repeat('x', 100)::{type_}")
    assert cur.fetchall() == [("x" * 100,)]


@pytest.mark.parametrize(
    "query",
    [
        "create table example (name varchar(5)) as select 'abcdef'",
        "create table example as select 'abcdef'::varchar(5) as name",
        "create table example (name char(5)) as select 'abcdef'",
        "create table example as select 'abcdef'::char(5) as name",
    ],
)
def test_create_table_as(cur: snowflake.connector.cursor.SnowflakeCursor, query: str):
    # Snowflake reports CTAS as a DML operation on the fully qualified table.
    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute(query)
    assert message(excinfo.value) == (
        "100078 (22000): DML operation to table DB1.SCHEMA1.EXAMPLE failed on column NAME with error: "
        "String 'abcdef' is too long and would be truncated"
    )


@pytest.mark.parametrize(
    "query",
    [
        "create table example (name varchar(5)) as select 'abc' as name",
        "create table example as select 'abc'::varchar(5) as name",
    ],
)
def test_create_table_as_keeps_length(cur: snowflake.connector.cursor.SnowflakeCursor, query: str):
    cur.execute(query)

    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute("insert into example values ('abcdef')")
    assert message(excinfo.value) == (
        "100078 (22000): DML operation to table EXAMPLE failed on column NAME with error: "
        "String 'abcdef' is too long and would be truncated"
    )


@pytest.mark.parametrize(
    ("query", "value"),
    [
        # a cast inside a CTAS's column doesn't give it a length, only one of the whole column does
        ("create table example as select length('ab'::varchar(2)) as v", "100"),
        # a concatenation is as long as its parts together, VARCHAR(6) here, see test_create_table_as_concatenation
        ("create table example as select 'ab'::varchar(2) || 'cdef' as v", "'abcdef'"),
        (
            "create table example as select case when 'ab'::varchar(2) = 'ab' then 'longstring' else 'x' end as v",
            "'abcdef'",
        ),
        ("create table example as select ('ab'::varchar(2) = 'ab') as v", "true"),
        # a set operation's column is as long as its longest
        ("create table example as select 'ab'::varchar(2) as v union all select 'abcdef'", "'abcdef'"),
    ],
)
def test_create_table_as_inner_cast(cur: snowflake.connector.cursor.SnowflakeCursor, query: str, value: str):
    cur.execute(query)
    cur.execute(f"insert into example values ({value})")
    assert cur.fetchall() == [(1,)]


@pytest.mark.parametrize(
    ("query", "column"),
    [
        ("create table example as select name from source", "NAME"),
        ("create table example as select source.name as renamed from source", "RENAMED"),
        ("create table example as select s.name from source s where s.id > 0 order by name", "NAME"),
        ("create table example as select * from source", "NAME"),
        ("create table example clone source", "NAME"),
    ],
)
def test_create_table_as_keeps_source_length(cur: snowflake.connector.cursor.SnowflakeCursor, query: str, column: str):
    cur.execute("create table source (name varchar(2), id int)")
    cur.execute("insert into source values ('ab', 1)")
    cur.execute(query)

    cur.execute("describe table example")
    assert (column, "VARCHAR(2)") in [row[:2] for row in cur.fetchall()]
    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute(f"insert into example ({column}) values ('abc')")
    assert message(excinfo.value) == (
        f"100078 (22000): DML operation to table EXAMPLE failed on column {column} with error: "
        "String 'abc' is too long and would be truncated"
    )


@pytest.mark.parametrize("value", ["'abcde'", "NULL", "123"])
def test_cast_within_limit(cur: snowflake.connector.cursor.SnowflakeCursor, value: str):
    cur.execute(f"select {value}::varchar(5)")
    assert cur.fetchall() == [(None if value == "NULL" else value.strip("'"),)]


@pytest.mark.parametrize(
    "query",
    [
        # a CTE named like the table
        "create table example as with source as (select 'abcdef' as name) select * from source",
        "create table example as with source as (select 'abcdef' as name) select name from source",
        # a star's modifiers change its columns
        "create table example as select * exclude (name), 'abcdef' as name from source",
        "create table example as select * ilike 'i%', 'abcdef' as name from source",
        "create table example as select * replace ('abcdef' as name) from source",
    ],
)
def test_create_table_as_no_source_length(cur: snowflake.connector.cursor.SnowflakeCursor, query: str):
    cur.execute("create table source (name varchar(2), id int)")
    cur.execute("insert into source values ('ab', 1)")
    cur.execute(query)
    cur.execute("insert into example (name) values ('abcdef')")
    assert cur.fetchall() == [(1,)]


@pytest.mark.xfail(
    raises=pytest.fail.Exception,
    reason="a CTAS only keeps the lengths of columns selected by their own name, without a star's modifiers",
    strict=True,
)
def test_create_table_as_star_rename_keeps_length(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create table source (name varchar(2), id int)")
    cur.execute("create table example as select * rename (name as renamed) from source")
    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute("insert into example (renamed) values ('abcdef')")
    assert (excinfo.value.errno, excinfo.value.sqlstate) == (100078, "22000")


def test_cast_runs_once(cur: snowflake.connector.cursor.SnowflakeCursor):
    # keeping a checked cast's name never runs the query a second time, which would take the sequence's first value
    cur.execute("create sequence sq start 1 increment 1")
    cur.execute("create table example (v varchar)")
    cur.execute("insert into example values ('ab')")
    cur.execute("select *, sq.nextval, v::varchar(3) from example")
    assert cur.fetchall() == [("ab", 1, "ab")]
    # a sequence without ORDER only gives larger values later
    cur.execute("select sq.nextval")
    assert cur.fetchall()[0][0] > 1


@pytest.mark.parametrize(
    "query",
    [
        "select 'abc'::varchar(5)",
        "select try_cast('abc' as varchar(5)), 'abc'::varchar(5) || 'x', 1",
        "select upper('abc'::char(3)) as u, 'abc'::varchar(5)",
        "select *, name::varchar(5) from example",
        "select name::varchar(5) from example union select 'def'",
        "select name::varchar(5), name from example intersect select 'abc', 'abc'",
        "select * from (select name::varchar(5) from example)",
    ],
)
def test_cast_keeps_names(cur: snowflake.connector.cursor.SnowflakeCursor, query: str):
    # an unaliased cast keeps the name it has without the check, the one describe gives it
    cur.execute("create table example (name varchar)")
    cur.execute("insert into example values ('abc')")
    described = [column.name for column in cur.describe(query) or []]
    cur.execute(query)
    assert cur.description
    assert [column.name for column in cur.description] == described


def test_try_cast(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("select try_cast('abcdef' as varchar(5)), try_cast('abcde' as varchar(5))")
    assert cur.fetchall() == [(None, "abcde")]


@pytest.mark.parametrize("statement", ["insert into example values (?)", "update example set name = ?"])
def test_bound_parameter(_fakesnow: None, statement: str):
    with snowflake.connector.connect(database="db1", schema="schema1", paramstyle="qmark") as conn:
        cur = conn.cursor()
        cur.execute("create table example (name varchar(5))")
        cur.execute("insert into example values ('abc')")
        with pytest.raises(ProgrammingError) as excinfo:
            cur.execute(statement, ("abcdef",))
        assert (excinfo.value.errno, excinfo.value.sqlstate) == (100078, "22000")


@pytest.mark.parametrize(
    "cast_sql",
    [
        "cast(? as varchar(5))",
        pytest.param(
            "try_cast(? as varchar(5))",
            marks=pytest.mark.xfail(
                raises=ProgrammingError,
                reason="sqlglot expands a sized TRY_CAST into a CASE that repeats its input, so binds it twice",
                strict=True,
            ),
        ),
    ],
)
def test_cast_bound_parameter(_fakesnow: None, cast_sql: str):
    with snowflake.connector.connect(database="db1", schema="schema1", paramstyle="qmark") as conn:
        cur = conn.cursor()
        cur.execute(f"select {cast_sql}", ("abcde",))
        assert cur.fetchall() == [("abcde",)]


def test_metadata_quoted_table(cur: snowflake.connector.cursor.SnowflakeCursor):
    # Quoted identifiers retain their case and spaces in metadata lookup.
    cur.execute('create table "Mixed table" (id int, name varchar(2))')
    cur.execute("insert into \"Mixed table\" values (1, 'ab')")

    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute("insert into \"Mixed table\" values (2, 'abc')")
    assert (excinfo.value.errno, excinfo.value.sqlstate) == (100078, "22000")

    cur.execute('select id from "Mixed table"')
    assert cur.fetchall() == [(1,)]


@NOT_CHECKED
def test_cast_flatten_value(cur: snowflake.connector.cursor.SnowflakeCursor):
    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute("select value::varchar(5) from table(flatten(input => parse_json('[\"abcdef\"]')))")
    assert message(excinfo.value) == "100078 (22000): String 'abcdef' is too long and would be truncated"


def test_cast_flatten_value_within_limit(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("select value::varchar(5) from table(flatten(input => parse_json('[\"abcde\"]')))")
    assert cur.fetchall() == [("abcde",)]


@pytest.mark.xfail(
    raises=pytest.fail.Exception, reason="a view keeps its sized casts unchecked, as it was created", strict=True
)
def test_cast_in_view(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create view example as select 'abcdef'::varchar(5) as name")

    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute("select name from example")
    assert message(excinfo.value) == "100078 (22000): String 'abcdef' is too long and would be truncated"


@pytest.mark.parametrize(
    ("ddl", "table", "column"),
    [
        ("alter table example rename column name to renamed", "example", "renamed"),
        ("alter table example rename to renamed", "renamed", "name"),
        ("create table if not exists example (name varchar(10))", "example", "name"),
        ("alter table example add column if not exists name varchar(10)", "example", "name"),
    ],
)
def test_metadata_preserved(cur: snowflake.connector.cursor.SnowflakeCursor, ddl: str, table: str, column: str):
    # Each DDL must preserve the existing column's enforced limit.
    cur.execute("create table example (name varchar(5))")
    cur.execute(ddl)
    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute(f"insert into {table} ({column}) values ('abcdef')")
    assert (excinfo.value.errno, excinfo.value.sqlstate) == (100078, "22000")


def test_failed_replace(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create table example (name varchar(5))")
    with pytest.raises(ProgrammingError):
        cur.execute("create or replace table example as select missing_column")
    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute("insert into example values ('abcdef')")
    assert (excinfo.value.errno, excinfo.value.sqlstate) == (100078, "22000")


@pytest.mark.parametrize(
    "ddl",
    [
        ["create or replace table example (id int, name varchar)"],
        ["alter table example drop column name", "alter table example add column name varchar"],
    ],
)
def test_metadata_removed(cur: snowflake.connector.cursor.SnowflakeCursor, ddl: list[str]):
    cur.execute("create table example (id int, name varchar(5))")
    for statement in ddl:
        cur.execute(statement)
    cur.execute("insert into example (name) values ('abcdef')")
    cur.execute("select name from example")
    assert cur.fetchall() == [("abcdef",)]


def test_length_changed_by_another_connection(_fakesnow: None):
    # each write reads the lengths as they are now, whichever session changed them
    with (
        snowflake.connector.connect(database="db1", schema="schema1") as conn1,
        snowflake.connector.connect(database="db1", schema="schema1") as conn2,
    ):
        cur1, cur2 = conn1.cursor(), conn2.cursor()
        cur1.execute("create table example (name varchar)")
        cur1.execute("insert into example values ('abc')")

        cur2.execute("create or replace table example (name varchar(2))")
        with pytest.raises(ProgrammingError) as excinfo:
            cur1.execute("insert into example values ('abc')")
        assert (excinfo.value.errno, excinfo.value.sqlstate) == (100078, "22000")

        cur2.execute("alter table example alter column name set data type varchar(5)")
        cur1.execute("insert into example values ('abc')")
        cur1.execute("select name from example")
        assert cur1.fetchall() == [("abc",)]


def test_length_after_rollback(_fakesnow: None):
    # a transaction reads the lengths as they were when it began, which mustn't outlast it
    with (
        snowflake.connector.connect(database="db1", schema="schema1") as conn1,
        snowflake.connector.connect(database="db1", schema="schema1") as conn2,
    ):
        cur1, cur2 = conn1.cursor(), conn2.cursor()
        cur1.execute("create table example (v varchar(3))")
        cur1.execute("begin")
        cur1.execute("select * from example")
        cur2.execute("alter table example alter column v set data type varchar(6)")
        cur1.execute("update example set v = 'ab' where false")
        cur1.execute("rollback")

        cur1.execute("insert into example values ('abcdef')")
        cur1.execute("select v from example")
        assert cur1.fetchall() == [("abcdef",)]


def test_char_columns(cur: snowflake.connector.cursor.SnowflakeCursor):
    # CHAR(n) is VARCHAR(n), and CHAR is CHAR(1)
    cur.execute("create table example (c char(3), c1 char, s string)")
    cur.execute("describe table example")
    assert [row[:2] for row in cur.fetchall()] == [
        ("C", "VARCHAR(3)"),
        ("C1", "VARCHAR(1)"),
        ("S", "VARCHAR(16777216)"),
    ]

    for statement, column, value in [
        ("insert into example (c) values ('abcd')", "C", "abcd"),
        ("insert into example (c1) values ('ab')", "C1", "ab"),
    ]:
        with pytest.raises(ProgrammingError) as excinfo:
            cur.execute(statement)
        assert message(excinfo.value) == (
            f"100078 (22000): DML operation to table EXAMPLE failed on column {column} with error: "
            f"String '{value}' is too long and would be truncated"
        )

    cur.execute("insert into example select 'abc', 'a', repeat('x', 100)")
    cur.execute("select c, c1, length(s) from example")
    assert cur.fetchall() == [("abc", "a", 100)]


def test_insert_overwrite_writes_nothing(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create table example (id int, name varchar(3))")
    cur.execute("insert into example values (1, 'a')")

    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute("insert overwrite into example values (5, 'abcd')")
    assert message(excinfo.value) == (
        "100078 (22000): DML operation to table EXAMPLE failed on column NAME with error: "
        "String 'abcd' is too long and would be truncated"
    )

    cur.execute("select * from example")
    assert cur.fetchall() == [(1, "a")]


@COLUMN_NOT_CHECKED
def test_merge(conn: snowflake.connector.SnowflakeConnection):
    *_, cur = conn.execute_string(
        """
        CREATE OR REPLACE TABLE t1 (t1Key INT, val VARCHAR(5));
        CREATE OR REPLACE TABLE t2 (t2Key INT, newVal VARCHAR);
        INSERT INTO t2 VALUES (1, 'abcdef');
        """
    )

    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute(
            """
            MERGE INTO t1 USING t2 ON t1.t1Key = t2.t2Key
                WHEN NOT MATCHED THEN INSERT (t1Key, val) VALUES (t2.t2Key, t2.newVal)
            """
        )

    assert message(excinfo.value) == (
        "100078 (22000): DML operation to table T1 failed on column VAL with error: "
        "String 'abcdef' is too long and would be truncated"
    )


@pytest.mark.parametrize(
    "source",
    [
        pytest.param("source", marks=COLUMN_NOT_CHECKED),
        pytest.param("(select 1 id, 'b' val union all select 2, 'abcd')", marks=NOT_CHECKED),
    ],
)
def test_merge_writes_nothing(cur: snowflake.connector.cursor.SnowflakeCursor, source: str):
    # the update succeeds before the insert fails, and Snowflake keeps neither
    cur.execute("create table example (id int, val varchar(3))")
    cur.execute("insert into example values (1, 'a')")
    cur.execute("create table source (id int, val varchar)")
    cur.execute("insert into source values (1, 'b'), (2, 'abcd')")

    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute(
            f"""
            merge into example using {source} s on example.id = s.id
                when matched then update set val = s.val
                when not matched then insert (id, val) values (s.id, s.val)
            """
        )
    assert message(excinfo.value) == (
        "100078 (22000): DML operation to table EXAMPLE failed on column VAL with error: "
        "String 'abcd' is too long and would be truncated"
    )

    cur.execute("select * from example")
    assert cur.fetchall() == [(1, "a")]


@pytest.mark.parametrize("target", ["t1 AS t", "t1 t"])
@pytest.mark.parametrize(
    ("insertion", "expected"),
    [
        ("(t1Key, val) VALUES (s.t2Key, s.newVal)", (1, "abc", None)),
        ("(val, status, t1Key) VALUES (s.newVal, 'ok', s.t2Key)", (1, "abc", "ok")),
        ("VALUES (s.t2Key, s.newVal, 'ok')", (1, "abc", "ok")),
    ],
)
def test_merge_insert_columns(
    conn: snowflake.connector.SnowflakeConnection, target: str, insertion: str, expected: tuple
):
    *_, cur = conn.execute_string(
        """
        CREATE OR REPLACE TABLE t1 (t1Key INT, val VARCHAR(5), status VARCHAR);
        CREATE OR REPLACE TABLE t2 (t2Key INT, newVal VARCHAR);
        INSERT INTO t2 VALUES (1, 'abc');
        """
    )

    cur.execute(
        f"""
        MERGE INTO {target} USING t2 AS s ON t.t1Key = s.t2Key
            WHEN NOT MATCHED THEN INSERT {insertion}
        """
    )

    assert cur.fetchall() == [(1,)]
    cur.execute("SELECT * FROM t1")
    assert cur.fetchall() == [expected]


@pytest.mark.parametrize(
    "insertion",
    [
        pytest.param("(val, id) VALUES (t2.val, t2.id)", marks=COLUMN_NOT_CHECKED),
        pytest.param("(extra, id, val) VALUES ('unlimited', t2.id, t2.val)", marks=COLUMN_NOT_CHECKED),
        pytest.param("VALUES (t2.id, t2.val, 'unlimited')", marks=COLUMN_NOT_CHECKED),
    ],
)
def test_merge_insert_column_mapping(conn: snowflake.connector.SnowflakeConnection, insertion: str):
    *_, cur = conn.execute_string(
        """
        CREATE TABLE t1 (id INT, val VARCHAR(3), extra VARCHAR);
        CREATE TABLE t2 (id INT, val VARCHAR);
        INSERT INTO t2 VALUES (123456, 'abcd');
        """
    )

    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute(
            f"""
            MERGE INTO t1 AS t USING t2 ON t.id = t2.id
                WHEN NOT MATCHED THEN INSERT {insertion}
            """
        )

    assert message(excinfo.value) == (
        "100078 (22000): DML operation to table T1 failed on column VAL with error: "
        "String 'abcd' is too long and would be truncated"
    )


def test_merge_multiple_insert_columns(conn: snowflake.connector.SnowflakeConnection):
    *_, cur = conn.execute_string(
        """
        CREATE TABLE t1 (id INT, val VARCHAR(3), extra INT);
        CREATE TABLE t2 (id INT, val VARCHAR);
        INSERT INTO t2 VALUES (1, 'abc'), (2, 'def');
        """
    )

    cur.execute(
        """
        MERGE INTO t1 t USING t2 ON t.id = t2.id
            WHEN NOT MATCHED AND t2.id = 1 THEN INSERT (id, val) VALUES (t2.id, t2.val)
            WHEN NOT MATCHED THEN INSERT (val, id) VALUES (t2.val, t2.id)
        """
    )

    cur.execute("SELECT * FROM t1 ORDER BY id")
    assert cur.fetchall() == [(1, "abc", None), (2, "def", None)]


def test_temporary_table(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create temporary table temp1 (name varchar(2))")

    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute("insert into temp1 values ('abc')")

    assert message(excinfo.value) == (
        "100078 (22000): DML operation to table TEMP1 failed on column NAME with error: "
        "String 'abc' is too long and would be truncated"
    )


def test_temporary_table_shadowing(cur: snowflake.connector.cursor.SnowflakeCursor):
    # The temporary table takes precedence, qualified or not, so its length applies.
    cur.execute("create table example (name varchar(10))")
    cur.execute("create temporary table example (name varchar(2))")

    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute("insert into db1.schema1.example values ('abcde')")

    assert message(excinfo.value) == (
        "100078 (22000): DML operation to table DB1.SCHEMA1.EXAMPLE failed on column NAME with error: "
        "String 'abcde' is too long and would be truncated"
    )


def test_temporary_table_keeps_permanent_length(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create table example (name varchar(10))")
    cur.execute("create temporary table example (name varchar(2))")
    cur.execute("drop table example")

    cur.execute("insert into example values ('abcde')")
    cur.execute(
        "select character_maximum_length from information_schema.columns "
        "where table_name = 'EXAMPLE' and column_name = 'NAME'"
    )
    assert cur.fetchall() == [(10,)]


@pytest.mark.parametrize("table", ["example", "schema1.example", "db1.schema1.example"])
@pytest.mark.parametrize(
    "statement",
    [
        "insert into {table} values (2, 'abc')",
        "update {table} set name = 'abc'",
        pytest.param(
            "merge into {table} t using source s on t.id = s.id "
            "when not matched then insert (id, name) values (s.id, s.name)",
            marks=COLUMN_NOT_CHECKED,
        ),
        pytest.param(
            "merge into {table} t using source s on t.id = s.id when matched then update set name = s.name",
            marks=COLUMN_NOT_CHECKED,
        ),
    ],
)
def test_temporary_table_writes(cur: snowflake.connector.cursor.SnowflakeCursor, table: str, statement: str):
    # Each write must use the temporary target's limit, including writes split out of MERGE.
    cur.execute("create table example (id int, name varchar(10))")
    cur.execute("create temporary table example (id int, name varchar(2))")
    cur.execute("insert into example values (1, 'ab')")
    cur.execute("create table source (id int, name varchar)")
    cur.execute("insert into source values (1, 'abc'), (2, 'abc')")
    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute(statement.format(table=table))
    assert (excinfo.value.errno, excinfo.value.sqlstate) == (100078, "22000")


@pytest.mark.parametrize(
    ("ddl", "table", "column"),
    [
        ("alter table example rename column name to renamed", "example", "renamed"),
        ("alter table example rename to renamed", "renamed", "name"),
        ("create temporary table if not exists example (name varchar(10))", "example", "name"),
        ("alter table example add column if not exists name varchar(10)", "example", "name"),
        ("alter table example add column other varchar(2)", "example", "other"),
        ("create or replace temporary table example (name varchar(2))", "example", "name"),
    ],
)
def test_temporary_table_ddl(cur: snowflake.connector.cursor.SnowflakeCursor, ddl: str, table: str, column: str):
    # Each DDL leaves a limited column on the temporary table, independent of the permanent one.
    cur.execute("create table example (name varchar(10))")
    cur.execute("create temporary table example (name varchar(2))")
    cur.execute(ddl)
    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute(f"insert into {table} ({column}) values ('abc')")
    assert (excinfo.value.errno, excinfo.value.sqlstate) == (100078, "22000")


@pytest.mark.parametrize(
    "ddl",
    [
        ["create or replace temporary table example (name varchar)"],
        ["alter table example drop column name", "alter table example add column name varchar"],
    ],
)
def test_temporary_table_length_removed(cur: snowflake.connector.cursor.SnowflakeCursor, ddl: list[str]):
    cur.execute("create temporary table example (id int, name varchar(2))")
    for statement in ddl:
        cur.execute(statement)
    cur.execute("insert into example (name) values ('abc')")
    cur.execute("select name from example")
    assert cur.fetchall() == [("abc",)]


def _put(cur: snowflake.connector.cursor.SnowflakeCursor, stage: str, files: dict[str, str | bytes]) -> None:
    with tempfile.TemporaryDirectory() as tmp:
        for name, data in files.items():
            path = os.path.join(tmp, name)
            with open(path, "wb" if isinstance(data, bytes) else "w") as f:
                f.write(data)
            cur.execute(f"put 'file://{path}' @{stage} auto_compress=false")


def test_copy_into(cur: snowflake.connector.cursor.SnowflakeCursor):
    # a load reports its own error, and loads none of the files when one fails
    cur.execute("create table example (id int, name varchar(5))")
    cur.execute("create stage varchar_length_csv")
    _put(cur, "varchar_length_csv", {"a.csv": "1,abc\n", "b.csv": "2,abcdef\n"})

    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute("copy into example from @varchar_length_csv file_format=(type=csv)")

    assert (excinfo.value.errno, excinfo.value.sqlstate) == (100074, "54000")
    # Snowflake goes on to name the file, line, row and column
    assert message(excinfo.value).startswith(
        "100074 (54000): User character length limit (5) exceeded by string 'abcdef'"
    )
    cur.execute("select count(*) from example")
    assert cur.fetchall() == [(0,)]

    cur.execute("copy into example from @varchar_length_csv/a.csv file_format=(type=csv)")
    cur.execute("select * from example")
    assert cur.fetchall() == [(1, "abc")]


@pytest.mark.parametrize("autocommit", [True, False])
def test_copy_into_purge_in_a_transaction(_fakesnow: None, autocommit: bool):
    stage = f"varchar_length_purge_tx_{str(autocommit).lower()}"
    # the files go when the transaction commits, and stay when it rolls back
    with snowflake.connector.connect(database="db1", schema="schema1", autocommit=autocommit) as conn:
        cur = conn.cursor()
        cur.execute("create table example (id int, name varchar(3))")
        cur.execute(f"create stage {stage}")
        _put(cur, stage, {"a.csv": "1,ab\n", "b.csv": "2,cd\n"})

        for file, end in (("a.csv", "rollback"), ("b.csv", "commit")):
            if autocommit:
                cur.execute("begin")
            cur.execute(f"copy into example from @{stage}/{file} file_format=(type=csv) purge=true")
            cur.execute(f"list @{stage}")
            assert sorted(row[0] for row in cur.fetchall()) == [
                f"{stage}/a.csv",
                f"{stage}/b.csv",
            ]
            cur.execute(end)

        cur.execute(f"list @{stage}")
        assert [row[0] for row in cur.fetchall()] == [f"{stage}/a.csv"]
        cur.execute("select * from example")
        assert cur.fetchall() == [(2, "cd")]


def test_copy_into_purge_keeps_files_when_it_fails(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create table example (id int, name varchar(3))")
    cur.execute("create stage varchar_length_purge")
    _put(cur, "varchar_length_purge", {"a.csv": "1,ok\n", "b.csv": "2,toolong\n"})

    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute("copy into example from @varchar_length_purge file_format=(type=csv) purge=true")
    assert (excinfo.value.errno, excinfo.value.sqlstate) == (100074, "54000")

    cur.execute("list @varchar_length_purge")
    assert sorted(row[0] for row in cur.fetchall()) == ["varchar_length_purge/a.csv", "varchar_length_purge/b.csv"]
    cur.execute("select count(*) from example")
    assert cur.fetchall() == [(0,)]

    cur.execute("copy into example from @varchar_length_purge/a.csv file_format=(type=csv) purge=true")
    cur.execute("list @varchar_length_purge")
    assert [row[0] for row in cur.fetchall()] == ["varchar_length_purge/b.csv"]


@NOT_CHECKED
@pytest.mark.parametrize(
    ("name", "error"),
    [
        # a file's value, even one a transformation selects, fails as it's loaded
        ("$1:NAME", "100074 (54000): User character length limit (5) exceeded by string 'abcdef'"),
        ("$1:NAME::varchar", "100074 (54000): User character length limit (5) exceeded by string 'abcdef'"),
        # one the transformation casts fails as the cast does
        ("$1:NAME::varchar(5)", "100078 (22000): String 'abcdef' is too long and would be truncated"),
    ],
)
def test_copy_into_transformation(cur: snowflake.connector.cursor.SnowflakeCursor, name: str, error: str):
    cur.execute("create table example (id int, name varchar(5))")
    cur.execute("create stage varchar_length_parquet")
    _put(
        cur,
        "varchar_length_parquet",
        {"data.parquet": pd.DataFrame({"ID": [1, 2], "NAME": ["abc", "abcdef"]}).to_parquet()},
    )

    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute(
            f"copy into example from (select $1:ID, {name} from @varchar_length_parquet) file_format=(type=parquet)"
        )

    assert message(excinfo.value) == error
    cur.execute("select count(*) from example")
    assert cur.fetchall() == [(0,)]


def test_copy_into_error_value_shortened(cur: snowflake.connector.cursor.SnowflakeCursor):
    # a CSV file's value is shown to its first 101 characters
    cur.execute("create table example (id int, name varchar(5))")
    cur.execute("create stage varchar_length_long_csv")
    _put(cur, "varchar_length_long_csv", {"long.csv": "1," + "é" * 150 + "\n"})

    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute("copy into example from @varchar_length_long_csv file_format=(type=csv)")

    assert message(excinfo.value).startswith(
        "100074 (54000): User character length limit (5) exceeded by string '" + "é" * 101 + "'"
    )


def test_write_pandas(conn: snowflake.connector.SnowflakeConnection):
    cur = conn.cursor()
    cur.execute("create table example (ID int, NAME varchar(5))")

    with pytest.raises(ProgrammingError) as excinfo:
        snowflake.connector.pandas_tools.write_pandas(
            conn, pd.DataFrame({"ID": [1, 2], "NAME": ["abc", "abcdef"]}), "EXAMPLE"
        )
    assert message(excinfo.value) == "100074 (54000): User character length limit (5) exceeded by string 'abcdef'"
    cur.execute("select count(*) from example")
    assert cur.fetchall() == [(0,)]

    snowflake.connector.pandas_tools.write_pandas(
        conn, pd.DataFrame({"ID": [1, 2], "NAME": ["abc", "abcde"]}), "EXAMPLE"
    )
    cur.execute("select * from example order by id")
    assert cur.fetchall() == [(1, "abc"), (2, "abcde")]


def test_write_pandas_error_value_shortened(conn: snowflake.connector.SnowflakeConnection):
    # the first 200 bytes of the value are shown, as a DML error shows them
    conn.cursor().execute("create table example (ID int, NAME varchar(5))")

    with pytest.raises(ProgrammingError) as excinfo:
        snowflake.connector.pandas_tools.write_pandas(conn, pd.DataFrame({"ID": [1], "NAME": ["é" * 150]}), "EXAMPLE")

    assert message(excinfo.value) == (
        "100074 (54000): User character length limit (5) exceeded by string '" + "é" * 100 + "...'"
    )


def test_sqlglot_arg_names():
    # the args text_length and SessionCatalog._source_text_lengths read must be the installed sqlglot's, or a guard
    # that reads one it renamed would never stop anything
    from sqlglot import exp

    from fakesnow.session_catalog import CTAS_SOURCE_SELECT_ARGS, CTAS_SOURCE_TABLE_ARGS

    assert set(CTAS_SOURCE_SELECT_ARGS) <= set(exp.Select.arg_types)
    assert set(CTAS_SOURCE_TABLE_ARGS) <= set(exp.Table.arg_types)
    assert {"with_", "joins", "laterals", "pivots", "sample"} <= set(exp.Select.arg_types)
    assert {"except_", "ilike", "replace", "rename"} <= set(exp.Star.arg_types)
    assert {"with_"} <= set(exp.Create.arg_types)
    assert {"this", "table", "db", "catalog"} <= set(exp.Column.arg_types)
    assert {"from_", "with_"} <= set(exp.Update.arg_types)
    assert {"joins", "laterals", "pivots", "alias"} <= set(exp.Table.arg_types)
    assert {"alias", "columns"} <= set(exp.CTE.arg_types) | set(exp.TableAlias.arg_types)
    assert {"expressions"} <= set(exp.With.arg_types)


# The reviews' repros (RA32, RA33, RG32, RG33), with Snowflake's result of the last statement, live on 10.43.102:
# rows, or an errno. None raises a false error. Those whose rows differ are strict xfails asserting Snowflake's.
REVIEW_SETUP = [
    "create table source (v varchar(2), w varchar(10), n number(5, 1), f float)",
    "insert into source values ('ab', 'abcdefgh', 100.0, 100.0)",
    "create table t_types (f float, v variant, s varchar(10))",
    "insert into t_types select 100.0, parse_json('\"abc\"'), 'ab'",
    "create table target (v varchar(3))",
    "create table t_other (id int)",
    "insert into t_other values (1)",
]
FORMATS = pytest.mark.xfail(
    raises=AssertionError,
    reason="DuckDB formats a number or VARIANT as text differently from Snowflake, eg: 100.0 as '100.0'",
    strict=True,
)
VALUES_TYPE = pytest.mark.xfail(
    raises=AssertionError, reason="a VALUES column of text and a number is text, not a number", strict=True
)
NO_UPPER_FLOAT = pytest.mark.xfail(
    raises=ProgrammingError, reason="DuckDB's UPPER doesn't take a FLOAT, unrelated to its length", strict=True
)
REVIEW_REPROS = [
    # RA32
    pytest.param(
        ["create table alias_t as select v from source s(w, v, n, f)", "insert into alias_t values ('abcdef')"],
        100078,
        marks=NOT_CHECKED,
        id="ra32-ctas-alias-columns",
    ),
    pytest.param(["select to_varchar(100.0)::varchar(3)"], [("100",)], marks=FORMATS, id="ra32-to-varchar"),
    pytest.param(["select 100.0::varchar(3)"], [("100",)], marks=FORMATS, id="ra32-number-cast"),
    pytest.param(["select to_varchar(100.0)::varchar(3)::number as n"], [(100,)], id="ra32-to-varchar-number"),
    pytest.param(["select cast(cast(100.0 as varchar) as varchar(3))::number as n"], [(100,)], id="ra32-cast-number"),
    pytest.param(
        ["create table mixed (v varchar(1))", "insert into mixed values ('01'), (2)", "select v from mixed order by v"],
        [("1",), ("2",)],
        marks=VALUES_TYPE,
        id="ra32-values-number-column",
    ),
    pytest.param(["select length(cast(v as text(3))) from source"], [(2,)], id="ra32-length-cast"),
    pytest.param(
        ["select v::varchar(3) from source union all by name select v::varchar(3) from source"],
        [("ab",), ("ab",)],
        id="ra32-union-by-name",
    ),
    pytest.param(
        ["select try_cast(v as varchar(3)) from source union all by name select try_cast(v as varchar(3)) from source"],
        [("ab",), ("ab",)],
        id="ra32-union-by-name-try-cast",
    ),
    pytest.param(
        ["select * replace (v::varchar(3) as v) from (select v from source)"], [("ab",)], id="ra32-star-replace"
    ),
    pytest.param(["select * from (select v::varchar(3) as x, v from source) s"], [("ab", "ab")], id="ra32-derived"),
    # RA33, a NUMBER(5,1), which Snowflake formats as '100.0' too
    pytest.param(
        ["select cast(n as varchar)::varchar(3)::number as n from source"], 100078, marks=NOT_CHECKED, id="ra33-cast"
    ),
    pytest.param(
        ["select to_varchar(n)::varchar(3)::number as n from source"], 100078, marks=NOT_CHECKED, id="ra33-to-varchar"
    ),
    pytest.param(["select concat('a', n)::varchar(4) from source"], 100078, marks=NOT_CHECKED, id="ra33-concat"),
    pytest.param(
        ["with c(x) as (select to_varchar(n) from source) select x::varchar(3)::number from c"],
        100078,
        marks=NOT_CHECKED,
        id="ra33-cte-columns",
    ),
    pytest.param(
        ["select v::varchar(3)::number from (select * replace (to_varchar(n) as v) from source)"],
        100078,
        marks=NOT_CHECKED,
        id="ra33-star-replace",
    ),
    pytest.param(
        ["insert into target select cast(n as varchar) from source"], 100078, marks=NOT_CHECKED, id="ra33-insert-cast"
    ),
    # RA33, a FLOAT, which Snowflake formats as '100'
    pytest.param(["select cast(f as varchar)::varchar(3)::number as n from source"], [(100,)], id="ra33-float-cast"),
    pytest.param(["select to_varchar(f)::varchar(3)::number as n from source"], [(100,)], id="ra33-float-to-varchar"),
    pytest.param(["select concat('a', f)::varchar(4) from source"], [("a100",)], marks=FORMATS, id="ra33-float-concat"),
    pytest.param(
        ["select upper(f)::varchar(3)::number as n from source"], [(100,)], marks=NO_UPPER_FLOAT, id="ra33-float-upper"
    ),
    pytest.param(
        ["with c(x) as (select to_varchar(f) from source) select x::varchar(3)::number from c"],
        [(100,)],
        id="ra33-float-cte-columns",
    ),
    pytest.param(
        ["select v::varchar(3)::number from (select * replace (to_varchar(f) as v) from source)"],
        [(100,)],
        id="ra33-float-star-replace",
    ),
    pytest.param(
        ["insert into target select cast(f as varchar) from source", "select count(*) from target"],
        [(1,)],
        id="ra33-float-insert-cast",
    ),
    pytest.param(
        [
            "with recursive c(v) as (select 'a' union all select v || 'a' from c where length(v) < 2) "
            "select v::varchar(3) from c"
        ],
        [("a",), ("aa",)],
        id="ra33-recursive-cte",
    ),
    pytest.param(
        ["select v::varchar(3) from source union all by name select v::varchar(4) from source"],
        [("ab", None), (None, "ab")],
        id="ra33-union-by-name-two-columns",
    ),
    pytest.param(
        [
            "create view vw as select v from source",
            "select v::varchar(3) from source union all by name select v::varchar(3) from vw",
        ],
        [("ab",), ("ab",)],
        id="ra33-union-by-name-view",
    ),
    pytest.param(
        ["select v::varchar(3) from source union all by name select v::varchar(3) from (select 'ab' as v)"],
        [("ab",), ("ab",)],
        id="ra33-union-by-name-derived",
    ),
    pytest.param(["select v::varchar(3), v::varchar(4) from source"], [("ab", "ab")], id="ra33-two-casts"),
    pytest.param(
        ["select * from (select v::varchar(3), v::varchar(4) from source)"], [("ab", "ab")], id="ra33-derived-casts"
    ),
    # RG32
    pytest.param(
        [
            "create table dst_cte_int as with source as (select 12345 as name) select name from source",
            "insert into dst_cte_int values (1234)",
        ],
        [(1,)],
        id="rg32-ctas-cte-number",
    ),
    # RG33
    pytest.param(
        [
            "with recursive r(n, x) as (select 1, 'a' union all select n + 1, x from r where n < 2) "
            "select x::varchar(5) from r"
        ],
        [("a",), ("a",)],
        id="rg33-recursive-cte",
    ),
    pytest.param(
        [
            "insert into target with recursive r(n, x) as (select 1, 'a' union all select n + 1, x from r where n < 2) "
            "select x from r"
        ],
        [(2,)],
        id="rg33-recursive-cte-insert",
    ),
    pytest.param(["select f::varchar::varchar(3) from t_types"], [("100",)], marks=FORMATS, id="rg33-float-cast"),
    pytest.param(["select (f || '')::varchar(3) from t_types"], [("100",)], marks=FORMATS, id="rg33-float-concat"),
    pytest.param(
        ["select concat(f, '')::varchar(3) from t_types"], [("100",)], marks=FORMATS, id="rg33-float-concat-fn"
    ),
    pytest.param(["select trim(f)::varchar(3) from t_types"], [("100",)], marks=FORMATS, id="rg33-float-trim"),
    pytest.param(["select v::varchar::varchar(3) from t_types"], [("abc",)], marks=FORMATS, id="rg33-variant-cast"),
    pytest.param(["select (v || '')::varchar(3) from t_types"], [("abc",)], marks=FORMATS, id="rg33-variant-concat"),
    pytest.param(["insert into target select f::varchar from t_types"], [(1,)], id="rg33-insert-float"),
    pytest.param(["insert into target select v::varchar from t_types"], [(1,)], id="rg33-insert-variant"),
    pytest.param(["insert into target select f || '' from t_types"], [(1,)], id="rg33-insert-float-concat"),
    pytest.param(
        ["insert into target values ('ab')", "update target set v = t_types.f || '' from t_types"],
        [(1, 0)],
        id="rg33-update-float-concat",
    ),
    pytest.param(
        [
            "create table mdst (id int, s varchar(3))",
            "create table msrc (id int, f float)",
            "insert into msrc values (1, 100.0)",
            "merge into mdst using (select id, f::varchar as s from msrc) s on mdst.id = s.id "
            "when not matched then insert (id, s) values (s.id, s.s)",
        ],
        [(1,)],
        id="rg33-merge-float",
    ),
    pytest.param(
        ["with c(x) as (select to_varchar(100.0::float)) select x::varchar(3) from c"],
        [("100",)],
        marks=FORMATS,
        id="rg33-cte-columns",
    ),
    pytest.param(
        ["with c(x) as (select to_varchar(100.0::float) as a) select x::varchar(3) from c"],
        [("100",)],
        marks=FORMATS,
        id="rg33-cte-columns-renamed",
    ),
    pytest.param(
        ["insert into target with c(x) as (select to_varchar(100.0::float)) select x from c"],
        [(1,)],
        id="rg33-insert-cte-columns",
    ),
    pytest.param(
        ["with o as (select to_varchar(100.0::float) as x) select (select x::varchar(3) from t_other) from o"],
        [("100",)],
        marks=FORMATS,
        id="rg33-correlated",
    ),
    pytest.param(
        [
            "with o as (select to_varchar(100.0::float) as x) "
            "select (select x::varchar(3) from (select 1 as y) d) from o"
        ],
        [("100",)],
        marks=FORMATS,
        id="rg33-correlated-derived",
    ),
]


@pytest.mark.parametrize(("statements", "expected"), REVIEW_REPROS)
def test_review_repro(cur: snowflake.connector.cursor.SnowflakeCursor, statements: list[str], expected: object):
    for statement in REVIEW_SETUP:
        cur.execute(statement)
    *before, last = statements
    for statement in before:
        cur.execute(statement)
    if isinstance(expected, int):
        with pytest.raises(ProgrammingError) as excinfo:
            cur.execute(last)
        assert excinfo.value.errno == expected
    else:
        cur.execute(last)
        assert cur.fetchall() == expected


@pytest.mark.parametrize(
    ("statement", "expected"),
    [
        pytest.param("select cast(? as varchar)::varchar(3)", [("100",)], marks=FORMATS, id="cast-varchar"),
        pytest.param("select ?::varchar(3)", [("100",)], marks=FORMATS, id="sized-cast"),
        pytest.param("insert into target select cast(? as varchar)", [(1,)], id="insert-cast"),
        pytest.param("insert into target select ? union all select '1'", [(2,)], id="insert-union"),
    ],
)
def test_review_repro_float_parameter(_fakesnow: None, statement: str, expected: list):
    # RG33: a float parameter is no text of its own, so isn't checked
    with snowflake.connector.connect(database="db1", schema="schema1", paramstyle="qmark") as conn:
        cur = conn.cursor()
        cur.execute("create table target (v varchar(3))")
        cur.execute(statement, (100.0,))
        assert cur.fetchall() == expected


def test_copy_into_transformation_not_checked(cur: snowflake.connector.cursor.SnowflakeCursor):
    # RA33: a transformation's values aren't checked, and Snowflake loads TO_VARCHAR(100.0) as '100'
    cur.execute("create table example (v varchar(3))")
    cur.execute("create stage varchar_length_transformed")
    _put(cur, "varchar_length_transformed", {"a.csv": "100\n"})
    cur.execute(
        "copy into example from (select to_varchar(100.0) from @varchar_length_transformed) file_format=(type=csv)"
    )
    cur.execute("select v::number from example")
    assert cur.fetchall() == [(100,)]


@pytest.mark.parametrize("end", ["commit", "create table other (id int)"])
def test_copy_into_purge_failed_statement(cur: snowflake.connector.cursor.SnowflakeCursor, end: str):
    stage = f"varchar_length_failed_{end.split()[0]}"
    # RG33: the files go only with the load they were purged by. Snowflake keeps a transaction open after a statement
    # in it fails, and commits the load, where fakesnow, as DuckDB, rolls the transaction back, and keeps the files.
    # DDL commits as COMMIT does.
    cur.execute("create table example (name varchar(5))")
    cur.execute(f"create stage {stage}")
    _put(cur, stage, {"ok.csv": "abc\n"})
    cur.execute("begin")
    cur.execute(f"copy into example from @{stage} file_format=(type=csv) purge=true")
    # a statement failing at runtime, as Snowflake fails it too: a too-long string in a transaction isn't checked
    with pytest.raises(ProgrammingError):
        cur.execute("select 'x'::int")
    cur.execute(end)
    cur.execute("select count(*) from example")
    (loaded,) = cur.fetchone() or (None,)
    cur.execute(f"list @{stage}")
    files = [row[0] for row in cur.fetchall()]
    assert (loaded, files) in [(1, []), (0, [f"{stage}/ok.csv"])]


# The RA34 and RG34 reviews' repros, with Snowflake's result of the last statement, live on 10.43.102.
REVIEW34_SETUP = [
    "create table src (id int, v varchar)",
    "insert into src values (1, 'ab'), (1, 'cd')",
    "create view vw as select id, v from src",
    "create table dst (w varchar(3), id int)",
    "insert into dst values ('ok', 1)",
    "create table long_src (id int, v varchar)",
    "insert into long_src values (1, 'abcdef')",
    "create table dst2 (id int, w varchar(3))",
]
DST_ERROR = (
    "100078 (22000): DML operation to table DST failed on column W with error: "
    "String 'abcdef' is too long and would be truncated"
)
REVIEW34_REPROS = [
    # a cast in a derived table isn't checked, so the names a join reads by stay as they are
    pytest.param(
        "select count(*) from (select id, v::varchar(3) from src) a natural join (select id, v::varchar(3) from vw) b",
        [(2,)],
        id="natural-join-view",
    ),
    pytest.param(
        "select * from (select v::varchar(3) from src) a natural join (select v::varchar(3) from vw) b order by 1",
        [("ab",), ("cd",)],
        id="natural-join-star",
    ),
    pytest.param(
        "select * from (select v::varchar(3) from src) a natural join (select v::varchar(3) from (select 'ab' as v)) b",
        [("ab",)],
        id="natural-join-derived",
    ),
    pytest.param(
        "select * from (select v::varchar(3) from src) a natural join (select v::varchar(3) from src s) b order by 1",
        [("ab",), ("cd",)],
        id="natural-join-alias",
    ),
    pytest.param(
        "select count(*) from (select id, v::varchar(3) from src) a "
        "join (select id, v::varchar(3) from src) b using (id)",
        [(4,)],
        id="using-join",
    ),
    # a cast's check runs only for the rows and branches that reach it
    pytest.param("select cast('abcd' as varchar(3)) where false", [], id="where-false"),
    pytest.param("select case when false then cast('abcd' as varchar(3)) else 'a' end", [("a",)], id="case-false"),
    pytest.param("select iff(false, cast('abcd' as varchar(3)), 'a')", [("a",)], id="iff-false"),
    # an unqualified column of the one table, of several, that has it
    pytest.param(
        "update dst set w = v from long_src where dst.id = long_src.id",
        100078,
        id="update-from",
        marks=COLUMN_NOT_CHECKED,
    ),
    pytest.param(
        "insert into dst select v, long_src.id from long_src join dst on long_src.id = dst.id",
        100078,
        id="insert-join",
        marks=COLUMN_NOT_CHECKED,
    ),
    pytest.param(
        "insert into dst2 select long_src.* from long_src", 100078, id="qualified-star", marks=COLUMN_NOT_CHECKED
    ),
    pytest.param(
        "merge into dst using long_src on dst.id = long_src.id when matched then update set w = v",
        100078,
        id="merge-unqualified",
        marks=COLUMN_NOT_CHECKED,
    ),
    pytest.param(
        "merge into dst using long_src on dst.id = long_src.id when matched then update set w = long_src.v "
        "when not matched then insert (w, id) values (long_src.v, long_src.id)",
        100078,
        id="merge-qualified",
        marks=COLUMN_NOT_CHECKED,
    ),
]


@pytest.mark.parametrize(("statement", "expected"), REVIEW34_REPROS)
def test_review34_repro(cur: snowflake.connector.cursor.SnowflakeCursor, statement: str, expected: object):
    for setup in REVIEW34_SETUP:
        cur.execute(setup)
    if expected == 100078:
        with pytest.raises(ProgrammingError) as excinfo:
            cur.execute(statement)
        assert (excinfo.value.errno, excinfo.value.sqlstate) == (100078, "22000")
        table = "DST2" if " dst2 " in statement else "DST"
        assert message(excinfo.value) == DST_ERROR.replace(" DST ", f" {table} ")
        cur.execute("select * from dst")
        assert cur.fetchall() == [("ok", 1)]
    else:
        cur.execute(statement)
        assert cur.fetchall() == expected


@pytest.mark.parametrize(
    "query",
    [
        "create table example as select * from (select name::varchar(5) from tn)",
        "create table example as with c as (select name::varchar(5) from tn) select * from c",
    ],
)
def test_create_table_as_derived_cast_keeps_name(cur: snowflake.connector.cursor.SnowflakeCursor, query: str):
    # RG34: the new column is named as the query names it
    cur.execute("create table tn (id int, name varchar)")
    cur.execute("insert into tn values (1, 'abc')")
    described = [column.name for column in cur.describe(query.split(" as ", 1)[1]) or []]
    cur.execute(query)
    cur.execute("select * from example")
    assert cur.fetchall() == [("abc",)]
    assert cur.description
    assert [column.name for column in cur.description] == described


@NOT_CHECKED
def test_cast_in_derived_table(cur: snowflake.connector.cursor.SnowflakeCursor):
    # only the outermost select list's casts are checked, where their names can be kept
    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute("select * from (select 'abcdef'::varchar(5))")
    assert (excinfo.value.errno, excinfo.value.sqlstate) == (100078, "22000")


@pytest.mark.parametrize(
    ("statement", "params", "stored"),
    [
        pytest.param("insert into binds values (?), (?)", ("01", 2), [("1",), ("2",)], id="parameters"),
        pytest.param("insert into binds values (?), ('01')", (2,), [("1",), ("2",)], id="parameter-and-literal"),
        pytest.param("insert into binds values ('01'), (?)", (2,), [("1",), ("2",)], id="literal-and-parameter"),
    ],
)
def test_values_parameters_typed_together(_fakesnow: None, statement: str, params: tuple, stored: list):
    # RA34/RG34: Snowflake gives a VALUES column one type, a number here, so '01' is written as '1'
    with snowflake.connector.connect(database="db1", schema="schema1", paramstyle="qmark") as conn:
        cur = conn.cursor()
        cur.execute("create table binds (v varchar(1))")
        cur.execute(statement, params)
        assert cur.fetchall() == [(2,)]


@VALUES_TYPE
@pytest.mark.parametrize(
    ("statement", "params"),
    [("insert into binds values (?), (?)", ("01", 2)), ("insert into binds values (?), ('01')", (2,))],
)
def test_values_parameters_typed_together_values(_fakesnow: None, statement: str, params: tuple):
    with snowflake.connector.connect(database="db1", schema="schema1", paramstyle="qmark") as conn:
        cur = conn.cursor()
        cur.execute("create table binds (v varchar(1))")
        cur.execute(statement, params)
        cur.execute("select v from binds order by v")
        assert cur.fetchall() == [("1",), ("2",)]


def test_values_float_parameter_beside_literal(_fakesnow: None):
    # RG34: Snowflake writes 100.0 and '100.0' as '100', which fits
    with snowflake.connector.connect(database="db1", schema="schema1", paramstyle="qmark") as conn:
        cur = conn.cursor()
        cur.execute("create table binds (v varchar(3))")
        cur.execute("insert into binds values (?), ('100.0')", (100.0,))
        assert cur.fetchall() == [(2,)]


@pytest.mark.xfail(
    raises=pytest.fail.Exception,
    reason="a bind parameter's type is only known as it's bound, so a cast of one isn't checked",
    strict=True,
)
def test_cast_parameter(_fakesnow: None):
    # RA34
    with snowflake.connector.connect(database="db1", schema="schema1", paramstyle="qmark") as conn:
        cur = conn.cursor()
        with pytest.raises(ProgrammingError) as excinfo:
            cur.execute("select ?::varchar(1)", ("01",))
        assert message(excinfo.value) == "100078 (22000): String '01' is too long and would be truncated"


def test_copy_into_purge_commit_fails(_fakesnow: None):
    # RG34: when COMMIT fails, eg: on a conflict DuckDB finds as it commits, the load is rolled back, and the files
    # stay. Snowflake doesn't enforce the primary key, so commits the load and purges the files.
    with (
        snowflake.connector.connect(database="db1", schema="schema1") as conn1,
        snowflake.connector.connect(database="db1", schema="schema1") as conn2,
    ):
        cur1, cur2 = conn1.cursor(), conn2.cursor()
        cur1.execute("create table pk (id int primary key)")
        cur1.execute("create table loaded (s varchar(3))")
        cur1.execute("create stage varchar_length_commit_fails")
        _put(cur1, "varchar_length_commit_fails", {"a.csv": "abc\n"})
        cur1.execute("begin")
        cur2.execute("begin")
        cur1.execute("copy into loaded from @varchar_length_commit_fails file_format=(type=csv) purge=true")
        cur1.execute("insert into pk values (10)")
        cur2.execute("insert into pk values (10)")
        cur2.execute("commit")
        with contextlib.suppress(Exception):
            cur1.execute("commit")
        # a later commit, here the one before DDL, mustn't purge them
        cur1.execute("create table other (id int)")
        cur1.execute("select count(*) from loaded")
        (loaded,) = cur1.fetchone() or (None,)
        cur1.execute("list @varchar_length_commit_fails")
        files = [row[0] for row in cur1.fetchall()]
        assert (loaded, files) in [(1, []), (0, ["varchar_length_commit_fails/a.csv"])]


@pytest.mark.parametrize(
    "dtype",
    ["object", "string[pyarrow]", "arrow", "category"],
)
def test_write_pandas_string_dtypes(conn: snowflake.connector.SnowflakeConnection, dtype: str):
    # RG34: a column of strings is checked whatever its dtype
    import pyarrow as pa

    dtypes = {
        "object": pd.Series(["abc", "abcdef"], dtype=object).dtype,
        "string[pyarrow]": pd.StringDtype("pyarrow"),
        "arrow": pd.ArrowDtype(pa.string()),
        "category": pd.CategoricalDtype(),
    }
    names = pd.Series(["abc", "abcdef"]).astype(dtypes[dtype])
    conn.cursor().execute("create table example (ID int, NAME varchar(5))")
    with pytest.raises(ProgrammingError) as excinfo:
        snowflake.connector.pandas_tools.write_pandas(conn, pd.DataFrame({"ID": [1, 2], "NAME": names}), "EXAMPLE")
    assert message(excinfo.value) == "100074 (54000): User character length limit (5) exceeded by string 'abcdef'"


@pytest.mark.parametrize("field", ["123456", "100.0", "2026-01-01", "true"])
def test_copy_into_csv_field_text(cur: snowflake.connector.cursor.SnowflakeCursor, field: str):
    stage = f"varchar_length_csv_text_{field.replace('-', '_').replace('.', '_')}"
    # RG34: a CSV field is counted as its own text, whatever it looks like
    cur.execute("create table example (s varchar(3))")
    cur.execute(f"create stage {stage}")
    _put(cur, stage, {"a.csv": f"{field}\n"})
    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute(f"copy into example from @{stage} file_format=(type=csv)")
    assert message(excinfo.value).startswith(
        f"100074 (54000): User character length limit (3) exceeded by string '{field}'"
    )


def test_copy_into_csv_field_text_stored(cur: snowflake.connector.cursor.SnowflakeCursor):
    # the fields of a VARCHAR(n) column are stored as their own text, as Snowflake stores them
    cur.execute("create table example (s varchar(10), n int)")
    cur.execute("create stage varchar_length_csv_stored")
    _put(cur, "varchar_length_csv_stored", {"a.csv": "007,1\n1e3,2\n"})
    cur.execute("copy into example from @varchar_length_csv_stored file_format=(type=csv)")
    cur.execute("select s, n from example order by n")
    assert cur.fetchall() == [("007", 1), ("1e3", 2)]


# RA35/RG35: a query is checked from outside, unchanged, so it means the same: Snowflake's results, live on 10.43.102
WRAP_SETUP = [
    "create table src (id int, v varchar)",
    "insert into src values (1, 'ab'), (1, 'cd')",
    "create table other (k int, z varchar)",
    "insert into other values (1, 'xy')",
    "create table gb (name varchar)",
    "insert into gb values ('abc')",
    "create table nums (i int, v varchar)",
    "insert into nums values (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd')",
    "create table long_src (id int, v varchar)",
    "insert into long_src values (1, 'abcdef')",
]
WRAP_REPROS = [
    pytest.param("select v::varchar(3) from src group by v::varchar(3) order by 1", [("ab",), ("cd",)], id="group-by"),
    pytest.param(
        "select v::varchar(3) as x from src group by v::varchar(3) order by 1", [("ab",), ("cd",)], id="group-by-alias"
    ),
    pytest.param("select v::varchar(3) from src group by 1 order by 1", [("ab",), ("cd",)], id="group-by-ordinal"),
    pytest.param(
        "select v::varchar(3), count(*) from src group by v order by 1", [("ab", 1), ("cd", 1)], id="group-by-column"
    ),
    pytest.param(
        "select try_cast(v as varchar(3)) as x from src group by try_cast(v as varchar(3)) order by 1",
        [("ab",), ("cd",)],
        id="group-by-try-cast",
    ),
    pytest.param("select v::varchar(3) from src order by v::varchar(3)", [("ab",), ("cd",)], id="order-by"),
    pytest.param(
        "select distinct v::varchar(3) from src order by v::varchar(3)", [("ab",), ("cd",)], id="distinct-order-by"
    ),
    pytest.param("select v::varchar(3) from src where v::varchar(3) = 'ab'", [("ab",)], id="where"),
    pytest.param(
        "select v::varchar(3) from src join other on src.id = other.k order by 1", [("ab",), ("cd",)], id="join"
    ),
    pytest.param(
        "select v::varchar(3) from src join other on src.id = other.k group by v::varchar(3) order by 1",
        [("ab",), ("cd",)],
        id="join-group-by",
    ),
    pytest.param("select name::varchar(5) as a, a as b from gb", [("abc", "abc")], id="alias-reference"),
    pytest.param("select name::varchar(5) as a from gb where a = 'abc'", [("abc",)], id="alias-where"),
    pytest.param(
        "select name::varchar(5) as a from gb qualify row_number() over (order by a) = 1",
        [("abc",)],
        id="alias-qualify",
    ),
    pytest.param(
        "select v::varchar(3) as x from nums order by i desc limit 3", [("d",), ("c",), ("b",)], id="order-by-limit"
    ),
    pytest.param(
        "select distinct v::varchar(3) as x from nums order by x desc limit 2", [("d",), ("c",)], id="distinct-limit"
    ),
    pytest.param(
        "select v::varchar(3) as x, row_number() over (order by i desc) as rn from nums order by rn",
        [("d", 1), ("c", 2), ("b", 3), ("a", 4)],
        id="window",
    ),
    pytest.param(
        "select v::varchar(3) as x from long_src group by v::varchar(3)",
        100078,
        id="group-by-too-long",
        marks=COLUMN_NOT_CHECKED,
    ),
    pytest.param(
        "select v::varchar(3) as a, a from long_src", 100078, id="alias-reference-too-long", marks=COLUMN_NOT_CHECKED
    ),
    pytest.param(
        "select v::varchar(3) as x, row_number() over (order by id) from long_src",
        100078,
        id="window-too-long",
        marks=COLUMN_NOT_CHECKED,
    ),
]


@pytest.mark.parametrize(("query", "expected"), WRAP_REPROS)
def test_query_checked_from_outside(cur: snowflake.connector.cursor.SnowflakeCursor, query: str, expected: object):
    for setup in WRAP_SETUP:
        cur.execute(setup)
    if isinstance(expected, int):
        with pytest.raises(ProgrammingError) as excinfo:
            cur.execute(query)
        assert message(excinfo.value) == "100078 (22000): String 'abcdef' is too long and would be truncated"
    else:
        described = [column.name for column in cur.describe(query) or []]
        cur.execute(query)
        assert cur.fetchall() == expected
        assert cur.description
        assert [column.name for column in cur.description] == described


def test_alias_reference_same_name(cur: snowflake.connector.cursor.SnowflakeCursor):
    # RG35: it runs; the row's two columns, both named A, are told apart only by position, which fakesnow, as
    # upstream, doesn't keep
    for setup in WRAP_SETUP:
        cur.execute(setup)
    cur.execute("select name::varchar(5) as a, a from gb")
    assert len(cur.fetchall()) == 1


@pytest.mark.parametrize(
    "statement",
    [
        "create table ctas as select v::varchar(3) as x from src group by v::varchar(3)",
        "create table ctas as select v::varchar(3) as x, row_number() over (order by v) as rn from src",
        "create table ctas as select name::varchar(5) as a, a as b from gb",
    ],
)
def test_create_table_as_checked_from_outside(cur: snowflake.connector.cursor.SnowflakeCursor, statement: str):
    for setup in WRAP_SETUP:
        cur.execute(setup)
    cur.execute(statement)
    cur.execute("select count(*) from ctas")
    assert (cur.fetchone() or (0,))[0] > 0


@COLUMN_NOT_CHECKED
def test_create_table_as_checked_from_outside_too_long(cur: snowflake.connector.cursor.SnowflakeCursor):
    # a CTAS of only a select list over its tables reports the cast as a failed write
    for setup in WRAP_SETUP:
        cur.execute(setup)
    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute("create table ctas as select id, v::varchar(3) as x from long_src")
    assert message(excinfo.value) == (
        "100078 (22000): DML operation to table DB1.SCHEMA1.CTAS failed on column X with error: "
        "String 'abcdef' is too long and would be truncated"
    )


@pytest.mark.xfail(
    raises=pytest.fail.Exception,
    reason="a CTAS's cast evaluated as rows are grouped, filtered or windowed isn't checked",
    strict=True,
)
def test_create_table_as_group_by_too_long(cur: snowflake.connector.cursor.SnowflakeCursor):
    # where Snowflake evaluates the cast as the rows are grouped, it fails as a cast, not as a write
    for setup in WRAP_SETUP:
        cur.execute(setup)
    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute("create table ctas as select v::varchar(3) as x from long_src group by v::varchar(3)")
    assert message(excinfo.value) == "100078 (22000): String 'abcdef' is too long and would be truncated"


@COLUMN_NOT_CHECKED
def test_insert_select_alias_reference(cur: snowflake.connector.cursor.SnowflakeCursor):
    # an INSERT's SELECT is checked from outside too
    for setup in WRAP_SETUP:
        cur.execute(setup)
    cur.execute("create table target (a varchar(5), b varchar(5))")
    cur.execute("insert into target select name as a, a from gb group by name")
    assert cur.fetchall() == [(1,)]
    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute("insert into target select v as a, a from long_src group by v")
    assert message(excinfo.value) == (
        "100078 (22000): DML operation to table TARGET failed on column A with error: "
        "String 'abcdef' is too long and would be truncated"
    )


@pytest.mark.parametrize("fields", [1, 10, 11, 100, 101])
@pytest.mark.parametrize("position", ["first", "middle", "last"])
def test_copy_into_csv_many_fields(cur: snowflake.connector.cursor.SnowflakeCursor, fields: int, position: str):
    stage = f"varchar_length_fields_{fields}_{position}"
    # RA35/RG35: however many fields a file has, a VARCHAR(n) column's are read as text, and checked
    at = {"first": 0, "middle": fields // 2, "last": fields - 1}[position]
    columns = ", ".join(f"c{i} {'varchar(5)' if i == at else 'int'}" for i in range(fields))
    cur.execute(f"create table example ({columns})")
    cur.execute(f"create stage {stage}")

    def row(text: str) -> str:
        return ",".join(text if i == at else str(i) for i in range(fields)) + "\n"

    _put(cur, stage, {"fits.csv": row("007"), "long.csv": row("abcdef")})
    cur.execute(f"copy into example from @{stage}/fits.csv file_format=(type=csv)")
    cur.execute(f"select c{at} from example")
    assert cur.fetchall() == [("007",)]
    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute(f"copy into example from @{stage}/long.csv file_format=(type=csv)")
    assert message(excinfo.value).startswith(
        "100074 (54000): User character length limit (5) exceeded by string 'abcdef'"
    )


@pytest.mark.parametrize(
    ("table", "copy", "options", "data", "expected"),
    [
        pytest.param(
            "a int, s varchar(10), z int",
            "copy into example (s, a)",
            "",
            "007,1\n",
            [(1, "007", None)],
            id="column-list",
        ),
        pytest.param(
            "s varchar(10), n int",
            "copy into example",
            "field_optionally_enclosed_by='\"'",
            '"007",1\n"a,b",2\n"a""b",3\n',
            [("007", 1), ("a,b", 2), ('a"b', 3)],
            id="enclosed",
        ),
        pytest.param(
            "s varchar(10), n int",
            "copy into example",
            "null_if=('nil')",
            "nil,1\n007,2\n",
            [(None, 1), ("007", 2)],
            id="null-if",
        ),
        pytest.param(
            "s varchar(10), n int", "copy into example", "skip_header=1", "s,n\n007,1\n", [("007", 1)], id="skip-header"
        ),
    ],
)
def test_copy_into_csv_text_fields(
    cur: snowflake.connector.cursor.SnowflakeCursor, table: str, copy: str, options: str, data: str, expected: list
):
    stage = f"varchar_length_text_fields_{len(data)}_{len(options)}"
    # RA35: a VARCHAR(n) column's fields read as text, with the file format's other options
    cur.execute(f"create table example ({table})")
    cur.execute(f"create stage {stage}")
    _put(cur, stage, {"a.csv": data})
    cur.execute(f"{copy} from @{stage} file_format=(type=csv {options})")
    cur.execute("select * from example order by 2")
    assert cur.fetchall() == expected


# --- a failed check in a transaction the session has open, where Snowflake fails only the statement


# Snowflake fails these with 100078 or 100074 and the transaction goes on, but a check failing in DuckDB would abort
# its transaction, and one decided before DuckDB binds the statement could hide another error, so in a transaction the
# session has open nothing is checked
NOT_CHECKED_IN_A_TRANSACTION = pytest.mark.xfail(
    raises=pytest.fail.Exception,
    reason="in a transaction the session has open, no VARCHAR(n) length is checked",
    strict=True,
)


@NOT_CHECKED_IN_A_TRANSACTION
def test_sized_cast_in_a_transaction(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create table keepme (i int)")
    cur.execute("begin")
    cur.execute("insert into keepme values (1)")
    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute("select 'abc'::varchar(2)")
    assert message(excinfo.value) == "100078 (22000): String 'abc' is too long and would be truncated"

    # the transaction goes on, and commits both rows
    cur.execute("insert into keepme values (2)")
    cur.execute("commit")
    cur.execute("select * from keepme order by i")
    assert cur.fetchall() == [(1,), (2,)]


@NOT_CHECKED_IN_A_TRANSACTION
@pytest.mark.parametrize("autocommit", [True, False])
def test_insert_in_a_transaction(_fakesnow: None, autocommit: bool):
    with (
        snowflake.connector.connect(database="db1", schema="schema1", paramstyle="qmark") as conn,
        conn.cursor() as cur,
    ):
        cur.execute("create table keepme (i int, v varchar(2))")
        if autocommit:
            cur.execute("begin")
        else:
            conn.autocommit(False)
        cur.execute("insert into keepme values (1, 'ok')")
        for statement, params in [
            ("insert into keepme values (2, 'no'), (3, 'abc')", None),
            ("insert into keepme (i, v) values (?, ?)", [4, "abc"]),
        ]:
            with pytest.raises(ProgrammingError) as excinfo:
                cur.execute(statement, params)
            assert message(excinfo.value) == (
                "100078 (22000): DML operation to table KEEPME failed on column V with error: "
                "String 'abc' is too long and would be truncated"
            )
        cur.execute("insert into keepme values (5, 'ok')")
        conn.commit()
        cur.execute("select * from keepme order by i")
        assert cur.fetchall() == [(1, "ok"), (5, "ok")]


# Snowflake's errors binding these, which come before any length's: fakesnow gives upstream's where they differ
@pytest.mark.parametrize("transaction", [False, True])
@pytest.mark.parametrize(
    ("statement", "errno"),
    [
        ("select no_such_col, 'abc'::varchar(2)", 904),
        # Snowflake 002139, fakesnow 002003
        ("select no_such_func(1), 'abc'::varchar(2)", None),
        ("insert into t (v, missing_col) values ('abc', 1)", 904),
        # Snowflake 002020, fakesnow 002043
        ("insert into t values ('abc', 'extra')", None),
        # Snowflake 002025, fakesnow 002043
        ("insert into t (v, v) values ('abc', 'ok')", None),
        # Snowflake 002012, fakesnow 001003
        ("insert into t values ('abc'), ('ok', 'extra')", None),
    ],
)
def test_binding_errors_before_lengths(
    cur: snowflake.connector.cursor.SnowflakeCursor, statement: str, errno: int | None, transaction: bool
):
    cur.execute("create table t (v varchar(2))")
    if transaction:
        cur.execute("begin")
    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute(statement)
    if errno:
        assert excinfo.value.errno == errno
    else:
        assert excinfo.value.errno not in (100074, 100078)


@NOT_CHECKED_IN_A_TRANSACTION
@pytest.mark.parametrize(
    ("rows", "statement"),
    [
        # an UPDATE of no rows writes nothing, so fails nothing
        (["ok"], "update t set v = (select v from src)"),
        ([], "merge into t using src on t.v = src.v when not matched then insert (v) values (src.v)"),
        ([], "insert into t select v from src"),
        ([], "copy into t from @varchar_length_tx/long.csv file_format=(type=csv)"),
    ],
)
def test_not_checked_in_a_transaction(cur: snowflake.connector.cursor.SnowflakeCursor, rows: list[str], statement: str):
    cur.execute("create table keepme (i int)")
    cur.execute("create table t (v varchar(2))")
    for row in rows:
        cur.execute(f"insert into t values ('{row}')")
    cur.execute("create table src (v varchar(10))")
    cur.execute("insert into src values ('abc')")
    cur.execute("create stage varchar_length_tx")
    _put(cur, "varchar_length_tx", {"long.csv": "abc\n"})
    cur.execute("begin")
    cur.execute("insert into keepme values (1)")
    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute(statement)
    assert excinfo.value.errno in (100074, 100078)
    cur.execute("insert into keepme values (2)")
    cur.execute("commit")
    cur.execute("select * from keepme order by i")
    assert cur.fetchall() == [(1,), (2,)]


@NOT_CHECKED_IN_A_TRANSACTION
def test_write_pandas_in_a_transaction(conn: snowflake.connector.SnowflakeConnection):
    cur = conn.cursor()
    cur.execute("create table keepme (i int)")
    cur.execute("create table t (V varchar(2))")
    cur.execute("begin")
    cur.execute("insert into keepme values (7)")
    with pytest.raises(ProgrammingError) as excinfo:
        snowflake.connector.pandas_tools.write_pandas(conn, pd.DataFrame({"V": ["abc"]}), "T")
    assert message(excinfo.value) == "100074 (54000): User character length limit (2) exceeded by string 'abc'"

    # the transaction goes on, so its rollback discards both rows
    cur.execute("insert into keepme values (8)")
    cur.execute("rollback")
    cur.execute("select count(*) from keepme")
    assert cur.fetchall() == [(0,)]


# --- names match as DuckDB and Snowflake match them: only ASCII letters' case can differ, and only when unquoted


def test_column_named_like_another_in_another_case(conn: snowflake.connector.SnowflakeConnection):
    # "Ä" and "ä" are two columns, and only "Ä" has a length
    cur = conn.cursor()
    cur.execute('create table example ("Ä" varchar(1), "ä" varchar)')
    cur.execute("""insert into example ("ä") values ('abcd')""")
    cur.execute("""update example set "ä" = 'abcdef'""")
    snowflake.connector.pandas_tools.write_pandas(conn, pd.DataFrame({"ä": ["abcd"]}), "EXAMPLE")
    cur.execute('select "ä" from example order by "ä"')
    assert cur.fetchall() == [("abcd",), ("abcdef",)]


# --- write_pandas's ON_ERROR


@pytest.mark.parametrize(
    ("on_error", "status", "loaded", "limit"),
    [("continue", "PARTIALLY_LOADED", [("x",)], 2), ("skip_file", "LOAD_FAILED", [], 1)],
)
def test_write_pandas_on_error(
    conn: snowflake.connector.SnowflakeConnection, on_error: str, status: str, loaded: list, limit: int
):
    cur = conn.cursor()
    cur.execute("create table target (V varchar(2))")

    result = snowflake.connector.pandas_tools.write_pandas(
        conn, pd.DataFrame({"V": ["abc", "x"]}), "TARGET", on_error=on_error
    )

    message = "User character length limit (2) exceeded by string 'abc'"
    assert result[:3] == (False, 1, 2)
    # the file, as Snowflake names the connector's, isn't compared
    assert result[3][0][1:] == (status, 2, len(loaded), limit, 1, message, 1, None, None)
    cur.execute("select * from target")
    assert cur.fetchall() == loaded


# --- a CSV field's escapes


def test_copy_into_csv_escape(cur: snowflake.connector.cursor.SnowflakeCursor):
    # Snowflake reads the unenclosed field a\\ as a\, two characters, which fit
    cur.execute("create table example (v varchar(2))")
    cur.execute("create stage varchar_length_escape")
    _put(cur, "varchar_length_escape", {"esc.csv": b"a\\\\\n"})

    cur.execute("copy into example from @varchar_length_escape file_format=(type=csv)")
    assert cur.fetchall()[0][1:4] == ("LOADED", 1, 1)


# --- lengths Snowflake gives a CTAS's columns


@pytest.mark.parametrize(
    ("expression", "described", "too_long"),
    [
        ("'ab'::varchar(2) || 'cd'::varchar(3)", "VARCHAR(5)", "abcdef"),
        ("concat('a'::varchar(1), 'b'::varchar(2), 'c'::varchar(3))", "VARCHAR(6)", "abcdefg"),
        ("'ab'::varchar(2) || 'xyz'", "VARCHAR(5)", "abcdef"),
        ("('ab'::varchar(2) || 'cd'::varchar(3)) || 'e'::varchar(1)", "VARCHAR(6)", "abcdefg"),
        # a literal is at least one long, and counted in characters
        ("'a'::varchar(1) || ''", "VARCHAR(2)", "abc"),
        ("'ab'::varchar(2) || ''", "VARCHAR(3)", "abcd"),
        ("concat('a'::varchar(1), '')", "VARCHAR(2)", "abc"),
        ("concat('a'::varchar(1), '', '')", "VARCHAR(3)", "abcd"),
        ("'' || 'a'::varchar(2) || ''", "VARCHAR(4)", "abcde"),
        ("concat('a'::varchar(1), 'xyz')", "VARCHAR(4)", "abcde"),
        ("concat('a'::varchar(1), 'é🎈')", "VARCHAR(3)", "abcd"),
        ("concat('a'::varchar(1) || 'bc', 'd'::char(2))", "VARCHAR(5)", "abcdef"),
        ("'a'::varchar(1) || null::varchar(3)", "VARCHAR(4)", "abcde"),
        # CONCAT_WS's separator is counted between each two parts, and TRY_CAST as its type
        ("concat_ws('---', 'ab'::varchar(2), 'cd'::varchar(2), 'ef'::varchar(2))", "VARCHAR(12)", "abcdefghijklm"),
        ("concat_ws(',', 'ab'::varchar(2))", "VARCHAR(2)", "abc"),
        ("concat_ws('', 'ab'::varchar(2), 'cd'::varchar(2))", "VARCHAR(5)", "abcdef"),
        ("concat_ws('--', 'ab'::varchar(2), 'xyz')", "VARCHAR(7)", "abcdefgh"),
        ("concat_ws(',', try_cast('ab' as varchar(2)), 'c'::varchar(3))", "VARCHAR(6)", "abcdefg"),
        ("concat(try_cast('ab' as varchar(2)))", "VARCHAR(2)", "abc"),
        ("concat(try_cast('ab' as varchar(2)), 'c'::varchar(1))", "VARCHAR(3)", "abcd"),
        ("try_cast('ab' as varchar(2)) || 'cd'", "VARCHAR(4)", "abcde"),
        ("concat('a'::varchar(10000000), 'b'::varchar(6777215))", "VARCHAR(16777215)", None),
        # as long as the default or longer is the default, which isn't checked
        ("concat('a'::varchar(10000000), 'b'::varchar(6777216))", "VARCHAR(16777216)", None),
    ],
)
def test_create_table_as_concatenation(
    cur: snowflake.connector.cursor.SnowflakeCursor, expression: str, described: str, too_long: str | None
):
    # a concatenation is as long as its parts together
    cur.execute(f"create table example as select {expression} as v")
    cur.execute("describe table example")
    assert [row[:2] for row in cur.fetchall()] == [("V", described)]

    if too_long:
        cur.execute(f"insert into example values ('{too_long[:-1]}')")
        with pytest.raises(ProgrammingError) as excinfo:
            cur.execute(f"insert into example values ('{too_long}')")
        assert (excinfo.value.errno, excinfo.value.sqlstate) == (100078, "22000")


def test_longer_than_the_default_length(cur: snowflake.connector.cursor.SnowflakeCursor):
    # 16777216 is the default length, not the maximum
    cur.execute("create table example (v varchar(16777217))")
    cur.execute("insert into example values ('abc')")
    cur.execute("describe table example")
    assert [row[:2] for row in cur.fetchall()] == [("V", "VARCHAR(16777217)")]


@pytest.mark.parametrize("select", ["*", "v, a as b, t, o", "src.*", "v as v, a as a, t as t, o as o"])
def test_create_table_as_keeps_declared_types(cur: snowflake.connector.cursor.SnowflakeCursor, select: str):
    cur.execute("create table src (v varchar(1), a array, t timestamp_ltz, o object)")
    cur.execute(f"create table example as select {select} from src")
    cur.execute("describe table example")
    assert [row[1] for row in cur.fetchall()] == ["VARCHAR(1)", "ARRAY", "TIMESTAMP_LTZ(9)", "OBJECT"]


def test_columns_named_alike_but_for_a_non_ascii_letters_case(conn: snowflake.connector.SnowflakeConnection):
    # "é" and "É" are two columns, and only "É" is as short as VARCHAR(2)
    cur = conn.cursor()
    cur.execute('create table example ("é" varchar(10), "É" varchar(2))')
    cur.execute("""insert into example ("é", "É") values ('12345', 'ab')""")
    cur.execute("insert into example values ('12345', 'ab')")
    cur.execute("""update example set "é" = '12345'""")
    cur.execute("create stage varchar_length_accents")
    _put(cur, "varchar_length_accents", {"a.csv": "12345,ab\n"})
    cur.execute("copy into example from @varchar_length_accents file_format=(type=csv)")
    snowflake.connector.pandas_tools.write_pandas(conn, pd.DataFrame({"é": ["12345"], "É": ["ab"]}), "EXAMPLE")
    cur.execute("select * from example")
    assert cur.fetchall() == [("12345", "ab")] * 4


def test_cast_of_a_column_named_like_a_text_one(cur: snowflake.connector.cursor.SnowflakeCursor):
    # "é" isn't text, so its cast isn't checked, though "É" is text
    cur.execute('create table example ("é" float, "É" varchar)')
    cur.execute("insert into example values (1.0, 'a')")
    cur.execute('select cast("é" as varchar(2)) from example')
    # Snowflake gives '1', fakesnow DuckDB's '1.0'
    assert len(cur.fetchall()) == 1


@pytest.mark.xfail(
    raises=(ProgrammingError, AssertionError),
    reason="fakesnow reads a CSV file with fewer fields than the table as upstream does: 002043, or 000904 for a "
    "column list, where Snowflake fails with 100080 or loads it",
    strict=True,
)
@pytest.mark.parametrize(
    ("table", "file", "statement", "loaded"),
    [
        ("(a int, b varchar(5))", "42\n", "copy into example from @varchar_length_narrow", None),
        ("(a int, b varchar(5))", "42\n", "copy into example (a, b) from @varchar_length_narrow", 1),
        (
            "(a varchar(5), b varchar(5))",
            "a,b\n",
            "copy into example from @varchar_length_narrow file_format=(type=csv skip_header=1)",
            0,
        ),
        ("(a varchar(5), b varchar(5))", "", "copy into example from @varchar_length_narrow", 0),
    ],
)
def test_copy_into_csv_narrower_than_the_table(
    cur: snowflake.connector.cursor.SnowflakeCursor, table: str, file: str, statement: str, loaded: int | None
):
    # never DuckDB's own error, which naming more fields than the file has raises
    cur.execute(f"create table example {table}")
    cur.execute("create stage varchar_length_narrow")
    _put(cur, "varchar_length_narrow", {"narrow.csv": file})
    if loaded is None:
        with pytest.raises(ProgrammingError) as excinfo:
            cur.execute(statement)
        assert (excinfo.value.errno, excinfo.value.sqlstate) == (100080, "22000")
    else:
        cur.execute(statement)
        assert cur.fetchall()[0][1:4] == ("LOADED", loaded, loaded)


def test_alter_table_if_exists_of_a_missing_table_records_nothing(cur: snowflake.connector.cursor.SnowflakeCursor):
    # fakesnow's own column metadata: ALTER ... IF EXISTS of a missing table changes nothing, so records nothing
    cur.execute("alter table if exists never_exists add column x varchar(5), y array")
    cur.execute(
        "select count(*) from _fs_global._fs_information_schema._fs_columns_ext where ext_table_name = 'NEVER_EXISTS'"
    )
    assert cur.fetchall() == [(0,)]


@pytest.mark.xfail(
    raises=AssertionError,
    reason="with several chunks, ON_ERROR = SKIP_FILE settles each file on its own, which fakesnow doesn't model, so "
    "it loads every row unchecked",
    strict=True,
)
def test_write_pandas_skip_file_in_chunks(conn: snowflake.connector.SnowflakeConnection):
    cur = conn.cursor()
    cur.execute("create table target (V varchar(2))")

    result = snowflake.connector.pandas_tools.write_pandas(
        conn, pd.DataFrame({"V": ["abc", "ok"]}), "TARGET", on_error="skip_file", chunk_size=1
    )

    # a file a chunk: the one with abc fails, the other loads
    assert result[:3] == (False, 2, 2)
    cur.execute("select * from target")
    assert cur.fetchall() == [("ok",)]


@pytest.mark.parametrize(
    "statements",
    [
        ["create table dst as select src.* from src", "update dst set v = v", "insert into dst select v from src"],
        ["create table dst as select v as v from src", "insert into dst select v from dst"],
        ["create table dst as select (1.0::float)::varchar(1) as v", "update dst set v = v"],
        ["create table dst (v varchar(2))", "insert into dst select v from src"],
    ],
)
def test_column_of_text_duckdb_formats_longer(cur: snowflake.connector.cursor.SnowflakeCursor, statements: list[str]):
    # Snowflake stores 1.0::float as '1', fakesnow as DuckDB's '1.0', so a column's text isn't checked, which would
    # reject it where Snowflake doesn't
    cur.execute("create table src (v varchar(1))")
    cur.execute("insert into src select 1.0::float")
    for statement in statements:
        cur.execute(statement)
    cur.execute("select count(*) from dst")
    assert cur.fetchall()[0][0] > 0


@pytest.mark.xfail(
    raises=AssertionError,
    reason="upstream's read_csv escapes a single quote in NULL_IF twice, so o'clock isn't NULL",
    strict=True,
)
def test_copy_into_csv_null_if_with_a_single_quote(cur: snowflake.connector.cursor.SnowflakeCursor):
    # a field NULL_IF makes NULL is never checked as text: the load isn't checked at all where upstream can't read the
    # options exactly
    cur.execute("create table example (v varchar(2))")
    cur.execute("create stage varchar_length_null_if")
    _put(cur, "varchar_length_null_if", {"null.csv": "o'clock\n"})
    cur.execute("copy into example from @varchar_length_null_if file_format=(type=csv null_if=('o''clock'))")
    cur.execute("select * from example")
    assert cur.fetchall() == [(None,)]
