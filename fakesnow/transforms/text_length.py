"""Snowflake's text lengths, which DuckDB ignores: a write into a VARCHAR(n) column, or a cast to VARCHAR(n), of
a string longer than n characters fails, it's never truncated.

The checks are expressions DuckDB evaluates with the statement, so only statements that write to a column with
a length, or that cast to one, change. A failed check raises DuckDB's error(), which `error` maps to Snowflake's.
That aborts DuckDB's transaction, where Snowflake fails only the statement, so in a transaction the session has open
nothing is checked, see FakeSnowflakeCursor._check_text_lengths.

Only a value that is directly text Snowflake gives exactly as DuckDB does is checked, see is_checked: a string
literal or a bind parameter of text, and a file's own text a load reads. Anything else, eg: a function's result or a
number formatted as text, which Snowflake formats differently, isn't checked, so is never rejected where Snowflake
wouldn't. Nor is a column's value: the text stored in it may be DuckDB's for a value Snowflake formats differently, eg:
'1.0' where Snowflake stores '1'.
"""

from __future__ import annotations

import json
import re
from collections.abc import Callable, Mapping
from typing import Literal

import duckdb
import snowflake.connector.errors
import sqlglot
from sqlglot import Expr, exp

from fakesnow.expr import decode_ident, fold_ascii

# The length a text type declared without one has. It's Snowflake's default, not its maximum: VARCHAR(16777217) is
# valid too. A length this long or longer isn't checked, so a string that long is never rejected.
DEFAULT_LENGTH = 16777216

TEXT_TYPES = (
    exp.DataType.Type.VARCHAR,
    exp.DataType.Type.TEXT,
    exp.DataType.Type.CHAR,
    exp.DataType.Type.NCHAR,
    exp.DataType.Type.NVARCHAR,
)

# a load's values: a CSV file's, which its error shows differently, or another file's, eg: Parquet's
Load = Literal["csv", "file"]

# Snowflake's errors, keyed by the errno the failed check carries
_LOAD_ERRNOS = {"csv": "100074/csv", "file": "100074"}
_DML_ERRNO = "100078"

# keeps the check's context and value apart, so the error never mistakes an identifier for part of the value
_ERROR_TAG = "fakesnow: text length exceeded: "

# The checks give back the value, with its type, unless it's text that's too long. typeof() is the value's
# type as bound, so a bind parameter of another type is never counted.
# list_transform evaluates the value once, so a placeholder in it is bound once
_CHECK = sqlglot.parse_one(
    f"""list_transform([_fs_value], lambda v: CASE WHEN typeof(v) = 'VARCHAR' AND length(CAST(v AS VARCHAR)) > _fs_size
    THEN error('{_ERROR_TAG}' || to_json([_fs_errno, _fs_head, CAST(v AS VARCHAR)])) ELSE v END)[1]""",
    read="duckdb",
)
# a column is cheap to read twice, without list_transform's list per row
_COLUMN_CHECK = sqlglot.parse_one(
    f"""CASE WHEN typeof(_fs_value) = 'VARCHAR' AND length(CAST(_fs_value AS VARCHAR)) > _fs_size
    THEN error('{_ERROR_TAG}' || to_json([_fs_errno, _fs_head, CAST(_fs_value AS VARCHAR)])) ELSE _fs_value END""",
    read="duckdb",
)


def declared_length(data_type: exp.DataType) -> int | None:
    """The length of a text type: as declared, 1 for CHAR, or Snowflake's default. None for other types."""
    if data_type.this not in TEXT_TYPES:
        return None
    if (size := data_type.find(exp.DataTypeParam)) and isinstance(size.this, exp.Literal) and size.this.is_int:
        return int(size.this.this)
    if data_type.this in (exp.DataType.Type.CHAR, exp.DataType.Type.NCHAR) and not data_type.expressions:
        # Snowflake's CHAR is VARCHAR(1)
        return 1
    return DEFAULT_LENGTH


def table_name(parts: list[str]) -> str:
    """A table as Snowflake names it in a DML error: as written, quoting only parts that need quotes."""
    # diagnostic text, not SQL: embedded quotes aren't doubled
    parts = [decode_ident(part) for part in parts]
    return ".".join(part if re.fullmatch(r"[A-Z_][A-Z0-9_$]*", part) else f'"{part}"' for part in parts)


def dml_error(table: str, column: str) -> str:
    """The context Snowflake gives an error writing to a table's column."""
    return f"DML operation to table {table} failed on column {decode_ident(column)} with error: "


def check_insert(
    expression: exp.Insert,
    table: str | None,
    lengths: Mapping[str, tuple[str, int]],
    columns: Callable[[], list[tuple[str, str | None]]],
    *,
    load: Load | None = None,
    strings: bool = False,
) -> exp.Insert:
    """Check the strings an INSERT writes into the target's columns with a length.

    `lengths` maps each such column, folded as DuckDB matches it (see fold_ascii), to its name and length, and
    `columns` gives the target's columns in order with each one's DEFAULT as DuckDB SQL, read only when needed. Only
    VALUES whose rows are all checked values, see is_checked, and a single plain SELECT's checked items are checked.
    The error names `table` as a DML error does, or without a table is a cast's. `load` raises instead the error
    Snowflake gives loading a file's values, with COPY INTO, which are all the file's own text. `strings` says every
    value is known to be a string, eg: a dataframe's, which DuckDB may read as another type, eg: an ENUM.
    """
    source = expression.expression
    if not isinstance(source, (exp.Query, exp.Values)):
        return expression

    if isinstance(source, exp.Values) and all(
        _fits(value, min(size for _, size in lengths.values()))
        for row in source.expressions
        for value in (row.expressions if isinstance(row, exp.Tuple) else [row])
    ):
        # every value fits any of the columns, wherever it's written
        return expression

    target = expression.this
    if expression.args.get("by_name") and isinstance(source, exp.Select):
        # COPY INTO's MATCH_BY_COLUMN_NAME matches the select's names
        names = [projection.alias_or_name for projection in source.expressions]
    elif isinstance(target, exp.Schema):
        names = [column.name for column in target.expressions]
    else:
        names = [name for name, _ in columns()]

    checked = [(i, lengths[fold_ascii(name)]) for i, name in enumerate(names) if fold_ascii(name) in lengths]
    rows = [row.expressions if isinstance(row, exp.Tuple) else [row] for row in source.expressions]

    def default(value: Expr, column: str) -> Expr | None:
        if not (isinstance(value, exp.Var) and value.name.upper() == "DEFAULT"):
            return value
        # DEFAULT is only valid directly in VALUES, so check the default it stands for
        return sqlglot.parse_one(sql, read="duckdb") if (sql := dict(columns()).get(column)) else None

    if isinstance(source, exp.Values):
        # Snowflake gives a VALUES column one type for all its rows, so text that's in a column with a number, eg:
        # '01' beside 2, is written as the number's text. A bind parameter's type is only known as it's bound, so a
        # column of several rows is checked only when all are string literals or NULL.
        def checked_value(value: Expr) -> bool:
            if len(rows) > 1:
                return isinstance(value, exp.Null) or (isinstance(value, exp.Literal) and value.is_string)
            return is_checked(value)

        checked = [
            (i, limit)
            for i, limit in checked
            if all(
                i >= len(values) or (value := default(values[i], limit[0])) is None or checked_value(value)
                for values in rows
            )
        ]
    elif not load:
        texts = _select_texts(source)
        checked = [(i, limit) for i, limit in checked if texts(i)]
    if not checked:
        return expression

    def check(value: Expr, column: str, size: int) -> Expr | None:
        error_prefix = "" if load or table is None else dml_error(table, column)
        return _check_value(value, size, error_prefix, load=load, strings=strings)

    if isinstance(source, exp.Values):
        for values in rows:
            for i, (column, size) in checked:
                if (
                    i < len(values)
                    and (value := default(values[i], column)) is not None
                    and (replacement := check(value, column, size)) is not None
                ):
                    values[i].replace(replacement)
        return expression

    # check the source's rows on their way into the table, by name or by position
    if expression.args.get("by_name"):
        aliases = names
        alias = exp.TableAlias(this=exp.to_identifier("_fs_src"))
    else:
        aliases = [f"_fs_col{i}" for i in range(checked[-1][0] + 1)]
        alias = exp.TableAlias(this=exp.to_identifier("_fs_src"), columns=[exp.to_identifier(a) for a in aliases])
    replace = []
    for i, (column, size) in checked:
        name = exp.to_identifier(aliases[i], quoted=True)
        replacement = check(exp.column(name), column, size)
        assert replacement is not None
        replace.append(exp.alias_(replacement, name))
    expression.set("expression", exp.select(exp.Star(replace=replace)).from_(exp.Subquery(this=source, alias=alias)))
    return expression


def check_update(
    expression: exp.Update,
    table: str,
    lengths: Mapping[str, tuple[str, int]],
    columns: Callable[[], list[tuple[str, str | None]]],
) -> exp.Update:
    """Check the strings an UPDATE sets in the target's columns with a length, when they're checked values."""
    for eq in expression.expressions:
        if not (isinstance(eq, exp.EQ) and (limit := lengths.get(fold_ascii(eq.this.name)))):
            continue
        column, size = limit
        value = eq.expression
        if isinstance(value, exp.Column) and not value.this.quoted and value.name.upper() == "DEFAULT":
            if (default := dict(columns()).get(column)) is None:
                continue
            value = sqlglot.parse_one(default, read="duckdb")
        if is_checked(value):
            eq.set("expression", _check_value(value, size, dml_error(table, column)) or value)
        elif value is not eq.expression:
            eq.set("expression", value)
    return expression


def checked_outputs(select: exp.Select, width: int) -> list[tuple[int, int, Expr]]:
    """The output columns of a SELECT, of `width` columns, whose item is directly a sized text cast of a checked value,
    see is_checked, by position, with their lengths and items.

    A bind parameter's type is only known as it's bound, so a cast of one isn't, nor is a TRY_CAST, which never fails.
    An item after a second star has no known position.
    """
    items = select.expressions
    stars = [i for i, item in enumerate(items) if item.is_star]
    outputs = []
    for i, item in enumerate(items):
        if stars and i > stars[0]:
            if len(stars) > 1:
                break
            # the star stands for the columns the other items don't
            position = i + width - len(items)
        else:
            position = i
        value = item.this if isinstance(item, exp.Alias) else item
        if (
            type(value) is exp.Cast
            and (size := _checked_length(value))
            and not isinstance(value.this, exp.Placeholder)
            and is_checked(value.this)
        ):
            outputs.append((position, size, item))
    return outputs


def wrap_checks(
    query: exp.Select,
    width: int,
    checks: Mapping[int, tuple[int, str]],
    names: list[str] | None = None,
) -> exp.Select:
    """A SELECT of a query's `width` columns, by position, with those in `checks` checked against their length and
    reported with their error prefix: the query itself is unchanged, so means and orders the same.

    Its columns are named by `names`, else left for the caller to rename.
    """
    columns = [f"_fs_c{i}" for i in range(width)]
    items: list[Expr] = []
    for i, name in enumerate(columns):
        column = exp.column(exp.to_identifier(name, quoted=True))
        value = _check(column, checks[i][0], checks[i][1]) if i in checks else column
        items.append(exp.alias_(value, names[i] if names else name, quoted=True))
    alias = exp.TableAlias(
        this=exp.to_identifier("_fs_q"), columns=[exp.to_identifier(c, quoted=True) for c in columns]
    )
    return exp.select(*items).from_(exp.Subquery(this=query, alias=alias))


def is_checked(value: Expr) -> bool:
    """Whether a value is one whose length is checked: text Snowflake gives exactly as DuckDB does.

    That's only a string literal, NULL or a bind parameter, whose type the check also tests, aliased or not. Nothing
    else is: no function, operator, cast or column.
    """
    if isinstance(value, exp.Alias):
        value = value.this
    if isinstance(value, exp.Literal):
        return value.is_string
    return isinstance(value, (exp.Null, exp.Placeholder))


def _select_texts(query: Expr) -> Callable[[int], bool]:
    """Whether an INSERT's single plain SELECT's item at each position is checked, see is_checked."""
    if isinstance(query, exp.Subquery) and not any(v for arg, v in query.args.items() if arg != "this"):
        query = query.this
    if not isinstance(query, exp.Select) or query.args.get("with_"):
        return lambda _: False
    projections = query.expressions
    if any(p.is_star for p in projections):
        # a star's columns are a table's, which aren't checked, and the items after it have no known position
        return lambda _: False
    texts = [is_checked(p) for p in projections]
    return lambda i: i < len(texts) and texts[i]


def error(e: duckdb.InvalidInputException) -> snowflake.connector.errors.ProgrammingError | None:
    """Snowflake's error for a failed check, None for any other error."""
    msg = str(e.args[0]).removeprefix("Invalid Input Error: ")
    if not msg.startswith(_ERROR_TAG):
        return None
    errno, head, value = json.loads(msg.removeprefix(_ERROR_TAG))
    return _snowflake_error(errno, head, value)


def _snowflake_error(errno: str, head: str, value: str) -> snowflake.connector.errors.ProgrammingError:
    if errno == _LOAD_ERRNOS["csv"]:
        # a CSV file's string is shown to its first 101 characters
        value = value[:101]
    elif len(shown := value.encode()) > 200:
        # otherwise Snowflake shows the first 200 bytes of the string, without splitting a character
        value = shown[:200].decode(errors="ignore") + "..."
    if errno in _LOAD_ERRNOS.values():
        return snowflake.connector.errors.ProgrammingError(
            msg=f"User character length limit ({head}) exceeded by string '{value}'", errno=100074, sqlstate="54000"
        )
    return snowflake.connector.errors.ProgrammingError(
        msg=f"{head}String '{value}' is too long and would be truncated", errno=100078, sqlstate="22000"
    )


def load_error(size: int, value: str) -> snowflake.connector.errors.ProgrammingError:
    """Snowflake's error for a loaded file's string that's too long, eg: write_pandas's."""
    return _snowflake_error(_LOAD_ERRNOS["file"], str(size), value)


def _checked_length(cast: exp.Cast) -> int | None:
    """The length a cast's string is checked against, None when it needs no check."""
    if (size := declared_length(cast.to)) is None or size >= DEFAULT_LENGTH or _fits(cast.this, size):
        return None
    return size


def _fits(value: Expr, size: int) -> bool:
    """Whether a value needs no check: a literal that isn't text, or a string literal that fits."""
    if isinstance(value, exp.Literal) and value.is_string:
        return len(value.this) <= size
    return isinstance(value, (exp.Literal, exp.Null, exp.Boolean))


def _check_value(
    value: Expr, size: int, error_prefix: str, *, load: Load | None = None, strings: bool = False
) -> Expr | None:
    """A check of a value written to a column, None for a value that fits, which needs none."""
    if _fits(value, size):
        return None
    return _check(value, size, error_prefix, load=load, strings=strings)


def _check(
    value: Expr, size: int, error_prefix: str, *, safe: bool = False, load: Load | None = None, strings: bool = False
) -> Expr:
    check = (_COLUMN_CHECK if isinstance(value, exp.Column) else _CHECK).copy()
    if strings:
        # a value known to be a string, whatever DuckDB's type for it, is counted as its text
        condition = check.find(exp.And)
        assert condition is not None
        condition.replace(condition.expression)
    if load == "csv":
        # Snowflake reads a backslash in an unenclosed field as an escape, by default, eg: \\ is one backslash, which
        # DuckDB doesn't, so a field with one may be longer as DuckDB reads it: it isn't checked
        condition, length = check.find(exp.And), check.find(exp.Length)
        assert condition is not None and length is not None
        text = length.this.copy()
        backslash = exp.func("contains", text, exp.Literal.string("\\"))
        condition.replace(exp.and_(condition.copy(), exp.Not(this=backslash)))
    if safe:
        for failure in check.find_all(exp.Anonymous):
            if failure.name.lower() == "error":
                failure.replace(exp.Null())
    replacements = {
        "_fs_value": value,
        "_fs_size": exp.Literal.number(size),
        "_fs_errno": exp.Literal.string(_LOAD_ERRNOS[load] if load else _DML_ERRNO),
        "_fs_head": exp.Literal.string(str(size) if load else error_prefix),
    }
    for column in list(check.find_all(exp.Column)):
        if column.name in replacements:
            column.replace(replacements[column.name].copy())
    return check
