"""Snowflake's text lengths, which DuckDB ignores: a write into a VARCHAR(n) column, or a cast to VARCHAR(n), of
a string longer than n characters fails, it's never truncated.

The checks are expressions DuckDB evaluates with the statement, so only statements that write to a column with
a length, or that cast to one, change. A failed check raises DuckDB's error(), which `error` maps to Snowflake's.
That aborts DuckDB's transaction, where Snowflake fails only the statement, so in a transaction the session has open
only what Python can decide is checked, see settle_in_python.

Only a value that is directly text Snowflake gives exactly as DuckDB does is checked, see is_checked: a string
literal, a bind parameter of text, or a text column of a table. Anything else, eg: a function's result or a number
formatted as text, which Snowflake formats differently, isn't checked, so is never rejected where Snowflake wouldn't.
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

# A table's columns in order, each with whether it's declared as text, when the table, as a statement names it,
# is a stored table, else None, eg: for a view
StoredColumns = Callable[[exp.Table], list[tuple[str, bool]] | None]

# the statement arg a MERGE's parts keep its USING source in, as Snowflake SQL, see transforms.merge
MERGE_SOURCE = "merge_source"
# the table those parts read the source's rows from
_MERGE_CANDIDATES = "merge_candidates"

# the args a table read directly may have
DIRECT_TABLE_ARGS = ("this", "db", "catalog", "alias", "joins")

# Snowflake's errors, keyed by the errno the failed check carries
_LOAD_ERRNOS = {"csv": "100074/csv", "file": "100074"}
_DML_ERRNO = "100078"

# a check's meta: its length, errno and error head, see settle_in_python
_CHECK_META = "fakesnow_text_length_check"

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
    stored_columns: StoredColumns,
    *,
    load: Load | None = None,
    strings: bool = False,
) -> exp.Insert:
    """Check the strings an INSERT writes into the target's columns with a length.

    `lengths` maps each such column, lower case as DuckDB matches it, to its name and length, and `columns` gives
    the target's columns in order with each one's DEFAULT as DuckDB SQL, read only when needed. Only VALUES whose rows
    are all checked values, see is_checked, and a single plain SELECT's checked items are checked. The error names
    `table` as a DML error does, or without a table is a cast's. `load` raises instead the error Snowflake gives
    loading a file's values, with COPY INTO or write_pandas, which are all the file's own text. `strings` says every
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
            return is_checked(value, stored_columns)

        checked = [
            (i, limit)
            for i, limit in checked
            if all(
                i >= len(values) or (value := default(values[i], limit[0])) is None or checked_value(value)
                for values in rows
            )
        ]
    elif not load:
        texts = _select_texts(source, stored_columns)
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
    stored_columns: StoredColumns,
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
        if is_checked(value, stored_columns):
            eq.set("expression", _check_value(value, size, dml_error(table, column)) or value)
        elif value is not eq.expression:
            eq.set("expression", value)
    return expression


def checked_outputs(select: exp.Select, width: int, stored_columns: StoredColumns) -> list[tuple[int, int, Expr]]:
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
            and is_checked(value.this, stored_columns)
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


def is_checked(value: Expr, stored_columns: StoredColumns) -> bool:
    """Whether a value is one whose length is checked: text Snowflake gives exactly as DuckDB does.

    That's only a string literal, NULL, a bind parameter (whose type the check also tests), or, aliased or not, a
    column declared as text of a stored table the same SELECT or UPDATE reads directly. Nothing else is: no
    function, operator or cast, nor a column read through a CTE, derived table or set operation.
    """
    if isinstance(value, exp.Alias):
        value = value.this
    if isinstance(value, exp.Literal):
        return value.is_string
    if isinstance(value, (exp.Null, exp.Placeholder)):
        return True
    return isinstance(value, exp.Column) and _is_stored_text_column(value, stored_columns)


def _is_stored_text_column(column: exp.Column, stored_columns: StoredColumns) -> bool:
    if any(column.args.get(arg) for arg in ("db", "catalog")) or not isinstance(column.this, exp.Identifier):
        return False
    if not (scope := column.find_ancestor(exp.Select, exp.Update)) or (tables := _direct_tables(scope)) is None:
        return False
    name = fold_ascii(column.name)
    if isinstance(scope, exp.Select) and not column.table:
        own = _projection_of(column, scope)
        if any(p is not own and isinstance(p, exp.Alias) and fold_ascii(p.alias) == name for p in scope.expressions):
            # it may be another select item's alias, which Snowflake reads in the same SELECT
            return False
    if column.table:
        candidates = [t for t in tables if fold_ascii(t.alias_or_name) == fold_ascii(column.table)]
        columns = _table_columns(candidates[0], scope, stored_columns) if len(candidates) == 1 else None
    elif len(tables) == 1:
        columns = _table_columns(tables[0], scope, stored_columns)
    else:
        # of several tables, only one that has the column by its exact name, where they're all stored ones
        every = [_table_columns(table, scope, stored_columns) for table in tables]
        having = [cols for cols in every if cols is not None and any(fold_ascii(n) == name for n, _ in cols)]
        if any(cols is None for cols in every) or len(having) != 1:
            return False
        columns = [(n, text) for n, text in having[0] if n == column.name]
    return columns is not None and any(fold_ascii(n) == name and text for n, text in columns)


def _table_columns(table: exp.Table, scope: Expr, stored_columns: StoredColumns) -> list[tuple[str, bool]] | None:
    """A stored table's columns, with whether each is text, for a table a statement reads directly."""
    if _cte_named(scope, table.name):
        return None
    if fold_ascii(table.name) == _MERGE_CANDIDATES and (merged := scope.root().args.get(MERGE_SOURCE)):
        # a MERGE's part reads its source's rows from the table it copied them to, as stored when that's a table
        source = sqlglot.parse_one(f"SELECT * FROM {merged}", read="snowflake").args["from_"].this
        if not (isinstance(source, exp.Table) and isinstance(source.this, exp.Identifier)):
            return None
        if any(v for arg, v in source.args.items() if arg not in DIRECT_TABLE_ARGS or arg == "joins"):
            return None
        if source.args.get("alias") and source.args["alias"].columns:
            return None
        table = source
    return stored_columns(table)


def _direct_tables(scope: exp.Select | exp.Update) -> list[exp.Table] | None:
    """The tables a SELECT or UPDATE reads directly, None when it reads anything else."""
    if any(scope.args.get(arg) for arg in ("laterals", "pivots")):
        return None
    nodes = [scope.this] if isinstance(scope, exp.Update) else []
    if from_ := scope.args.get("from_"):
        nodes.append(from_.this)
    nodes += [join.this for join in scope.args.get("joins") or []]
    tables: list[exp.Table] = []
    while nodes:
        node = nodes.pop(0)
        if not (
            isinstance(node, exp.Table)
            and isinstance(node.this, exp.Identifier)
            and not any(v for arg, v in node.args.items() if arg not in DIRECT_TABLE_ARGS)
            and not (node.args.get("alias") and node.args["alias"].columns)
        ):
            return None
        # a join can hang off a table, eg: in UPDATE ... FROM a JOIN b
        nodes += [join.this for join in node.args.get("joins") or []]
        tables.append(node)
    return tables


def _cte_named(node: Expr, name: str) -> bool:
    """Whether a CTE of the name is defined in the node or any around it."""
    return any(
        fold_ascii(cte.alias) == fold_ascii(name)
        for scope in [node, *_ancestors(node)]
        if isinstance(with_ := scope.args.get("with_"), exp.With)
        for cte in with_.expressions
    )


def _select_texts(query: Expr, stored_columns: StoredColumns) -> Callable[[int], bool]:
    """Whether an INSERT's single plain SELECT's item at each position is checked, see is_checked."""
    if isinstance(query, exp.Subquery) and not any(v for arg, v in query.args.items() if arg != "this"):
        query = query.this
    if not isinstance(query, exp.Select) or query.args.get("with_"):
        return lambda _: False
    projections = query.expressions
    if any(p.is_star for p in projections):
        # only a star alone, plain or qualified by the one table read directly, whose columns are its own in order
        tables = _direct_tables(query)
        star = projections[0]
        qualifier = star.table if isinstance(star, exp.Column) else None
        if isinstance(star, exp.Column) and not any(star.args.get(arg) for arg in ("db", "catalog")):
            star = star.this
        if not (
            len(projections) == 1
            and isinstance(star, exp.Star)
            and not any(star.args.values())
            and tables is not None
            and len(tables) == 1
            and (not qualifier or fold_ascii(qualifier) == fold_ascii(tables[0].alias_or_name))
            and not _cte_named(query, tables[0].name)
            and fold_ascii(tables[0].name) != _MERGE_CANDIDATES
            and (columns := stored_columns(tables[0])) is not None
        ):
            return lambda _: False
        return lambda i: i < len(columns) and columns[i][1]
    texts = [is_checked(p, stored_columns) for p in projections]
    return lambda i: i < len(texts) and texts[i]


def _projection_of(node: Expr, select: exp.Select) -> Expr | None:
    """The item of the SELECT's select list the node is in."""
    return next((p for p in select.expressions if node is p or p in _ancestors(node)), None)


def _ancestors(node: Expr) -> list[Expr]:
    parents: list[Expr] = []
    parent = node.parent
    while parent is not None:
        parents.append(parent)
        parent = parent.parent
    return parents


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


def cast_error(item: Expr) -> snowflake.connector.errors.ProgrammingError:
    """Snowflake's error for a SELECT item that's a sized cast of a string literal too long for it, see
    checked_outputs."""
    cast = item.this if isinstance(item, exp.Alias) else item
    assert isinstance(cast, exp.Cast) and isinstance(cast.this, exp.Literal) and cast.this.is_string
    return _snowflake_error(_DML_ERRNO, "", cast.this.this)


def settle_in_python(expression: Expr, params: object) -> None:
    """Settle an INSERT ... VALUES's checks without DuckDB, for a transaction the session has open, which a failed
    check would abort, where Snowflake fails only the statement.

    A string literal's, or a string bind parameter's, is decided here, raising Snowflake's error before anything
    runs. Any other check is dropped, so the value is written as DuckDB writes it, unchecked.
    """
    for check in [node for node in expression.walk() if _CHECK_META in node.meta]:
        size, errno, head, value = check.meta[_CHECK_META]
        if isinstance(value, exp.Literal) and value.is_string:
            text = value.this
        elif (
            isinstance(value, exp.Placeholder)
            and isinstance(params, list)
            and (placeholder := check.find(exp.Placeholder))
            and 0 <= (index := _placeholder_index(expression, placeholder)) < len(params)
            and isinstance(params[index], str)
        ):
            # the bind the placeholder takes, by its position among the statement's, which its check keeps
            text = params[index]
        else:
            text = None
        if text is not None and len(text) > size:
            raise _snowflake_error(errno, head, text)
        check.replace(value.copy())


def _placeholder_index(expression: Expr, target: exp.Placeholder) -> int:
    return next((i for i, p in enumerate(expression.find_all(exp.Placeholder, bfs=False)) if p is target), -1)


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
    check.meta[_CHECK_META] = (
        size,
        _LOAD_ERRNOS[load] if load else _DML_ERRNO,
        str(size) if load else error_prefix,
        value,
    )
    return check
