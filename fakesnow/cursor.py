# ruff: noqa: SLF001
from __future__ import annotations

import collections
import functools
import importlib
import os
import re
import sys
import uuid
from collections.abc import Callable, Generator, Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from string import Template
from types import TracebackType
from typing import TYPE_CHECKING, Any, Self, cast

import duckdb
import pyarrow  # needed by to_arrow_table()
import snowflake.connector.errors
from duckdb import DuckDBPyConnection, DuckDBPyRelation
from snowflake.connector.cursor import ResultMetadata
from snowflake.connector.result_batch import ResultBatch
from sqlglot import Expr, exp
from sqlglot.errors import ParseError
from sqlglot.optimizer.annotate_types import annotate_types
from sqlglot.optimizer.qualify import qualify
from sqlglot.optimizer.scope import Scope, build_scope
from sqlglot.schema import MappingSchema

import fakesnow.checks as checks
import fakesnow.expr as expr
import fakesnow.transforms as transforms
from fakesnow import logger
from fakesnow.catalog_store import ResolvedTable
from fakesnow.copy_into import copy_into
from fakesnow.dialect import FakesnowDuckDB, check_table_names, parse_one, syntax_error
from fakesnow.params import MutableParams
from fakesnow.rowtype import ColumnInfo, columns_as_rowtype, describe_as_result_metadata, rowtype_as_result_metadata
from fakesnow.transforms import stage, text_length
from fakesnow.transforms.merge import operations as merge_operations

if TYPE_CHECKING:
    # don't require pandas at import time
    import pandas as pd
    from snowflake.connector import SnowflakeConnection

    # avoid circular import
    from fakesnow.conn import FakeSnowflakeConnection


try:  # Connector 5.x
    _Converter = importlib.import_module("snowflake.connector._internal.binding_converters").ClientSideBindingConverter
except ModuleNotFoundError as e:  # Connector 4.x
    if e.name not in {"snowflake.connector._internal", "snowflake.connector._internal.binding_converters"}:
        raise
    _Converter = importlib.import_module("snowflake.connector.converter").SnowflakeConverter  # ty: ignore[missing-attribute]


SCHEMA_UNSET = "schema_unset"
SQL_SUCCESS = "SELECT 'Statement executed successfully.' as 'status'"
SQL_INSERTED_ROWS = Template("SELECT ${count} as 'number of rows inserted'")
SQL_UPDATED_ROWS = Template("SELECT ${count} as 'number of rows updated', 0 as 'number of multi-joined rows updated'")
SQL_DELETED_ROWS = Template("SELECT ${count} as 'number of rows deleted'")
SQL_COPY_ROWS = Template(
    "SELECT '${file}' as file, 'LOADED' as status, ${count} as rows_parsed, "
    "${count} as rows_loaded, 1 as error_limit, 0 as errors_seen, "
    "NULL as first_error, NULL as first_error_line, NULL as first_error_character, "
    "NULL as first_error_column_name"
)


def _status_sql(message: str) -> str:
    return f"SELECT {exp.Literal.string(message).sql(dialect='duckdb')} AS status"


# The result columns snowflake reports when asked to describe a statement without running it.
# The counts are placeholders, only the column names and types are used.
DESCRIBE_RESULT_SQL: dict[type[Expr], str] = {
    exp.Create: SQL_SUCCESS,
    exp.Drop: SQL_SUCCESS,
    exp.Alter: SQL_SUCCESS,
    exp.TruncateTable: SQL_SUCCESS,
    exp.Insert: SQL_INSERTED_ROWS.substitute(count=0),
    exp.Update: SQL_UPDATED_ROWS.substitute(count=0),
    exp.Delete: SQL_DELETED_ROWS.substitute(count=0),
}


@dataclass
class QueryResultMetadata:
    type_id: int
    batch_rowcount: int | None = None


@dataclass
class CachedQueryResult:
    table: pyarrow.Table
    rowcount: int
    columns: tuple[tuple[str, str], ...]
    transformed: Expr
    # Statement metadata is only populated for queries submitted to the HTTP server.
    metadata: QueryResultMetadata | None = None

    def rowtype(self) -> list[ColumnInfo]:
        return columns_as_rowtype(self.columns)


class FakeSnowflakeCursor:
    def __init__(
        self,
        conn: FakeSnowflakeConnection,
        duck_conn: DuckDBPyConnection,
        use_dict_result: bool = False,
    ) -> None:
        """Create a fake snowflake cursor backed by DuckDB.

        Args:
            conn (FakeSnowflakeConnection): Used to maintain current database and schema.
            duck_conn (DuckDBPyConnection): DuckDB connection.
            use_dict_result (bool, optional): If true rows are returned as dicts otherwise they
                are returned as tuples. Defaults to False.
        """
        self._conn = conn
        self._duck_conn = duck_conn
        self._use_dict_result = use_dict_result
        self._current_result: CachedQueryResult | None = None
        self._last_transformed = None
        self._sqlstate = None
        self._arraysize = 1
        self._arrow_table = None
        self._arrow_table_fetch_index = None
        self._rowcount = None
        self._sfqid = None
        self._converter = _Converter()
        self._prefetch_hook: Callable[[], None] | None = None
        # in the transaction _statement_transaction runs a statement in
        self._in_statement_transaction = False
        # whether the statement running is one of several a statement is split into, eg: MERGE's
        self._statement_split = False

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        pass

    @property
    def arraysize(self) -> int:
        return self._arraysize

    @arraysize.setter
    def arraysize(self, value: int) -> None:
        self._arraysize = value

    def close(self) -> bool:
        self._current_result = None
        self._last_transformed = None
        return True

    def describe(self, command: str, *args: Any, **kwargs: Any) -> list[ResultMetadata]:
        """Return the schema of the result without executing the query.

        Takes the same arguments as execute

        Returns:
            list[ResultMetadata]: _description_
        """

        describe = f"DESCRIBE {command}"
        self.execute(describe, *args, **kwargs)
        assert self._last_transformed
        return describe_as_result_metadata(self._describe_timestamp_ltz(self.fetchall(), self._last_transformed.this))

    @property
    def description(self) -> list[ResultMetadata] | None:
        if self._current_result is None:
            return None
        return rowtype_as_result_metadata(self._current_result.rowtype())

    def _describe_only(self, command: str) -> list | None:
        """Describe the result columns of command without executing it.

        Snowflake does this for describeOnly requests, which clients send before executing a
        prepared statement, eg: the JDBC driver before a batch insert.

        Returns None for statements we can only describe by running them.
        """

        expression = parse_one(command)

        if result_sql := DESCRIBE_RESULT_SQL.get(type(expression)):
            describe = result_sql
        elif isinstance(expression, exp.Merge):
            # a merge reports a count per operation it performs, so the columns depend on its
            # WHEN clauses. the counts are placeholders, only the names and types are used.
            counts = ", ".join(
                f"0 as 'number of rows {op}'" for op, indices in merge_operations(expression).items() if indices
            )
            describe = f"SELECT {counts}"
        elif isinstance(expression, exp.Select):
            # a describe request carries no bindings, so replace the placeholders with null to
            # make the statement runnable. it doesn't change the columns the query returns.
            describe = expression.transform(lambda e: exp.Null() if isinstance(e, exp.Placeholder) else e).sql(
                dialect="snowflake"
            )
        else:
            return None

        self.execute(f"DESCRIBE {describe}")
        assert self._last_transformed
        return self._describe_timestamp_ltz(self.fetchall(), self._last_transformed.this)

    def _describe_timestamp_ltz(self, describe_results: list, expression: Expr | None) -> list:
        """Describe the TIMESTAMPTZ columns that snowflake types as TIMESTAMP_LTZ.

        duckdb has one TIMESTAMPTZ type for snowflake's TIMESTAMP_LTZ and TIMESTAMP_TZ. So sqlglot types
        the query's columns, using the timestamp types recorded for the tables it reads.
        """

        tz_columns = [
            i for i, (_, column_type, *_) in enumerate(describe_results) if column_type == "TIMESTAMP WITH TIME ZONE"
        ]
        if not (tz_columns and isinstance(expression, exp.Query)) or _binds_columns_apart_from_position(expression):
            return describe_results

        try:
            # Only timestamp types matter; the remaining columns resolve names and expand stars.
            types = {"TIMESTAMP_LTZ": "TIMESTAMPLTZ", "TIMESTAMP_TZ": "TIMESTAMPTZ"}
            tables = list({table.name for table in expression.find_all(exp.Table)})
            column_types = self._conn.catalog.column_types(tables) if tables else []
            if not (any(data_type == "TIMESTAMP_LTZ" for *_, data_type in column_types) or _makes_ltz(expression)):
                # nothing the statement reads or computes is a TIMESTAMP_LTZ
                return describe_results
            if _too_large_to_infer(expression, column_types):
                return describe_results
            columns: dict = {}
            for catalog, db, table, column, data_type in column_types:
                columns.setdefault(catalog, {}).setdefault(db, {}).setdefault(table, {})[column] = types.get(
                    data_type or "", "UNKNOWN"
                )
            # Names from the catalog are already normalized; preserve quoted mixed-case identifiers.
            schema = MappingSchema(columns, dialect="snowflake", normalize=False)
            query = qualify(
                expression.copy(),
                schema=schema,
                # the catalog's names are as DuckDB stores them, so the session's are too; quoting keeps their spelling
                catalog=_quoted(self._conn._database),
                db=_quoted(self._conn._schema),
                dialect="snowflake",
                validate_qualify_columns=False,
                # the qualified query is only typed, never turned back into SQL
                quote_identifiers=False,
            )
            query = annotate_types(query, schema=schema, dialect="snowflake")
            # inference pairs duckdb's columns with the qualified selects by position, so only when they pair
            if (
                not isinstance(query, exp.Query)
                or _has_unexpanded_star(query)
                or not _pairs_with_columns(expression, query, describe_results)
                or not (root := build_scope(query))
            ):
                return describe_results

            inference = _LtzInference()
            ltz = [i in tz_columns and inference.select(root, i) for i in range(len(describe_results))]
            return [
                (name, "TIMESTAMP_LTZ", *rest) if ltz[i] else (name, column_type, *rest)
                for i, (name, column_type, *rest) in enumerate(describe_results)
            ]
        except Exception:
            # Type inference is best effort. SQLGlot can also raise non-SqlglotError exceptions
            # on unsupported expressions; never let optional metadata break a successful query.
            return describe_results

    def execute(
        self,
        command: str,
        params: Sequence[Any] | dict[Any, Any] | None = None,
        *args: Any,
        **kwargs: Any,
    ) -> FakeSnowflakeCursor:
        try:
            self._sqlstate = None
            self._prefetch_hook = None

            if os.environ.get("FAKESNOW_DEBUG") == "snowflake":
                p = params or kwargs.get("binding_params")
                print(f"{command};params={p}" if p else f"{command};", file=sys.stderr)

            command = self._inline_variables(command)
            if kwargs.get("binding_params"):
                # params have come via the server
                params = kwargs["binding_params"]
            else:
                command, params = self._rewrite_with_params(command, params)

            # convert tuple to mutable list
            if not isinstance(params, (list, dict)) and params is not None:
                params = list(params)

            if self._conn.nop_regexes and any(re.match(p, command, re.IGNORECASE) for p in self._conn.nop_regexes):
                transformed = transforms.SUCCESS_NOP
                self._execute(transformed, params)
                return self

            expression = parse_one(command)
            self.check_db_and_schema(expression)
            # Resolve IDENTIFIER() before exploding (eg: MERGE) so its text stays a name rather than SQL.
            expression = expression.transform(lambda e: transforms.identifier(e, params), copy=False)

            statements = self._transform_explode(expression)
            self._statement_split = len(statements) > 1
            # Snowflake writes all of a MERGE, INSERT OVERWRITE or COPY INTO, or nothing when it fails
            atomic = isinstance(expression, exp.Copy) or (
                len(statements) > 1 and isinstance(expression, (exp.Merge, exp.Insert))
            )
            purged: list[str] = []
            with self._statement_transaction(atomic):
                for statement in statements:
                    transformed = self._transform(statement, params)
                    # a statement split into several, eg: MERGE, keeps the placeholders in whichever
                    # part reads the source rows. duckdb rejects params for the parts without any.
                    self._execute(transformed, params if transformed.find(exp.Placeholder) else None, purged)
            # a COPY INTO with PURGE = TRUE keeps its files until it has loaded them all, and its transaction commits,
            # as Snowflake does
            self._conn._purges += purged
            if not self._conn._in_transaction:
                self._conn._transaction_ended(committed=True)

            if not kwargs.get("server") and (put_stage_data := transformed.args.get("put_stage_data")):
                self._put_file(put_stage_data)

            return self
        except snowflake.connector.errors.ProgrammingError as e:
            self._sqlstate = e.sqlstate
            raise e
        except duckdb.InvalidInputException as e:
            message = str(e)
            if "Values were not provided for the following parameters:" not in message:
                raise
            error = snowflake.connector.errors.ProgrammingError(msg=message, errno=2049, sqlstate="42601")
            self._sqlstate = error.sqlstate
            raise error from None
        except ParseError as e:
            error = syntax_error(e)
            self._sqlstate = error.sqlstate
            raise error from None
        except NotImplementedError as e:
            msg = f"{e} not implemented. Please raise an issue via https://github.com/tekumara/fakesnow/issues/new"
            raise snowflake.connector.errors.ProgrammingError(msg=msg, errno=9999, sqlstate="99999") from e

    def execute_async(
        self,
        command: str,
        params: Sequence[Any] | dict[Any, Any] | None = None,
        *args: Any,
        **kwargs: Any,
    ) -> FakeSnowflakeCursor:
        return self.execute(command, params, *args, **kwargs)

    def get_results_from_sfqid(self, sfqid: str) -> None:
        def prefetch() -> None:
            if not self._restore_result(sfqid):
                raise snowflake.connector.errors.DatabaseError(
                    "Cannot retrieve data on the status of this query. "
                    "No information returned from server for query '{}'"
                )
            self._prefetch_hook = None

        self._prefetch_hook = prefetch

    def _restore_result(self, sfqid: str) -> bool:
        if (result := self._conn.results_cache.get(sfqid)) is None:
            return False
        if result.transformed.args.get("put_stage_data"):
            raise snowflake.connector.errors.ProgrammingError(msg="Result not found", errno=612, sqlstate="02000")
        self._use_result(sfqid, result)
        return True

    def _use_result(self, sfqid: str, result: CachedQueryResult) -> None:
        self._current_result = result
        self._arrow_table = result.table
        self._rowcount = result.rowcount
        self._last_transformed = result.transformed
        self._sfqid = sfqid
        self._arrow_table_fetch_index = None

    def _store_result(self, result: CachedQueryResult, sfqid: str | None = None) -> None:
        sfqid = sfqid or str(uuid.uuid4())
        self._conn.results_cache[sfqid] = result
        self._use_result(sfqid, result)

    def _put_file(self, put_stage_data: stage.PutStage) -> None:
        _df = pyarrow.Table.from_pylist([stage.upload_file(put_stage_data)])
        relation = self._duck_conn.sql("select * from _df")
        assert relation is not None
        table, columns = _materialize_relation(relation)
        assert self._sfqid and self._last_transformed is not None
        self._store_result(CachedQueryResult(table, table.num_rows, columns, self._last_transformed), self._sfqid)

    def check_db_and_schema(self, expression: Expr) -> None:
        no_database, no_schema = checks.is_unqualified_table_expression(expression)

        if no_database and not self._conn.database_set:
            cmd = expr.key_command(expression)
            raise snowflake.connector.errors.ProgrammingError(
                msg=f"Cannot perform {cmd}. This session does not have a current database. Call 'USE DATABASE', or use a qualified name.",  # noqa: E501
                errno=90105,
                sqlstate="22000",
            )
        elif no_schema and not self._conn.schema_set:
            cmd = expr.key_command(expression)
            raise snowflake.connector.errors.ProgrammingError(
                msg=f"Cannot perform {cmd}. This session does not have a current schema. Call 'USE SCHEMA', or use a qualified name.",  # noqa: E501
                errno=90106,
                sqlstate="22000",
            )

    @contextmanager
    def _statement_transaction(self, atomic: bool) -> Generator[None]:
        """Run a statement's parts in a transaction of their own, outside one the session has open."""
        if not (atomic and self._conn._autocommit and not self._conn._in_transaction):
            yield
            return
        self._duck_conn.begin()
        self._in_statement_transaction = True
        try:
            yield
        except BaseException:
            self._duck_conn.rollback()
            raise
        finally:
            self._in_statement_transaction = False
        self._duck_conn.commit()

    def _transform(self, expression: Expr, params: MutableParams | None) -> Expr:
        return (
            expression.transform(transforms.upper_case_unquoted_identifiers, copy=False)
            .transform(transforms.alter_session, copy=False)
            .transform(transforms.update_variables, variables=self._conn.variables, copy=False)
            .transform(transforms.current_version, copy=False)
            .transform(transforms.current_database_schema, copy=False)
            .transform(transforms.set_schema, current_database=self._conn._database, copy=False)
            .transform(transforms.create_database, db_path=self._conn.db_path, copy=False)
            .transform(transforms.extract_comment_on_columns, copy=False)
            .transform(transforms.information_schema_fs, copy=False)
            .transform(transforms.information_schema_databases, current_schema=self._conn.schema, copy=False)
            .transform(transforms.drop_schema_cascade, copy=False)
            .transform(transforms.tag, copy=False)
            .transform(transforms.semi_structured_types, copy=False)
            .transform(transforms.try_parse_json, copy=False)
            .transform(transforms.split, copy=False)
            # NOTE: trim_cast_varchar must be before json_extract_cast_as_varchar
            .transform(transforms.trim_cast_varchar, copy=False)
            # indices_to_json_extract must be before regex_substr
            .transform(transforms.indices_to_json_extract, copy=False)
            .transform(transforms.json_extract_cast_as_varchar, copy=False)
            .transform(transforms.json_extract_cased_as_varchar, copy=False)
            .transform(transforms.json_extract_precedence, copy=False)
            .transform(transforms.flatten_value_cast_as_varchar, copy=False)
            .transform(transforms.flatten, copy=False)
            .transform(transforms.regex_replace, copy=False)
            .transform(transforms.regex_substr, copy=False)
            .transform(transforms.result_scan, copy=False)
            .transform(transforms.sequence_nextval, copy=False)
            .transform(transforms.values_columns, copy=False)
            .transform(transforms.to_date, copy=False)
            .transform(transforms.to_char_tz_offset, copy=False)
            .transform(transforms.timestamp_offsets, copy=False)
            .transform(transforms.to_decimal, copy=False)
            .transform(transforms.to_timestamp, copy=False)
            .transform(transforms.to_variant, copy=False)
            .transform(transforms.object_construct, copy=False)
            .transform(transforms.timestamp_ntz, copy=False)
            .transform(transforms.float_to_double, copy=False)
            .transform(transforms.integer_precision, copy=False)
            .transform(transforms.sample, copy=False)
            .transform(transforms.array_size, copy=False)
            .transform(transforms.random, copy=False)
            .transform(transforms.array_agg_within_group, copy=False)
            .transform(transforms.array_agg, copy=False)
            .transform(transforms.object_agg, copy=False)
            .transform(transforms.array_construct_etc, copy=False)
            .transform(transforms.array_flatten, copy=False)
            .transform(transforms.dateadd_date_cast, copy=False)
            .transform(transforms.date_trunc_date, copy=False)
            .transform(transforms.dateadd_string_literal_timestamp_cast, copy=False)
            .transform(transforms.datediff_string_literal_timestamp_cast, copy=False)
            .transform(transforms.show_databases, copy=False)
            .transform(transforms.show_functions, copy=False)
            .transform(transforms.show_procedures, copy=False)
            .transform(transforms.show_parameters, copy=False)
            .transform(transforms.show_warehouses, copy=False)
            .transform(lambda e: transforms.show_schemas(e, self._conn.database), copy=False)
            .transform(lambda e: transforms.show_tables_etc(e, self._conn.database, self._conn.schema), copy=False)
            .transform(lambda e: transforms.show_columns(e, self._conn.database, self._conn.schema), copy=False)
            .transform(lambda e: transforms.show_stages(e, self._conn.database, self._conn.schema), copy=False)
            .transform(lambda e: transforms.show_sequences(e, self._conn.database, self._conn.schema), copy=False)
            .transform(lambda e: transforms.show_indexes(e, self._conn.database, self._duck_conn), copy=False)
            # TODO collapse into a single show_keys function
            .transform(lambda e: transforms.show_keys(e, self._conn._database, kind="PRIMARY"), copy=False)
            .transform(lambda e: transforms.show_keys(e, self._conn._database, kind="UNIQUE"), copy=False)
            .transform(lambda e: transforms.show_keys(e, self._conn._database, kind="FOREIGN"), copy=False)
            .transform(transforms.show_users, copy=False)
            .transform(transforms.create_user, copy=False)
            .transform(transforms.haversine, copy=False)
            .transform(transforms.hex_string, copy=False)
            .transform(transforms.sha256, copy=False)
            .transform(transforms.create_clone, copy=False)
            .transform(transforms.alias_in_join, copy=False)
            .transform(transforms.alias_in_where, copy=False)
            .transform(transforms.alter_table_strip_cluster_by, copy=False)
            .transform(transforms.numeric_agg_implicit_cast, copy=False)
            .transform(lambda e: transforms.create_stage(e, self._conn.database, self._conn.schema), copy=False)
            .transform(lambda e: transforms.create_file_format(e, self._conn.database, self._conn.schema), copy=False)
            .transform(
                lambda e: transforms.list_stage(e, self._conn.database, self._conn.schema, self._conn.table_stages),
                copy=False,
            )
            .transform(
                lambda e: transforms.put_stage(
                    e, self._conn.database, self._conn.schema, params, self._conn.table_stages
                ),
                copy=False,
            )
        )

    def _check_text_lengths(
        self, expression: Expr, target: ResolvedTable | None, written: list[str] | None, params: MutableParams | None
    ) -> tuple[Expr, list[str] | None]:
        """Check the strings a statement writes to text columns with a length, or casts to a text type with one.

        Returns the statement to run, and for a query checked from outside, the names of its result columns. A query's
        own SQL is never changed: a check of its result columns wraps it, see text_length.wrap_checks.
        """
        if isinstance(expression, exp.Describe) or (
            isinstance(expression, exp.Create) and str(expression.kind).upper() == "VIEW"
        ):
            # a DESCRIBE reads no values, and a view keeps the definition it was created with
            return expression, None

        tables: dict[str, list[tuple[str, bool]] | None] = {}

        def stored(table: exp.Table) -> list[tuple[str, bool]] | None:
            # a stored table's columns, and which are text, looked up once for each table the statement names
            if (key := table.sql(dialect="duckdb")) not in tables:
                tables[key] = self._conn.catalog.stored_columns(table, self._conn._database, self._conn._logical_schema)
            return tables[key]

        # A failed check aborts DuckDB's transaction, so in one the session has open, where Snowflake fails only the
        # statement and the transaction goes on, only what Python can decide is checked, see python_check: a
        # single INSERT ... VALUES's string literals and binds, and a SELECT of constants' sized casts.
        in_transaction = self._conn._in_transaction or (
            not self._conn._autocommit and isinstance(expression, (exp.Insert, exp.Update, exp.Delete, exp.Merge))
        )
        if in_transaction and (
            self._statement_split
            or isinstance(expression, exp.Update)
            or (isinstance(expression, exp.Insert) and not isinstance(expression.expression, exp.Values))
        ):
            return expression, None

        if written and target is not None and isinstance(expression, (exp.Insert, exp.Update)):
            catalog = self._conn.catalog
            # a transaction's view may be older than another connection's change, so what it reads isn't kept
            cache = not (self._conn._in_transaction or self._in_statement_transaction)
            if lengths := catalog.text_lengths(target, cache=cache):
                table = text_length.table_name(written)
                columns = functools.cache(lambda: catalog.column_defaults(target))
                if isinstance(expression, exp.Insert):
                    # VALUES's checked values are string literals and binds, which Python decides as DuckDB would,
                    # but quicker, and without aborting a transaction
                    decide = (
                        text_length.python_check(expression, params)
                        if isinstance(expression.expression, exp.Values)
                        else None
                    )
                    text_length.check_insert(expression, table, lengths, columns, stored, decide=decide)
                else:
                    text_length.check_update(expression, table, lengths, columns, stored)

        if (
            written
            and isinstance(expression, exp.Create)
            and str(expression.kind).upper() == "TABLE"
            and not expression.args.get("merge_internal")
        ):
            query = expression.expression
            select = query.unnest() if isinstance(query, exp.Subquery) else query
            if not (
                isinstance(select, exp.Select)
                # Snowflake reports a cast as a failed write only where it's evaluated as the row is written, not,
                # eg: as rows are grouped, filtered or windowed, which isn't modelled, so isn't checked
                and not any(value for arg, value in select.args.items() if arg not in ("expressions", "from_"))
                and not any(item.find(exp.Window) for item in select.expressions)
                and text_length.checked_outputs(select, 0, stored)
            ):
                return expression, None
            # Snowflake names the new table qualified with the current database and schema
            database, schema = self._conn.database, self._conn.schema
            parts = [*([database] if len(written) < 3 and database else []), *written]
            if len(written) < 2 and schema:
                parts.insert(-1, schema)
            table = text_length.table_name(parts)
            if names := self._result_names(select, params):
                # only an aliased column, named as Snowflake names it in the error
                checks = {
                    position: (size, text_length.dml_error(table, item.alias))
                    for position, size, item in text_length.checked_outputs(select, len(names), stored)
                    if isinstance(item, exp.Alias)
                }
                if checks:
                    # the new table's columns keep the query's names
                    expression.set("expression", text_length.wrap_checks(select, len(names), checks, names))
            return expression, None

        if not (isinstance(expression, exp.Select) and (outputs := text_length.checked_outputs(expression, 0, stored))):
            # only a query's own result columns that are sized casts are checked
            return expression, None
        if in_transaction:
            if not any(value for arg, value in expression.args.items() if arg != "expressions"):
                # a SELECT of constants, which makes one row, so evaluates each cast once: the first too long fails
                raise text_length.cast_error(outputs[0][2])
            return expression, None
        if not (names := self._result_names(expression, params)):
            return expression, None
        checks = {
            position: (size, "") for position, size, _ in text_length.checked_outputs(expression, len(names), stored)
        }
        # the query is checked from outside, unchanged, and its result takes the names it has
        return text_length.wrap_checks(expression, len(names), checks), names

    def _result_names(self, expression: exp.Query, params: MutableParams | None) -> list[str] | None:
        """The names DuckDB gives a query's columns, from DESCRIBE, which binds it without running it."""
        try:
            rows = self._duck_conn.execute(f"DESCRIBE {expression.sql(dialect=FakesnowDuckDB)}", params).fetchall()
        except duckdb.Error:
            # running it raises the same error
            return None
        return [row[0] for row in rows]

    def _transform_explode(self, expression: Expr) -> list[Expr]:
        # Applies transformations that require splitting the expression into multiple expressions
        # Split transforms have limited support at the moment.

        auto_seq_result = transforms.create_table_autoincrement(expression)
        if len(auto_seq_result) > 1:
            return auto_seq_result

        merge_result = transforms.merge(expression)
        if len(merge_result) > 1:
            return merge_result

        alter_result = transforms.alter_table_add_multiple_columns(expression)
        if len(alter_result) > 1:
            return alter_result

        overwrite_result = transforms.insert_overwrite(expression)
        if len(overwrite_result) > 1:
            return overwrite_result

        # Return original expression if no transform applied
        return [expression]

    def _execute(self, transformed: Expr, params: MutableParams | None = None, purged: list[str] | None = None) -> None:
        self._current_result = None
        self._arrow_table = None
        self._arrow_table_fetch_index = None
        self._rowcount = None
        self._sfqid = None

        cmd = expr.key_command(transformed)

        if (
            cmd == "CREATE"
            and isinstance(transformed, exp.Command)
            and re.search(r"\bMACRO\b", transformed.expression, re.IGNORECASE)
        ):
            # Snowflake has no CREATE MACRO statement, so it fails as a syntax error rather than
            # silently creating a DuckDB macro as a side effect.
            raise snowflake.connector.errors.ProgrammingError(
                msg="SQL compilation error:\nsyntax error line 1 at position 0 unexpected 'AS'.",
                errno=1003,
                sqlstate="42000",
            )

        if sfqid := transformed.args.get("result_scan_sfqid"):
            if (source := self._conn.results_cache.get(sfqid)) is None:
                raise snowflake.connector.errors.ProgrammingError(
                    msg=f"Statement {sfqid} not found", errno=709, sqlstate="02000"
                )
            if source.transformed.args.get("put_stage_data"):
                # PUT's result is produced by the client, not stored as a SQL result.
                raise snowflake.connector.errors.ProgrammingError(
                    msg=f"Result for query {sfqid} has expired", errno=710, sqlstate="02000"
                )
            # RESULT_SCAN is a new SELECT, not a restoration of the original statement.
            self._store_result(CachedQueryResult(source.table, source.table.num_rows, source.columns, transformed))
            return

        # The session catalog renames temporary tables, so DuckDB never sees a name like GROUP to reject it.
        check_table_names(transformed)

        # Snowflake implicitly commits any active transaction before executing DDL statements,
        # whether the transaction started implicitly (autocommit=False) or via explicit BEGIN.
        # Commit before temporary-table preparation so catalog lookups do not run inside an
        # aborted transaction and temp catalog DDL is never rolled back.
        # see https://docs.snowflake.com/en/sql-reference/transactions#ddl
        # and https://docs.snowflake.com/en/sql-reference/sql-ddl-summary
        is_ddl = (
            (
                isinstance(transformed, (exp.Alter, exp.Comment, exp.Create, exp.Drop, exp.TruncateTable))
                and not transformed.args.get("merge_internal")
            )
            or bool(transformed.args.get("create_stage_name"))
            or bool(transformed.args.get("col_comments"))
        )
        if is_ddl and (self._conn._in_transaction or not self._conn._autocommit):
            self._conn._commit_transaction()

        # a COMMIT of a transaction a runtime error aborted rolls it back
        commits = isinstance(transformed, exp.Commit) and self._conn._commits()
        # as written, before binding renames a temporary table
        written = _written_target(transformed)
        bound = self._conn.catalog.prepare(transformed, self._conn._database, self._conn._logical_schema)
        try:
            # CREATE TABLE ... AS SELECT * runs DuckDB's DESCRIBE on the query
            transformed = bound.expression.transform(
                lambda e: transforms.create_table_as(e, self._duck_conn), copy=False
            )
        except duckdb.ParserException as e:
            raise snowflake.connector.errors.ProgrammingError(
                msg=expr.decode_ident(e.args[0]), errno=1003, sqlstate="42000"
            ) from e
        except duckdb.CatalogException as e:
            msg = expr.decode_ident(cast(str, e.args[0]).split("\n")[0])
            raise snowflake.connector.errors.ProgrammingError(msg=msg, errno=2003, sqlstate="42S02") from e
        cmd = expr.key_command(transformed)
        checked, names = self._check_text_lengths(transformed, bound.target, written, params)

        sql = checked.sql(dialect=FakesnowDuckDB)

        if not sql:
            raise NotImplementedError(transformed.sql(dialect="snowflake"))

        if transformed.find(exp.Select) and (seed := transformed.args.get("seed")):
            sql = f"SELECT setseed({seed}); {sql}"

        result_sql = None

        if (
            not self._conn._autocommit
            # Start implicit transaction for DML (INSERT, UPDATE, DELETE, MERGE, COPY)
            # see https://docs.snowflake.com/en/sql-reference/transactions#autocommit
            # don't treat CREATE STAGE or CREATE FILE FORMAT as DML statements (they're transformed to INSERTs)
            and isinstance(transformed, (exp.Insert, exp.Update, exp.Delete, exp.Merge, exp.Copy))
            and not transformed.args.get("create_stage_name")
            and not transformed.args.get("create_file_format_name")
            and not self._conn._in_transaction
        ):
            self._duck_conn.begin()
            self._conn._in_transaction = True

        affected_count = None
        result: pyarrow.Table | None = None
        columns: tuple[tuple[str, str], ...] | None = None
        try:
            if isinstance(transformed, exp.Copy):
                assert bound.target is not None
                sql = copy_into(
                    self._duck_conn,
                    self._conn._database,
                    self._conn._logical_schema,
                    transformed,
                    self._conn.table_stages,
                    self._conn.catalog,
                    bound.target,
                    params,
                    purged,
                    # a failed check would abort the transaction the session has open, see _check_text_lengths
                    check_lengths=not self._conn._in_transaction,
                )
                relation = self._duck_conn.sql(sql)
                assert relation is not None
                result, columns = _materialize_relation(relation)
            elif transformed.args.get("create_file_format_name"):
                # File formats persist without committing the caller's DML. A separate DuckDB
                # cursor uses an independent transaction, avoiding cross-database writes too.
                logger.log_sql(sql, params)
                with self._duck_conn.cursor() as metadata_conn:
                    (affected_count,) = metadata_conn.execute(sql, params).fetchall()[0]
            else:
                logger.log_sql(sql, params)
                # a relation returns arrow without the extra copy made by the DB-API result
                relation = self._duck_conn.sql(sql, params=params)
                if relation is not None:
                    result, columns = _materialize_relation(relation)
                    if names and len(names) == len(columns):
                        # the names of the query the checks wrap
                        decoded = [expr.decode_ident(name) for name in names]
                        result = result.rename_columns(decoded)
                        columns = tuple((name, type_) for name, (_, type_) in zip(decoded, columns, strict=True))
        except duckdb.BinderException as e:
            msg = expr.decode_ident(e.args[0])
            if "Duplicate struct entry name" in msg or "Duplicate named argument" in msg:
                errno, sqlstate = 100103, "22000"
            elif "duplicate alias" in msg:
                errno, sqlstate = 2027, "42601"
            elif (
                ("Referenced column" in msg and "not found" in msg)
                or "does not have a column with name" in msg
                or "Referenced update column" in msg
            ):
                errno, sqlstate = 904, "42000"
            elif "Referenced table" in msg and "not found" in msg:
                has_qualified_star = any(
                    isinstance(c.this, exp.Star) and c.table for c in transformed.find_all(exp.Column)
                )
                errno, sqlstate = (2001, "02000") if has_qualified_star else (904, "42000")
            elif "does not exist on left side of join" in msg or "does not exist on right side of join" in msg:
                errno, sqlstate = 2004, "42601"
            else:
                errno, sqlstate = 2043, "02000"
            raise snowflake.connector.errors.ProgrammingError(msg=msg, errno=errno, sqlstate=sqlstate) from e
        except duckdb.ResourceInUseException as e:
            # DuckDB reports a duplicate CREATE DATABASE as an attach conflict.
            raise snowflake.connector.errors.ProgrammingError(
                msg=expr.decode_ident(e.args[0]), errno=2002, sqlstate="42710"
            ) from e
        except duckdb.CatalogException as e:
            # minimal processing to make it look like a snowflake exception, message content may differ
            msg = expr.decode_ident(cast(str, e.args[0]).split("\n")[0])
            if msg.endswith("already exists!"):
                # eg: renaming a table to the name of another. Matching the end of the message
                # keeps a missing object whose name contains "already exists" at 002003.
                errno, sqlstate = 2002, "42710"
            elif transformed.args.get("set_schema") or transformed.args.get("set_database"):
                errno, sqlstate = 2043, "02000"
            else:
                errno, sqlstate = 2003, "42S02"
            raise snowflake.connector.errors.ProgrammingError(msg=msg, errno=errno, sqlstate=sqlstate) from e
        except duckdb.TransactionException as e:
            if "cannot rollback - no transaction is active" in str(
                e
            ) or "cannot commit - no transaction is active" in str(e):
                # snowflake doesn't error on rollback or commit outside a tx
                result_sql = SQL_SUCCESS
            else:
                if isinstance(transformed, exp.Commit):
                    # eg: a conflict found as it commits, which rolls the transaction back
                    self._conn._in_transaction = False
                    self._conn._transaction_ended(committed=False)
                raise e
        except duckdb.ConnectionException as e:
            raise snowflake.connector.errors.DatabaseError(msg=e.args[0], errno=250002, sqlstate="08003") from e
        except duckdb.ParserException as e:
            raise snowflake.connector.errors.ProgrammingError(msg=e.args[0], errno=1003, sqlstate="42000") from e
        except duckdb.InvalidInputException as e:
            if error := text_length.error(e):
                raise error from None
            raise
        except duckdb.ConversionException as e:
            # a value that can't be cast, eg: a time zone name snowflake wouldn't accept either.
            # snowflake reports this as an error rather than failing, message content may differ.
            msg = cast(str, e.args[0]).split("\n")[0]
            raise snowflake.connector.errors.ProgrammingError(msg=msg, errno=100035, sqlstate="22007") from e
        except duckdb.ConstraintException as e:
            # message content may differ from Snowflake
            msg = expr.decode_ident(cast(str, e.args[0]).split("\n")[0])
            if "NOT NULL constraint failed" in msg:
                # the connector raises IntegrityError for this vendor code, see VENDOR_CODE_TO_EXCEPTION
                raise snowflake.connector.errors.IntegrityError(msg=msg, errno=100072, sqlstate="22000") from e
            if "violates primary key constraint" in msg:
                errno = 200001
            elif "violates unique constraint" in msg:
                errno = 200006
            else:
                errno = 100000
            raise snowflake.connector.errors.ProgrammingError(msg=msg, errno=errno, sqlstate="22000") from e

        if isinstance(transformed, exp.Transaction):
            self._conn._in_transaction = True
        elif isinstance(transformed, (exp.Commit, exp.Rollback)):
            self._conn._in_transaction = False
            self._conn._transaction_ended(committed=commits)

        bound.commit(in_transaction=self._conn._in_transaction)

        if set_database := transformed.args.get("set_database"):
            self._conn._database = set_database
            self._conn.database_set = True
            if not transformed.args.get("set_schema"):
                self._conn._reset_schema()
            result_sql = SQL_SUCCESS

        if set_schema := transformed.args.get("set_schema"):
            self._conn._schema = set_schema
            self._conn.schema_set = True
            result_sql = SQL_SUCCESS

        elif (set_autocommit := transformed.args.get("set_autocommit")) is not None:
            self._conn.autocommit(set_autocommit)

        elif create_db_name := transformed.args.get("create_db_name"):
            self._conn._init_database(create_db_name)
            result_sql = _status_sql(f"Database {expr.decode_ident(create_db_name)} successfully created.")

        elif stage_name := transformed.args.get("create_stage_name"):
            affected_count = _affected_count(result)
            if affected_count > 0:
                result_sql = _status_sql(f"Stage area {stage_name} successfully created.")
            elif transformed.args.get("create_stage_if_not_exists"):
                result_sql = _status_sql(f"{stage_name} already exists, statement succeeded.")
            else:
                raise snowflake.connector.errors.ProgrammingError(
                    msg=f"SQL compilation error:\nObject '{stage_name}' already exists.",
                    errno=2002,
                    sqlstate="42710",
                )

        elif format_name := transformed.args.get("create_file_format_name"):
            assert affected_count is not None
            if affected_count > 0:
                result_sql = _status_sql(f"File format {format_name} successfully created.")
            elif transformed.args.get("create_file_format_if_not_exists"):
                result_sql = _status_sql(f"{format_name} already exists, statement succeeded.")
            else:
                raise snowflake.connector.errors.ProgrammingError(
                    msg=f"SQL compilation error:\nObject '{format_name}' already exists.",
                    errno=2002,
                    sqlstate="42710",
                )

        elif transformed.args.get("list_stage_name") or transformed.args.get("put_stage_data"):
            result_sql = stage.complete_stage_lookup(transformed, _first_row(result))

        elif cmd == "INSERT":
            affected_count = _affected_count(result)
            result_sql = SQL_INSERTED_ROWS.substitute(count=affected_count)

        elif cmd == "UPDATE":
            affected_count = _affected_count(result)
            result_sql = SQL_UPDATED_ROWS.substitute(count=affected_count)

        elif cmd == "DELETE":
            affected_count = _affected_count(result)
            result_sql = SQL_DELETED_ROWS.substitute(count=affected_count)

        elif cmd in {"TRUNCATETABLE", "COMMIT", "ROLLBACK", "TRANSACTION"}:
            result_sql = SQL_SUCCESS

        elif cmd in {"DESCRIBE TABLE", "DESCRIBE VIEW"}:
            # DESCRIBE TABLE/VIEW has already been run above to detect and error if the table exists
            # We now rerun DESCRIBE TABLE/VIEW but transformed with columns to match Snowflake
            result_sql = self._conn.catalog.describe_sql(bound, self._conn._database, self._conn._logical_schema)

        elif eid := transformed.find(exp.Identifier, bfs=False):
            raw_ident = bound.target.table if bound.target is not None else eid.name
            ident = expr.decode_ident(raw_ident)
            if cmd == "CREATE SCHEMA" and ident:
                table = transformed.find(exp.Table)
                assert table and table.db
                database = table.catalog or self._conn._database
                assert database
                schema = table.db
                self._duck_conn.execute(f"SET schema='{database}.{schema}'")
                self._conn._database = database
                self._conn.database_set = True
                self._conn._schema = schema
                self._conn.schema_set = True
                result_sql = _status_sql(f"Schema {ident} successfully created.")

            elif cmd == "CREATE SEQUENCE" and ident:
                result_sql = _status_sql(f"Sequence {ident} successfully created.")

            elif cmd == "CREATE TABLE" and ident:
                result_sql = _status_sql(f"Table {ident} successfully created.")

            elif cmd.startswith("ALTER") and ident:
                result_sql = SQL_SUCCESS

            elif cmd == "CREATE VIEW" and ident:
                result_sql = _status_sql(f"View {ident} successfully created.")

            elif cmd.startswith("DROP") and ident:
                result_sql = _status_sql(f"{ident} successfully dropped.")

                # if dropping the current database/schema then reset conn metadata
                if cmd == "DROP DATABASE" and raw_ident == self._conn._database:
                    self._conn._database = None
                    self._conn._schema = None
                    self._conn.database_set = False
                    self._conn.schema_set = False

                elif cmd == "DROP SCHEMA" and self._conn.schema_set:
                    table = transformed.find(exp.Table)
                    assert table and table.db
                    if (
                        table.catalog or self._conn._database
                    ) == self._conn._database and table.db == self._conn._logical_schema:
                        self._conn._reset_schema()
        elif (
            cmd == "CREATE"
            and isinstance(transformed, exp.Command)
            and isinstance(transformed.expression, str)
            and transformed.expression.upper().startswith(" SECRET")
        ):
            match = re.search(r"SECRET\s+(\w+)\s*\(", transformed.expression, re.IGNORECASE)
            secret_name = match[1].upper() if match else "UNKNOWN"
            result_sql = _status_sql(f"Secret {secret_name} successfully created.")

        if result_sql:
            logger.log_sql(result_sql)
            relation = self._duck_conn.sql(result_sql)
            assert relation is not None
            result, columns = _materialize_relation(relation)

        assert result is not None and columns is not None
        if transformed.args.get("merge_counts"):
            # a merge returns a count per operation, but snowflake reports their total as the
            # rows affected, not the single row those counts are in
            affected_count = int(sum(c[0].as_py() for c in result.columns))
        rowcount = affected_count if affected_count is not None else result.num_rows
        columns = tuple(self._describe_timestamp_ltz(list(columns), transformed))
        self._store_result(CachedQueryResult(result, rowcount, columns, transformed))

    def _try_batch_insert(self, command: str, seqparams: Sequence[Any], **kwargs: Any) -> bool:
        """Fast-path simple parameterized INSERT ... VALUES (?, ...) batches via Arrow."""
        if (
            not isinstance(seqparams, Sequence)
            or len(seqparams) <= 1
            or self._conn.nop_regexes
            or (not kwargs.get("server") and self._conn._paramstyle != "qmark")
        ):
            return False

        try:
            expression = parse_one(command)
        except snowflake.connector.errors.ProgrammingError:
            return False

        if not (
            isinstance(expression, exp.Insert)
            and isinstance(expression.expression, exp.Values)
            and len(expression.expression.expressions) == 1
            and isinstance(row_tuple := expression.expression.expressions[0], exp.Tuple)
            and (num_cols := len(row_tuple.expressions))
            and all(isinstance(e, exp.Placeholder) and e.this is None for e in row_tuple.expressions)
            and sum(1 for _ in expression.find_all(exp.Placeholder)) == num_cols
        ):
            return False

        if any(not isinstance(row, (tuple, list)) or len(row) != num_cols for row in seqparams):
            return False

        try:
            columns = [pyarrow.array([row[i] for row in seqparams]) for i in range(num_cols)]
        except (pyarrow.ArrowException, OverflowError, TypeError, ValueError):
            return False
        if any(pyarrow.types.is_nested(c.type) or pyarrow.types.is_decimal256(c.type) for c in columns):
            return False

        batch_name = f"_FS_BATCH_{uuid.uuid4().hex.upper()}"
        expression.set("expression", exp.select(exp.Star()).from_(exp.table_(batch_name, db="main", catalog="temp")))

        self._duck_conn.register(
            batch_name, pyarrow.Table.from_arrays(columns, names=[f"_c{i}" for i in range(num_cols)])
        )
        try:
            self.execute(expression.sql(dialect="snowflake"), **kwargs)
        finally:
            self._duck_conn.unregister(batch_name)
        return True

    def executemany(
        self,
        command: str,
        seqparams: Sequence[Any] | dict[str, Any],
        **kwargs: Any,
    ) -> FakeSnowflakeCursor:
        if isinstance(seqparams, dict):
            # see https://docs.snowflake.com/en/developer-guide/python-connector/python-connector-api
            raise NotImplementedError("executemany dict params")

        if self._try_batch_insert(command, seqparams, **kwargs):
            return self

        # Snowflake combines INSERT bindings into one statement. Other embedded DML runs
        # separately: rowcount is the total, but the query ID belongs to the last execution.
        batch_counts: list[int] | None = None
        affected_count: int | None = None
        for p in seqparams:
            if kwargs.get("server"):
                self.execute(command, binding_params=p, **kwargs)
            else:
                self.execute(command, p, **kwargs)

            transformed = self._last_transformed
            if (
                transformed
                and (
                    isinstance(transformed, (exp.Insert, exp.Update, exp.Delete, exp.Merge, exp.MultitableInserts))
                    or transformed.args.get("merge_counts")
                )
                and not transformed.args.get("create_stage_name")
                and not transformed.args.get("create_file_format_name")
            ):
                assert self._current_result is not None
                affected_count = (affected_count or 0) + self._current_result.rowcount
                if kwargs.get("server") or isinstance(transformed, (exp.Insert, exp.MultitableInserts)):
                    counts = [int(column[0].as_py()) for column in self._current_result.table.columns]
                    batch_counts = (
                        counts
                        if batch_counts is None
                        else [total + count for total, count in zip(batch_counts, counts, strict=True)]
                    )

        if batch_counts is not None:
            assert self._current_result is not None and self._sfqid and affected_count is not None
            result = self._current_result
            table = pyarrow.Table.from_arrays(
                [
                    pyarrow.array([count], type=column.type)
                    for count, column in zip(batch_counts, result.table.columns, strict=True)
                ],
                schema=result.table.schema,
            )
            self._store_result(
                CachedQueryResult(table, affected_count, result.columns, result.transformed), self._sfqid
            )
        elif affected_count is not None:
            self._rowcount = affected_count

        return self

    def fetchall(self) -> list[tuple] | list[dict]:
        if self._prefetch_hook is not None:
            self._prefetch_hook()
        if self._arrow_table is None:
            # mimic snowflake python connector error type
            raise TypeError("No open result set")
        return self.fetchmany(self._arrow_table.num_rows)

    def fetch_pandas_all(self, **kwargs: dict[str, Any]) -> pd.DataFrame:
        if self._prefetch_hook is not None:
            self._prefetch_hook()
        if self._arrow_table is None:
            # mimic snowflake python connector error type
            raise snowflake.connector.NotSupportedError("No open result set")
        return self._arrow_table.to_pandas()

    def fetchone(self) -> dict | tuple | None:
        result = self.fetchmany(1)
        return result[0] if result else None

    def fetchmany(self, size: int | None = None) -> list[tuple] | list[dict]:
        # https://peps.python.org/pep-0249/#fetchmany
        size = size or self._arraysize

        if self._prefetch_hook is not None:
            self._prefetch_hook()
        if self._arrow_table is None:
            # mimic snowflake python connector error type
            raise TypeError("No open result set")
        tslice = self._arrow_table.slice(offset=self._arrow_table_fetch_index or 0, length=size)

        if self._arrow_table_fetch_index is None:
            self._arrow_table_fetch_index = size
        else:
            self._arrow_table_fetch_index += size

        return tslice.to_pylist() if self._use_dict_result else list(_iter_arrow_tuples(tslice))

    def get_result_batches(self) -> list[ResultBatch] | None:
        if self._arrow_table is None:
            return None
        return [FakeResultBatch(self._use_dict_result, b) for b in self._arrow_table.to_batches(max_chunksize=1000)]

    @property
    def rowcount(self) -> int | None:
        return self._rowcount

    @property
    def sfqid(self) -> str | None:
        return self._sfqid

    @property
    def sqlstate(self) -> str | None:
        return self._sqlstate

    def _rewrite_with_params(
        self,
        command: str,
        params: Sequence[Any] | dict[Any, Any] | None = None,
    ) -> tuple[str, Sequence[Any] | dict[Any, Any] | None]:
        if params and self._conn._paramstyle in ("pyformat", "format"):
            # handle client-side in the same manner as the snowflake python connector

            def convert(param: Any) -> Any:  # noqa: ANN401
                return self._converter.quote(self._converter.escape(self._converter.to_snowflake(param)))

            if isinstance(params, dict):
                params = {k: convert(v) for k, v in params.items()}
            else:
                params = tuple(convert(v) for v in params)

            return command % params, None

        return command, params

    def _inline_variables(self, sql: str) -> str:
        return self._conn.variables.inline_variables(sql)


class FakeResultBatch(ResultBatch):
    def __init__(self, use_dict_result: bool, batch: pyarrow.RecordBatch):
        self._use_dict_result = use_dict_result
        self._batch = batch

    def create_iter(
        self, *args: Any, **kwargs: Any
    ) -> Iterator[dict | Exception] | Iterator[tuple | Exception] | Iterator[pyarrow.Table] | Iterator[pd.DataFrame]:
        if self._use_dict_result:
            return iter(self._batch.to_pylist())

        return _iter_arrow_tuples(self._batch)

    @property
    def rowcount(self) -> int:
        return self._batch.num_rows

    def to_pandas(self, *args: Any, **kwargs: Any) -> pd.DataFrame:
        return self._batch.to_pandas()

    def to_arrow(self, *args: Any, **kwargs: Any) -> pyarrow.Table:
        raise NotImplementedError()

    def populate_data(self, connection: SnowflakeConnection | None = None, **kwargs: Any) -> Self:
        raise NotImplementedError()


def _written_target(expression: Expr) -> list[str] | None:
    """The name of the table a statement writes, as written."""
    if not isinstance(expression, (exp.Insert, exp.Update, exp.Create)):
        return None
    table = expression.this.this if isinstance(expression.this, exp.Schema) else expression.this
    return [part.name for part in table.parts] if isinstance(table, exp.Table) else None


class _UnsureError(Exception):
    pass


class _LtzInference:
    """Which of a query's annotated columns are certainly TIMESTAMP_LTZ, see is_ltz.

    Each derived table, CTE or set operation's column is worked out once per statement, and only when a column that's
    asked about reads it. A source too deep or a query too large to check is not inferred.
    """

    MAX_DEPTH = 32
    MAX_STEPS = 100_000

    def __init__(self) -> None:
        self._memo: dict[tuple[int, int], bool] = {}
        self._positions: dict[int, dict[str, int | None]] = {}
        self._steps = 0

    def _step(self, count: int = 1) -> None:
        self._steps += count
        if self._steps > self.MAX_STEPS:
            raise _UnsureError

    def _position(self, scope: Scope, name: str) -> int | None:
        """The position of a query's column of that name, None when it has none or several."""
        if (positions := self._positions.get(id(scope))) is None:
            names = scope.expression.named_selects if isinstance(scope.expression, exp.Query) else []
            self._step(len(names))
            positions = {}
            for i, n in enumerate(names):
                positions[n] = None if n in positions else i
            self._positions[id(scope)] = positions
        self._step()
        return positions.get(name)

    def select(self, scope: Scope, index: int, depth: int = 0) -> bool:
        """Whether the query's column at index is certainly a TIMESTAMP_LTZ, False when that's too costly to say."""
        try:
            return self._select(scope, index, depth)
        except _UnsureError:
            return False

    def _select(self, scope: Scope, index: int, depth: int) -> bool:
        key = (id(scope), index)
        if key not in self._memo:
            if depth > self.MAX_DEPTH:
                raise _UnsureError
            if isinstance(scope.expression, exp.SetOperation):
                # a set operation's column is its branches' columns at the same position
                left, right = scope.set_operation_scopes
                ltz = self._select(left, index, depth + 1) and self._select(right, index, depth + 1)
            else:
                query = scope.expression
                selects = query.selects if isinstance(query, exp.Query) else []
                ltz = index < len(selects) and self._is_ltz(selects[index], scope, depth)
            self._memo[key] = ltz
        return self._memo[key]

    def _is_ltz(self, node: Expr, scope: Scope, depth: int) -> bool:
        """Whether an annotated expression is certainly a TIMESTAMP_LTZ.

        It is when it's a TIMESTAMP_LTZ column or cast, or an expression sqlglot types as TIMESTAMP_LTZ whose every
        input that could be a timestamp is itself certainly a TIMESTAMP_LTZ. sqlglot doesn't coerce mixed timestamp
        types as snowflake does, eg: snowflake types COALESCE of a TIMESTAMP_LTZ and a TIMESTAMP_TZ as TIMESTAMP_TZ, so
        any other input leaves the column as duckdb describes it.
        """
        self._step()
        if isinstance(node, (exp.Alias, exp.Paren)):
            return self._is_ltz(node.this, scope, depth)
        if isinstance(node, exp.Cast):
            return node.to.is_type(exp.DataType.Type.TIMESTAMPLTZ)
        if isinstance(node, exp.Column):
            source = scope.sources.get(node.table)
            if isinstance(source, Scope):
                # a derived table or CTE's column, as that query types it
                position = self._position(source, node.name)
                return position is not None and self._select(source, position, depth + 1)
            return isinstance(source, exp.Table) and node.is_type(exp.DataType.Type.TIMESTAMPLTZ)
        if not node.is_type(exp.DataType.Type.TIMESTAMPLTZ):
            return False
        return all(self._is_ltz(child, scope, depth) for child in node.iter_expressions() if _may_be_timestamp(child))


# the most columns, about a derived table of 1,500, and expressions, about a select of 6,000 casts, inferred before
# qualifying and typing a statement costs more than describing it is worth
_MAX_STATEMENT_COLUMNS = 3_000
_MAX_STATEMENT_NODES = 40_000


def _too_large_to_infer(expression: Expr, column_types: Sequence[tuple[str, str, str, str, str | None]]) -> bool:
    """Whether a statement is too large to qualify and type for its column types.

    Its columns are roughly what qualify and annotate_types work out: its widest select list, with each star counted
    as the columns it expands to, times its number of queries.
    """
    if any(nodes > _MAX_STATEMENT_NODES for nodes, _ in enumerate(expression.walk(), start=1)):
        return True
    selects = list(expression.find_all(exp.Select))
    width = _ExpandedWidth(column_types)
    return max((width.of(select) for select in selects), default=0) * len(selects) > _MAX_STATEMENT_COLUMNS


class _ExpandedWidth:
    """How many columns each query of a statement has once its stars are expanded, worked out once per query.

    It decides whether a statement is small enough to infer, so it must never count fewer columns than qualify works
    out, only more. A star over a table, view or temporary table counts its columns in the catalog, the widest where
    tables in several schemas share its name, and over a derived table or the CTE visible where it's read, that
    query's columns. Any shape it doesn't recognise, eg: a table function, VALUES, LATERAL, PIVOT, UNPIVOT or a join it
    didn't walk, counts as too many.
    """

    UNKNOWN = _MAX_STATEMENT_COLUMNS + 1

    # the args of a table or derived table that don't change its columns
    _TABLE_ARGS = frozenset({"this", "db", "catalog", "alias", "joins"})
    _SUBQUERY_ARGS = frozenset({"this", "alias", "joins"})

    def __init__(self, column_types: Sequence[tuple[str, str, str, str, str | None]]) -> None:
        columns = collections.Counter((catalog, db, expr.fold_ascii(table)) for catalog, db, table, *_ in column_types)
        self._tables: dict[str, int] = {}
        for (*_, table), count in columns.items():
            self._tables[table] = max(count, self._tables.get(table, 0))
        self._widths: dict[int, int] = {}

    def of(self, query: Expr) -> int:
        if (width := self._widths.get(id(query))) is None:
            # until it's worked out, eg: a recursive CTE reading itself, it's unknown
            self._widths[id(query)] = self.UNKNOWN
            width = self._widths[id(query)] = self._of(query)
        return width

    def _of(self, query: Expr) -> int:
        if isinstance(query, exp.Subquery):
            # joins to a query in parentheses are only counted where it's a relation of a FROM
            return self.UNKNOWN if query.args.get("joins") else self._relation(query)
        if isinstance(query, exp.SetOperation):
            left, right = self.of(query.this), self.of(query.expression)
            # BY NAME has every column of either branch
            return left + right if query.args.get("by_name") else max(left, right)
        if not isinstance(query, exp.Select):
            return self.UNKNOWN
        # a star anywhere in a projection, eg: COUNT(*) or OBJECT_CONSTRUCT(*), can stand for every column
        stars = [projection for projection in query.expressions if projection.find(exp.Star)]
        if not stars:
            return len(query.expressions)
        from_ = query.args.get("from_")
        joins = query.args.get("joins") or []
        walked: set[int] = {id(join) for join in joins}
        relations = _relations(from_.this, walked) if from_ else []
        for join in joins:
            relations += _relations(join.this, walked)
        roots = ([from_] if from_ else []) + joins
        if query.args.get("laterals") or any(
            isinstance(node, exp.Join) and id(node) not in walked
            for root in roots
            for node in root.walk(prune=lambda node: isinstance(node, (exp.Select, exp.SetOperation)))
        ):
            # columns from somewhere the relations above don't include
            return self.UNKNOWN
        widths = [(expr.fold_ascii(relation.alias_or_name), self._relation(relation)) for relation in relations]
        width = len(query.expressions) - len(stars)
        for star in stars:
            if isinstance(star, exp.Column) and isinstance(star.this, exp.Star):
                # the widest of the relations of that name
                width += max((w for name, w in widths if name == expr.fold_ascii(star.table)), default=self.UNKNOWN)
            else:
                width += sum(w for _, w in widths)
        return width

    def _relation(self, relation: Expr) -> int:
        if isinstance(relation, exp.Subquery):
            if not self._SUBQUERY_ARGS.issuperset(k for k, v in relation.args.items() if v):
                return self.UNKNOWN
            if isinstance(relation.this, (exp.Select, exp.SetOperation)):
                return self.of(relation.this)
            return self.UNKNOWN
        if (
            not isinstance(relation, exp.Table)
            or not isinstance(relation.this, exp.Identifier)
            or not self._TABLE_ARGS.issuperset(k for k, v in relation.args.items() if v)
        ):
            return self.UNKNOWN
        if not relation.db and (cte := _visible_cte(relation)) is not None:
            # a CTE visible where it's read is the relation, not a table of its name
            return self.of(cte)
        return self._tables.get(expr.fold_ascii(relation.name), self.UNKNOWN)


def _relations(relation: Expr, walked: set[int]) -> list[Expr]:
    """The relations a FROM or JOIN reads, eg: each table of a parenthesised join (a JOIN b), and the joins walked."""
    if (
        isinstance(relation, exp.Subquery)
        and not isinstance(relation.this, (exp.Select, exp.SetOperation))
        # unwrapped only when nothing but its joins can change its columns, eg: not a PIVOT
        and _ExpandedWidth._SUBQUERY_ARGS.issuperset(k for k, v in relation.args.items() if v)
    ):
        relations = _relations(relation.this, walked)
    else:
        relations = [relation]
    for join in relation.args.get("joins") or []:
        walked.add(id(join))
        relations += _relations(join.this, walked)
    return relations


def _visible_cte(table: exp.Table) -> Expr | None:
    """The query of the CTE a table name refers to, as SQL scopes it.

    In a CTE only the CTEs declared before it in its WITH are visible, and itself in a WITH RECURSIVE; in a query's
    body, all of its WITH's CTEs; then the enclosing queries' WITHs.
    """
    name = expr.fold_ascii(table.name)
    node: Expr = table
    while (parent := node.parent) is not None:
        if isinstance(parent, exp.With) and isinstance(node, exp.CTE):
            declared = parent.expressions
            position = next(i for i, cte in enumerate(declared) if cte is node)
            visible = declared[: position + (1 if parent.args.get("recursive") else 0)]
        elif isinstance(parent, exp.Query) and (with_ := parent.args.get("with_")) is not None and node is not with_:
            visible = with_.expressions
        else:
            visible = []
        for cte in reversed(visible):
            if expr.fold_ascii(cte.alias_or_name) == name:
                return cte.this
        node = parent
    return None


def _makes_ltz(expression: Expr) -> bool:
    """Whether an expression has something sqlglot types as TIMESTAMP_LTZ other than a column, eg: a cast to it or
    CURRENT_TIMESTAMP; everything else sqlglot types as TIMESTAMP_LTZ gets it from one of these."""
    return any(
        isinstance(node, (exp.CurrentTimestamp, exp.Localtimestamp, exp.TimestampLtzFromParts))
        or (isinstance(node, exp.DataType) and node.this == exp.DataType.Type.TIMESTAMPLTZ)
        for node in expression.walk()
    )


def _binds_columns_apart_from_position(expression: Expr) -> bool:
    """Whether a statement binds some columns otherwise than by their position in a query's select list.

    That's a source's columns named by an alias list, eg: t AS a(x, y) or WITH c(x, y), a set operation that matches
    its branches' columns by name, and a USING or NATURAL join, whose SELECT * puts the joined columns first in sqlglot
    and where they are in the table in duckdb. qualify pairs such columns by position, which isn't always how snowflake
    or duckdb binds them.
    """
    return (
        any(alias.columns for alias in expression.find_all(exp.TableAlias))
        or any(operation.args.get("by_name") for operation in expression.find_all(exp.SetOperation))
        or any(join.args.get("using") or join.method == "NATURAL" for join in expression.find_all(exp.Join))
    )


def _has_unexpanded_star(query: Expr) -> bool:
    """Whether qualify left a star in any select list, eg: a table function's f.*, which stands for several columns."""
    return any(_is_star(projection) for select in query.find_all(exp.Select) for projection in select.expressions)


def _is_star(projection: Expr) -> bool:
    return isinstance(projection, exp.Star) or (
        isinstance(projection, exp.Column) and isinstance(projection.this, exp.Star)
    )


def _pairs_with_columns(expression: exp.Query, query: exp.Query, describe_results: list) -> bool:
    """Whether a statement's qualified select list pairs, position by position, with duckdb's result columns.

    The names only catch columns that drifted apart, so they're compared only where the statement names a column: by
    an alias, or as a column. Every other expression is named differently by qualify, eg: a cast by what it casts, and
    by duckdb, eg: CAST(I AS TEXT). Where the statement's select list has a star, the columns qualify expanded it to
    are compared.
    """
    if len(query.selects) != len(describe_results):
        return False
    written = expression.selects
    if len(written) != len(query.selects) or any(_is_star(select) for select in written):
        # an aliased column keeps its alias, every other aliased expression may be qualify's name for it
        written = [select if isinstance(select.unalias(), exp.Column) else select.unalias() for select in query.selects]
    for select, (name, *_) in zip(written, describe_results, strict=True):
        named = select.alias if isinstance(select, exp.Alias) else select.name if isinstance(select, exp.Column) else ""
        if named and expr.decode_ident(named) != expr.decode_ident(name):
            return False
    return True


def _may_be_timestamp(node: Expr) -> bool:
    if node.type is None or node.is_type(exp.DataType.Type.UNKNOWN, exp.DataType.Type.NULL):
        # a date part, eg: DATEADD's DAY, has no type but is never a value
        return not isinstance(node, (exp.Var, exp.Identifier, exp.DataType))
    return node.type.this in exp.DataType.TEMPORAL_TYPES


def _quoted(name: str | None) -> str | None:
    return exp.to_identifier(name, quoted=True).sql(dialect="snowflake") if name else None


def _materialize_relation(relation: DuckDBPyRelation) -> tuple[pyarrow.Table, tuple[tuple[str, str], ...]]:
    # Arrow physical types alone lose DuckDB logical types such as JSON.
    decoded_names = [expr.decode_ident(col) for col in relation.columns]
    columns = tuple(zip(decoded_names, (str(type_) for type_ in relation.types), strict=True))
    table = relation.to_arrow_table()
    if decoded_names != table.column_names:
        table = table.rename_columns(decoded_names)
    return table, columns


def _affected_count(table: pyarrow.Table | None) -> int:
    assert table is not None
    return table.column(0)[0].as_py()


def _first_row(table: pyarrow.Table | None) -> tuple | None:
    if table is None or table.num_rows == 0:
        return None
    return tuple(column[0].as_py() for column in table.columns)


def _iter_arrow_tuples(table: pyarrow.Table | pyarrow.RecordBatch) -> Iterator[tuple]:
    # Read columns positionally; table.to_pylist() builds dicts and drops duplicate column names.
    return zip(*(column.to_pylist() for column in table.columns), strict=True)
