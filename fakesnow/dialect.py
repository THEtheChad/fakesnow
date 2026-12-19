"""Parse Snowflake SQL with Snowflake-compatible syntax errors, and generate DuckDB SQL."""

from typing import ClassVar

import snowflake.connector.errors
import sqlglot
from sqlglot import Expr, TokenType, exp
from sqlglot.dialects.duckdb import DuckDB
from sqlglot.dialects.snowflake import Snowflake
from sqlglot.errors import ParseError

from fakesnow.expr import fold_ascii


class _Snowflake(Snowflake):
    class Parser(Snowflake.Parser):
        # DuckDB accepts unquoted ROWS as an identifier/alias, whereas Snowflake reserves it.
        # RESERVED_TOKENS blocks explicit `AS rows` (which otherwise takes _advance_any());
        # removing from the alias/id token sets blocks unquoted `rows` without AS.
        RESERVED_TOKENS: ClassVar[set[TokenType]] = Snowflake.Parser.RESERVED_TOKENS | {TokenType.ROWS}
        ID_VAR_TOKENS: ClassVar[set[TokenType]] = Snowflake.Parser.ID_VAR_TOKENS - {TokenType.ROWS}
        TABLE_ALIAS_TOKENS: ClassVar[set[TokenType]] = Snowflake.Parser.TABLE_ALIAS_TOKENS - {TokenType.ROWS}
        ALIAS_TOKENS: ClassVar[set[TokenType]] = Snowflake.Parser.ALIAS_TOKENS - {TokenType.ROWS}


# Snowflake rejects these as unquoted names, and so does DuckDB unless sqlglot quotes them.
SNOWFLAKE_RESERVED_NAMES = frozenset(
    {
        "all",
        "any",
        "by",
        "check",
        "column",
        "create",
        "group",
        "ilike",
        "in",
        "is",
        "null",
        "order",
        "qualify",
        "some",
        "table",
        "tablesample",
        "to",
        "unique",
    }
)


class FakesnowDuckDB(DuckDB):
    """DuckDB, leaving unquoted the names Snowflake reserves so DuckDB rejects them too."""

    class Generator(DuckDB.Generator):
        RESERVED_KEYWORDS = DuckDB.Generator.RESERVED_KEYWORDS - SNOWFLAKE_RESERVED_NAMES

        def dynamicidentifier_sql(self, expression: exp.DynamicIdentifier) -> str:
            this = expression.this
            if this and this.is_string and "expressions" not in expression.args:
                if fold_ascii(this.name) in SNOWFLAKE_RESERVED_NAMES:
                    # a word Snowflake reserves is a name here, which sqlglot would parse as SQL, eg: NULL
                    return exp.to_identifier(this.name.upper(), quoted=True).sql(DuckDB)
                # IDENTIFIER() holds a name, not SQL, so quote reserved words inside it like DuckDB does.
                return sqlglot.maybe_parse(this.name).sql(DuckDB)
            return super().dynamicidentifier_sql(expression)


def check_table_names(expression: Expr) -> None:
    """Reject an unquoted table name Snowflake rejects, before the session catalog renames temporary tables.

    Only a name's first part is checked, as DuckDB accepts a reserved word after a dot.
    """
    for table in expression.find_all(exp.Table):
        first = next((part for part in (table.args.get("catalog"), table.args.get("db"), table.this) if part), None)
        check_unquoted_name(first)


def check_unquoted_name(name: Expr | None) -> None:
    """Reject a name Snowflake rejects unquoted, such as GROUP or NULL."""
    if isinstance(name, exp.Null) or (
        isinstance(name, exp.Identifier) and not name.quoted and fold_ascii(name.name) in SNOWFLAKE_RESERVED_NAMES
    ):
        raise snowflake.connector.errors.ProgrammingError(
            msg=f"SQL compilation error:\nsyntax error unexpected '{name.sql()}'.", errno=1003, sqlstate="42000"
        )


def parse(command: str) -> list[Expr | None]:
    try:
        return sqlglot.parse(command, read=_Snowflake)
    except ParseError as error:
        raise syntax_error(error) from None


def parse_one(command: str) -> Expr:
    try:
        return sqlglot.parse_one(command, read=_Snowflake)
    except ParseError as error:
        raise syntax_error(error) from None


def syntax_error(error: ParseError) -> snowflake.connector.errors.ProgrammingError:
    # Strip terminal highlighting from SQLGlot's error message.
    message = str(error).replace("\x1b[4m", "").replace("\x1b[0m", "")
    return snowflake.connector.errors.ProgrammingError(msg=message, errno=1003, sqlstate="42000")
