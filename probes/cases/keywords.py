"""Words as unquoted table and column names: DuckDB reserves some that Snowflake doesn't, and vice versa (#481).

A generated set: two cases per word, as a table name and as a column name.
"""

from probes import Case, Expected

WORDS = [
    "SEMI", "ANTI", "ASOF", "POSITIONAL", "PIVOT", "UNPIVOT", "LAMBDA", "MACRO", "SUMMARIZE", "COLUMNS",
    "STRUCT", "MAP", "LIST", "UNION", "ARRAY", "EXCLUDE", "REPLACE", "QUALIFY", "WINDOW", "OFFSET",
    "LIMIT", "RETURNING", "ANALYSE", "ANALYZE", "SIMILAR", "GLOB", "ILIKE", "VARIADIC", "DO", "PLACING",
    "SYMMETRIC", "ASYMMETRIC", "LATERAL", "COLLATE", "DEFERRABLE", "INITIALLY", "USING", "BOTH", "LEADING",
    "TRAILING", "OVERLAPS", "FREEZE", "CONCURRENTLY", "VERBOSE", "TABLESAMPLE", "SAMPLE", "ATTACH", "DETACH",
    "PRAGMA", "INSTALL", "LOAD", "EXPORT", "IMPORT", "TRY_CAST", "TYPE", "ENUM", "DEFAULT", "FILTER", "OVER",
    "RANGE", "ROWS", "GROUPS", "NULLS", "FIRST", "LAST", "KEY", "VALUE", "DATA", "SOURCE", "TARGET", "ROW",
    "MATCH",
]  # fmt: skip

# checked against Snowflake 10.44 and the fork's fakesnow on upstream 0.14.2, which quotes the names DuckDB reserves
# (#482), and its sqlglot 30.41, which parses RETURNING, GLOB, LATERAL, USING, CONCURRENTLY and EXCLUDE as names
# (tobymao/sqlglot#8805): what's left is mostly where Snowflake refuses a word fakesnow takes
_GENERATOR = "tobymao/sqlglot#8804"
_REFUSES = ("Snowflake refuses it, fakesnow accepts it", ["#481"])
_CREATE_ONLY = "Snowflake creates the table, then refuses the name in SELECT"
_SELECT_ONLY = ("Snowflake refuses it in CREATE TABLE, fakesnow only in the SELECT", ["#481"])
TABLE_DIFFERS: dict[str, tuple[str, list[str]]] = {
    **dict.fromkeys(["ASOF", "USING"], (f"{_CREATE_ONLY}; fakesnow accepts both", ["#481"])),
    "ROW": _REFUSES,
}
COLUMN_DIFFERS: dict[str, tuple[str, list[str]]] = {
    **dict.fromkeys(["TRY_CAST", "DEFAULT", "ROW"], _REFUSES),
    **dict.fromkeys(["UNION", "SAMPLE"], _SELECT_ONLY),
}


def _expected(differs: dict[str, tuple[str, list[str]]], word: str) -> Expected | None:
    if word not in differs:
        return None
    reason, refs = differs[word]
    return Expected(refs, reason)


def cases(word: str) -> list[Case]:
    w = word.lower()
    return [
        Case(
            id=f"keywords.{w}.table",
            description=f"{word} as an unquoted table name",
            refs=["#481"],
            sql=[f"create or replace table {word} (x int)", f"select x from {word}"],
            expected=_expected(TABLE_DIFFERS, word),
        ),
        Case(
            id=f"keywords.{w}.column",
            description=f"{word} as an unquoted column name",
            refs=["#481"],
            sql=[f"create or replace table kw_{w} ({word} int)", f"select {word} from kw_{w}"],
            expected=_expected(COLUMN_DIFFERS, word),
        ),
    ]


assert len(WORDS) == len(set(WORDS)) == 72
CASES = [c for word in WORDS for c in cases(word)]
