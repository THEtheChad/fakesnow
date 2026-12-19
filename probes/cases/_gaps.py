"""Differences shared by several cases, each confirmed against Snowflake (see probes/README.md)."""

from probes import Expected

ERROR_CODES = Expected(
    ["#483"],
    "fakesnow maps DuckDB errors by class (Binder 2043 (02000), Catalog 2003 (42S02), Conversion 100035 (22007)), "
    "so Snowflake's specific errno and SQLSTATE are lost",
)
FLOAT_NUMBERS = Expected(
    ["#484"], "fakesnow returns FLOAT (REAL) where Snowflake returns NUMBER(p,s), e.g. scale 6 for division and AVG"
)
DECIMAL_NOT_INT = Expected(
    ["#199"],
    "in-process, NUMBER(p,0) results come back as Decimal; the connector (and so the server) gives int",
    targets=["fakesnow"],
)
SEMI_TYPES = Expected(["#26"], "fakesnow types ARRAY and OBJECT values VARIANT (5); Snowflake ARRAY (10), OBJECT (9)")
DUCKDB_LIST = Expected(
    ["#477"],
    "fakesnow can't describe the DuckDB list the function returns: NotImplementedError (HTTP 500 in server mode)",
)
