"""PostgreSQL dialect implementation for SQL type mappings and syntax."""
from __future__ import annotations

# Trigger-based history, the PostgreSQL counterpart of SQL Server SYSTEM_VERSIONING (#44). Emitted once, before the
# first table. o3_history_stamp sets the row-start time on every INSERT and UPDATE (a client value is overwritten,
# as GENERATED ALWAYS AS ROW START refuses one). o3_history_capture copies the old row plus ValidTo into the history
# table named by its trigger argument; the copy matches columns by name (jsonb), so column order in <T>History never
# matters (#33). now() is the transaction start time, as for SQL Server period columns. o3_history_no_truncate
# refuses TRUNCATE, which row triggers never see (SQL Server refuses TRUNCATE on a temporal table too).
_HISTORY_PREAMBLE = """\
CREATE OR REPLACE FUNCTION o3_history_stamp() RETURNS trigger LANGUAGE plpgsql AS $o3$
BEGIN
    NEW.HistoryDateTime := now();
    RETURN NEW;
END;
$o3$;

CREATE OR REPLACE FUNCTION o3_history_capture() RETURNS trigger LANGUAGE plpgsql AS $o3$
BEGIN
    EXECUTE format('INSERT INTO %1$s SELECT (jsonb_populate_record(NULL::%1$s, $1)).*', TG_ARGV[0]::regclass)
        USING to_jsonb(OLD) || jsonb_build_object('validto', now());
    RETURN NULL;
END;
$o3$;

CREATE OR REPLACE FUNCTION o3_history_no_truncate() RETURNS trigger LANGUAGE plpgsql AS $o3$
BEGIN
    RAISE EXCEPTION 'TRUNCATE is not allowed on history-tracked table %', TG_TABLE_NAME;
END;
$o3$;

"""

# PostgreSQL 16, Appendix C (SQL Key Words): keywords whose PostgreSQL column says "reserved" or
# "reserved (can be function or type)". Non-reserved and "non-reserved (cannot be function or type)" are excluded.
_RESERVED_KEYWORDS = frozenset(
    """
    ALL ANALYSE ANALYZE AND ANY ARRAY AS ASC ASYMMETRIC BOTH CASE CAST CHECK COLLATE COLUMN CONSTRAINT CREATE
    CURRENT_CATALOG CURRENT_DATE CURRENT_ROLE CURRENT_TIME CURRENT_TIMESTAMP CURRENT_USER DEFAULT DEFERRABLE DESC
    DISTINCT DO ELSE END EXCEPT FALSE FETCH FOR FOREIGN FROM GRANT GROUP HAVING IN INITIALLY INTERSECT INTO
    LATERAL LEADING LIMIT LOCALTIME LOCALTIMESTAMP NOT NULL OFFSET ON ONLY OR ORDER PLACING PRIMARY REFERENCES
    RETURNING SELECT SESSION_USER SOME SYMMETRIC SYSTEM_USER TABLE THEN TO TRAILING TRUE UNION UNIQUE USER USING
    VARIADIC WHEN WHERE WINDOW WITH
    AUTHORIZATION BINARY COLLATION CONCURRENTLY CROSS CURRENT_SCHEMA FREEZE FULL ILIKE INNER IS ISNULL JOIN LEFT
    LIKE NATURAL NOTNULL OUTER OVERLAPS RIGHT SIMILAR TABLESAMPLE VERBOSE
    """.split()  # noqa: SIM905
)


class PSQLDialect:
    """
    PostgreSQL dialect implementation providing type mappings and SQL syntax
    specific to PostgreSQL.
    """

    @property
    def name(self) -> str:
        return "PSQL"

    type_map: dict[str, str] = {
        "Boolean": "boolean",
        "Binary": "bytea",
        "Date": "timestamptz",
        "Decimal": "numeric(19,9)",
        "Guid": "uuid",
        "Integer": "integer",
        "String": "text",
    }

    @property
    def string_type(self) -> str:
        return "text"

    @property
    def integer_type(self) -> str:
        return "integer"

    @property
    def boolean_type(self) -> str:
        return "boolean"

    def quote_identifier(self, name: str) -> str:
        return f'"{name}"' if name.upper() in _RESERVED_KEYWORDS else name

    def identity_column(self, table_name: str) -> str:
        return f'{table_name}Id SERIAL PRIMARY KEY'

    def history_timestamp_columns(self) -> str:
        return 'HistoryDateTime timestamptz DEFAULT CURRENT_TIMESTAMP'

    def history_user_column(self) -> str:
        return 'HistoryUser text NOT NULL'

    def history_preamble(self) -> str:
        return _HISTORY_PREAMBLE

    def table_suffix(self, table_name: str) -> str:
        # The history table name is passed to the capture trigger, never derived in SQL, so a later identifier
        # shortener (#80) can rename it. Trigger names are per table in PostgreSQL, so fixed names cannot collide.
        table = self.quote_identifier(table_name)
        history = f'{table_name}History'
        return (f';\n'
                f'CREATE TABLE {history} (LIKE {table});\n'
                f'ALTER TABLE {history} ADD COLUMN ValidTo timestamptz NOT NULL;\n'
                f'CREATE TRIGGER o3_history_stamp BEFORE INSERT OR UPDATE ON {table} '
                f'FOR EACH ROW EXECUTE FUNCTION o3_history_stamp();\n'
                f'CREATE TRIGGER o3_history_capture AFTER UPDATE OR DELETE ON {table} '
                f"FOR EACH ROW EXECUTE FUNCTION o3_history_capture('{history}');\n"
                f'CREATE TRIGGER o3_history_no_truncate BEFORE TRUNCATE ON {table} '
                f'FOR EACH STATEMENT EXECUTE FUNCTION o3_history_no_truncate();')

    def string_type_short(self, max_length: int = 256) -> str:
        return "text"

    def unique_constraint(self, constraint_name: str, column: str) -> str:
        return f"Unique({column})"

    def create_index(self, index_name: str, table_name: str, column: str,
                     include_columns: list[str]) -> str:
        includes = ", ".join(include_columns)
        return (f"CREATE INDEX {index_name} ON {table_name} "
                f"({column}) INCLUDE ({includes});\n")

    @property
    def boolean_default_true(self) -> str:
        return "DEFAULT TRUE"

    @property
    def on_delete_restrict(self) -> str:
        return "RESTRICT"

    @property
    def on_update(self) -> str:
        return "CASCADE"

    def alter_table_add_column(self, table: str, col_name: str, col_type: str, nullable: str) -> str:
        return f'ALTER TABLE {table} ADD COLUMN {col_name} {col_type} {nullable};'


if __name__ == "__main__":
    pass
