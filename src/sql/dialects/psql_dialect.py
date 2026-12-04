"""PostgreSQL dialect implementation for SQL type mappings and syntax."""
from __future__ import annotations

import hashlib

_NAMEDATALEN = 63  # longest PostgreSQL identifier in bytes; longer ones are silently truncated

# Trigger-based history, the PostgreSQL counterpart of SQL Server SYSTEM_VERSIONING (#44). Emitted once, before the
# first table. o3_history_stamp sets the row-start time on every INSERT and UPDATE (a client value is overwritten,
# as GENERATED ALWAYS AS ROW START refuses one). o3_history_capture copies the old row plus ValidTo into the history
# table named by its trigger argument; the copy matches columns by name (jsonb), so column order in <T>History never
# matters (#33). The history table is looked up in the triggering table's schema, never through search_path (a
# same-named temp table would otherwise capture the audit rows). now() is the transaction start time, as for SQL
# Server period columns; a transaction that started before the version it changes was written would store a period
# that ends before it starts, so it fails with serialization_failure instead (SQL Server refuses this, error 13535).
# o3_history_no_truncate refuses TRUNCATE, which row triggers never see (SQL Server refuses TRUNCATE on a temporal
# table too).
_HISTORY_PREAMBLE = """\
CREATE OR REPLACE FUNCTION o3_history_stamp() RETURNS trigger LANGUAGE plpgsql AS $o3$
BEGIN
    NEW.HistoryDateTime := now();
    RETURN NEW;
END;
$o3$;

CREATE OR REPLACE FUNCTION o3_history_capture() RETURNS trigger LANGUAGE plpgsql AS $o3$
BEGIN
    IF now() < OLD.HistoryDateTime THEN
        RAISE EXCEPTION 'history period on % would end (%) before it starts (%)', TG_TABLE_NAME, now(),
            OLD.HistoryDateTime USING ERRCODE = 'serialization_failure';
    END IF;
    EXECUTE format('INSERT INTO %1$s SELECT * FROM jsonb_populate_record(NULL::%1$s, $1)',
                   (quote_ident(TG_TABLE_SCHEMA) || '.' || TG_ARGV[0])::regclass)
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

    def utc_now_column(self, name: str) -> str:
        # timestamptz stores the instant; a naive-UTC default such as (now() at time zone 'utc') on a timestamptz
        # column would be re-read in the session TimeZone and be off by the session offset
        return f'{name} timestamptz NOT NULL DEFAULT CURRENT_TIMESTAMP'

    def history_preamble(self) -> str:
        return _HISTORY_PREAMBLE

    @staticmethod
    def history_table_name(table_name: str) -> str:
        """
        The name of a table's history table: ``<T>History``, or, when that passes PostgreSQL's 63-byte identifier
        limit, the first 47 characters of ``<T>``, ``_``, 8 hex digits of its SHA-256, then ``History`` (63 bytes).
        PostgreSQL would otherwise truncate it, and a ``<T>`` of 63 bytes or more would truncate to the same name as
        ``<T>`` itself. Base table names over 63 bytes are #80.

        Parameters
        ----------
        table_name : str
            the (unquoted) table name

        Returns
        -------
        str
            the history table name, at most 63 bytes for an ASCII table name
        """
        name = f'{table_name}History'
        if len(name.encode()) <= _NAMEDATALEN:
            return name
        digest = hashlib.sha256(table_name.encode()).hexdigest()[:8]
        return f'{table_name[:_NAMEDATALEN - len(digest) - len("_History")]}_{digest}History'

    def table_suffix(self, table_name: str) -> str:
        # The history table name is passed to the capture trigger, never derived in SQL, so an identifier shortener
        # can rename it. Trigger names are per table in PostgreSQL, so fixed names cannot collide.
        table = self.quote_identifier(table_name)
        history = self.history_table_name(table_name)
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


if __name__ == "__main__":
    pass
