"""PostgreSQL dialect implementation for SQL type mappings and syntax."""
from __future__ import annotations

import hashlib
from collections.abc import Iterable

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
# table too); it is on both <T> and <T>History. o3_history_read_only makes <T>History read-only, as SQL Server refuses
# DML on a history table for every principal (error 13559, #92). It lets through only an INSERT made from inside
# another trigger: o3_history_capture runs at trigger depth 1, so its INSERT reaches the guard at depth 2, while a
# client statement arrives at depth 1. There is no session flag to switch it off (any role can SET one); maintenance
# disables the trigger, which needs table ownership, as SYSTEM_VERSIONING = OFF needs ALTER on SQL Server.
# The two SETs come first because the DDL file is UTF-8 and its literals rely on standard_conforming_strings: lookup
# labels are raw O3 value names (#19), some non-ASCII, and psql would otherwise read the file in the client's
# encoding (a Windows console code page stores mojibake without an error).
_HISTORY_PREAMBLE = """\
SET client_encoding = 'UTF8';
SET standard_conforming_strings = on;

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

CREATE OR REPLACE FUNCTION o3_history_read_only() RETURNS trigger LANGUAGE plpgsql AS $o3$
BEGIN
    IF TG_OP = 'INSERT' AND pg_trigger_depth() > 1 THEN
        RETURN NEW;
    END IF;
    RAISE EXCEPTION '% is not allowed on history table %', TG_OP, TG_TABLE_NAME;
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

    @staticmethod
    def _shorten(name: str, suffix: str = "") -> str:
        """
        ``name + suffix`` when it fits PostgreSQL's 63-byte identifier limit; otherwise the first
        ``63 - 9 - len(suffix)`` bytes of ``name``, ``_``, 8 hex digits of the SHA-256 of ``name``, then ``suffix``
        (63 bytes). Deterministic, so every reference to a name shortens it the same way, and two long names that
        share a 63-byte prefix (which PostgreSQL would silently truncate to the same identifier) stay distinct (#80).

        Parameters
        ----------
        name : str
            the logical (unquoted) name
        suffix : str
            text kept whole at the end of the result, e.g. ``History``

        Returns
        -------
        str
            the physical name, at most 63 bytes
        """
        full = f'{name}{suffix}'
        if len(full.encode()) <= _NAMEDATALEN:
            return full
        digest = hashlib.sha256(name.encode()).hexdigest()[:8]
        keep = _NAMEDATALEN - len(digest) - 1 - len(suffix.encode())
        prefix = name.encode()[:keep].decode(errors="ignore")  # never split a multi-byte character
        return f'{prefix}_{digest}{suffix}'

    def identifier(self, name: str) -> str:
        """
        The identifier as emitted: shortened to 63 bytes when longer (see ``_shorten``), then quoted when it is a
        reserved word.

        Parameters
        ----------
        name : str
            the logical (unquoted) name of a table, column, index or constraint

        Returns
        -------
        str
            the identifier to write into the DDL
        """
        return self.quote_identifier(self._shorten(name))

    @staticmethod
    def check_unique_identifiers(namespace: str, names: Iterable[str]) -> None:
        """
        Refuse a set of emitted identifiers that PostgreSQL would truncate or merge: one over 63 bytes, or two that
        are equal ignoring case (unquoted identifiers fold to lower case) (#80).

        Parameters
        ----------
        namespace : str
            what the names share, for the error message (e.g. ``relation``, ``foreign key on Plan``)
        names : Iterable[str]
            the identifiers as emitted, unquoted

        Raises
        ------
        ValueError
            naming the offending identifier(s)
        """
        seen: dict[str, str] = {}
        for name in names:
            if len(name.encode()) > _NAMEDATALEN:
                raise ValueError(f"PostgreSQL {namespace} name {name!r} is over {_NAMEDATALEN} bytes; "
                                 f"PostgreSQL would truncate it")
            folded = name.lower()
            if folded in seen:
                raise ValueError(f"PostgreSQL {namespace} names {seen[folded]!r} and {name!r} collide: "
                                 f"PostgreSQL would create both as {folded!r}")
            seen[folded] = name

    def string_literal(self, value: str) -> str:
        """
        A standard SQL string literal with single quotes doubled. Backslashes are literal and non-ASCII passes
        through: the DDL file is UTF-8 and ``history_preamble`` sets ``client_encoding = 'UTF8'`` and
        ``standard_conforming_strings = on`` before the first statement.

        Parameters
        ----------
        value : str
            the text to render, verbatim

        Returns
        -------
        str
            the literal
        """
        return "'" + value.replace("'", "''") + "'"

    def identity_column(self, table_name: str) -> str:
        return f'{self.identifier(f"{table_name}Id")} SERIAL PRIMARY KEY'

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
        limit, the first 47 bytes of ``<T>``, ``_``, 8 hex digits of its SHA-256, then ``History`` (63 bytes).
        PostgreSQL would otherwise truncate it, and a ``<T>`` of 63 bytes or more would truncate to the same name as
        ``<T>`` itself.

        Parameters
        ----------
        table_name : str
            the logical (unquoted) table name

        Returns
        -------
        str
            the history table name, at most 63 bytes
        """
        return PSQLDialect._shorten(table_name, "History")

    def table_suffix(self, table_name: str) -> str:
        # The history table name is passed to the capture trigger, never derived in SQL, so an identifier shortener
        # can rename it. Trigger names are per table in PostgreSQL, so fixed names cannot collide.
        table = self.identifier(table_name)
        history = self.history_table_name(table_name)
        return (f';\n'
                f'CREATE TABLE {history} (LIKE {table});\n'
                f'ALTER TABLE {history} ADD COLUMN ValidTo timestamptz NOT NULL;\n'
                f'CREATE TRIGGER o3_history_read_only BEFORE INSERT OR UPDATE OR DELETE ON {history} '
                f'FOR EACH ROW EXECUTE FUNCTION o3_history_read_only();\n'
                f'CREATE TRIGGER o3_history_no_truncate BEFORE TRUNCATE ON {history} '
                f'FOR EACH STATEMENT EXECUTE FUNCTION o3_history_no_truncate();\n'
                f'CREATE TRIGGER o3_history_stamp BEFORE INSERT OR UPDATE ON {table} '
                f'FOR EACH ROW EXECUTE FUNCTION o3_history_stamp();\n'
                f'CREATE TRIGGER o3_history_capture AFTER UPDATE OR DELETE ON {table} '
                f"FOR EACH ROW EXECUTE FUNCTION o3_history_capture('{history}');\n"
                f'CREATE TRIGGER o3_history_no_truncate BEFORE TRUNCATE ON {table} '
                f'FOR EACH STATEMENT EXECUTE FUNCTION o3_history_no_truncate();')

    def string_type_short(self, max_length: int = 256) -> str:
        return "text"

    def unicode_string_type_short(self, max_length: int = 256) -> str:
        return "text"

    def unique_constraint(self, constraint_name: str, column: str) -> str:
        return f"Unique({column})"

    def create_index(self, index_name: str, table_name: str, column: str,
                     include_columns: list[str]) -> str:
        include = f" INCLUDE ({', '.join(include_columns)})" if include_columns else ""
        return (f"CREATE INDEX {self.identifier(index_name)} ON {self.identifier(table_name)} "
                f"({column}){include};\n")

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
