"""MSSQL dialect implementation for SQL type mappings and syntax."""
from __future__ import annotations

# py_o3 targets the dbo schema on SQL Server. CREATE TABLE statements are unqualified (they land in the login's default
# schema, which must be dbo), but HISTORY_TABLE must be schema-qualified, and the migration scripts qualify every name.
MSSQL_SCHEMA = "dbo"

# T-SQL reserved keywords, SQL Server 2022: the first list on Microsoft's "Reserved Keywords (Transact-SQL)" page.
# The ODBC and future-keyword lists are deliberately excluded. "WITHIN GROUP" is two words and cannot be an
# identifier, so it is omitted.
_RESERVED_KEYWORDS = frozenset(
    """
    ADD ALL ALTER AND ANY AS ASC AUTHORIZATION BACKUP BEGIN BETWEEN BREAK BROWSE BULK BY CASCADE CASE CHECK
    CHECKPOINT CLOSE CLUSTERED COALESCE COLLATE COLUMN COMMIT COMPUTE CONSTRAINT CONTAINS CONTAINSTABLE CONTINUE
    CONVERT CREATE CROSS CURRENT CURRENT_DATE CURRENT_TIME CURRENT_TIMESTAMP CURRENT_USER CURSOR DATABASE DBCC
    DEALLOCATE DECLARE DEFAULT DELETE DENY DESC DISK DISTINCT DISTRIBUTED DOUBLE DROP DUMP ELSE END ERRLVL ESCAPE
    EXCEPT EXEC EXECUTE EXISTS EXIT EXTERNAL FETCH FILE FILLFACTOR FOR FOREIGN FREETEXT FREETEXTTABLE FROM FULL
    FUNCTION GOTO GRANT GROUP HAVING HOLDLOCK IDENTITY IDENTITY_INSERT IDENTITYCOL IF IN INDEX INNER INSERT
    INTERSECT INTO IS JOIN KEY KILL LEFT LIKE LINENO LOAD MERGE NATIONAL NOCHECK NONCLUSTERED NOT NULL NULLIF OF
    OFF OFFSETS ON OPEN OPENDATASOURCE OPENQUERY OPENROWSET OPENXML OPTION OR ORDER OUTER OVER PERCENT PIVOT PLAN
    PRECISION PRIMARY PRINT PROC PROCEDURE PUBLIC RAISERROR READ READTEXT RECONFIGURE REFERENCES REPLICATION
    RESTORE RESTRICT RETURN REVERT REVOKE RIGHT ROLLBACK ROWCOUNT ROWGUIDCOL RULE SAVE SCHEMA SECURITYAUDIT SELECT
    SEMANTICKEYPHRASETABLE SEMANTICSIMILARITYDETAILSTABLE SEMANTICSIMILARITYTABLE SESSION_USER SET SETUSER
    SHUTDOWN SOME STATISTICS SYSTEM_USER TABLE TABLESAMPLE TEXTSIZE THEN TO TOP TRAN TRANSACTION TRIGGER TRUNCATE
    TRY_CONVERT TSEQUAL UNION UNIQUE UNPIVOT UPDATE UPDATETEXT USE USER VALUES VARYING VIEW WAITFOR WHEN WHERE
    WHILE WITH WRITETEXT
    """.split()  # noqa: SIM905
)


class MSSQLDialect:
    """
    MSSQL dialect implementation providing type mappings and SQL syntax
    specific to Microsoft SQL Server.
    """

    @property
    def name(self) -> str:
        return "MSSQL"

    type_map: dict[str, str] = {
        "Boolean": "bit",
        "Binary": "varbinary(max)",  # bare varbinary is varbinary(1) in SQL Server
        "Date": "datetime2",
        "Decimal": "decimal(19,9)",
        "Guid": "uniqueidentifier",
        "Integer": "int",
        "String": "varchar(max)",
    }

    @property
    def string_type(self) -> str:
        return "varchar(max)"

    @property
    def integer_type(self) -> str:
        return "int"

    @property
    def boolean_type(self) -> str:
        return "bit"

    def quote_identifier(self, name: str) -> str:
        return f"[{name}]" if name.upper() in _RESERVED_KEYWORDS else name

    def identifier(self, name: str) -> str:
        """
        The identifier as emitted: quoted when it is a reserved word. SQL Server's 128-character limit is never
        reached by O3 names (the longest is 101, a value table foreign key name in the raw 2026 schema), so nothing
        is shortened.

        Parameters
        ----------
        name : str
            the logical (unquoted) name of a table, column, index or constraint

        Returns
        -------
        str
            the identifier to write into the DDL
        """
        return self.quote_identifier(name)

    def string_literal(self, value: str) -> str:
        """
        A T-SQL string literal with single quotes doubled; anything outside printable ASCII is spliced in with
        ``NCHAR`` so the output stays pure ASCII (an expression in parentheses in that case).

        Parameters
        ----------
        value : str
            the text to render, verbatim

        Returns
        -------
        str
            the literal or expression
        """
        parts: list[str] = []
        buffer = ""
        for ch in value:
            if ch == "(" and buffer.endswith("$"):
                # sqlcmd substitutes $(name) everywhere, even inside string literals: split the pair across parts
                parts.append(f"N'{buffer}'")
                buffer = ""
            if 32 <= ord(ch) < 127:
                buffer += ch.replace("'", "''")
                continue
            if buffer:
                parts.append(f"N'{buffer}'")
                buffer = ""
            units = ch.encode("utf-16-le")
            parts.extend(f"NCHAR({int.from_bytes(units[i:i + 2], 'little')})" for i in range(0, len(units), 2))
        if not parts:
            return f"'{buffer}'"
        if buffer:
            parts.append(f"N'{buffer}'")
        return "(" + " + ".join(parts) + ")"

    def identity_column(self, table_name: str) -> str:
        return f'{table_name}Id INT IDENTITY(1, 1) NOT NULL PRIMARY KEY'

    def history_timestamp_columns(self) -> str:
        return ('ValidFrom datetime2 GENERATED ALWAYS AS ROW Start,\n'
                'ValidTo datetime2 GENERATED ALWAYS AS ROW End,\n'
                'PERIOD FOR SYSTEM_TIME(ValidFrom, ValidTo)')

    def history_user_column(self) -> str:
        return 'HistoryUser varchar(max) NOT NULL'

    def utc_now_column(self, name: str) -> str:
        return f'{name} datetime2 NOT NULL DEFAULT SYSUTCDATETIME()'

    def history_preamble(self) -> str:
        return ''  # SYSTEM_VERSIONING needs no shared objects

    def table_suffix(self, table_name: str) -> str:
        return f'WITH (SYSTEM_VERSIONING = ON (HISTORY_TABLE = {MSSQL_SCHEMA}.{table_name}History));\n'

    def string_type_short(self, max_length: int = 256) -> str:
        return f"varchar({max_length})"

    def unicode_string_type_short(self, max_length: int = 256) -> str:
        return f"nvarchar({max_length})"

    def unique_constraint(self, constraint_name: str, column: str) -> str:
        return f"CONSTRAINT {constraint_name} Unique({column})"

    def create_index(self, index_name: str, table_name: str, column: str,
                     include_columns: list[str]) -> str:
        include = f" INCLUDE ({', '.join(include_columns)})" if include_columns else ""
        return (f"CREATE NONCLUSTERED INDEX {self.identifier(index_name)} ON {self.identifier(table_name)} "
                f"({column}){include};\n")

    @property
    def boolean_default_true(self) -> str:
        return "DEFAULT 1"

    @property
    def on_delete_restrict(self) -> str:
        return "NO ACTION"

    @property
    def on_update(self) -> str:
        return "NO ACTION"  # CASCADE fails with Msg 1785 (multiple cascade paths); identity keys never update


if __name__ == "__main__":
    pass
