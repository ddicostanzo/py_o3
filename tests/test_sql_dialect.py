import pytest

from helpers.enums import SupportedSQLServers
from sql.dialect import SQLDialect
from sql.dialects import get_dialect
from sql.dialects.mssql_dialect import MSSQL_SCHEMA, MSSQLDialect
from sql.dialects.psql_dialect import PSQLDialect


class TestMSSQLDialect:
    """Tests for MSSQLDialect implementation."""

    def setup_method(self):
        self.dialect = MSSQLDialect()

    def test_name(self):
        assert self.dialect.name == "MSSQL"

    def test_string_type(self):
        assert self.dialect.string_type == "varchar(max)"

    def test_integer_type(self):
        assert self.dialect.integer_type == "int"

    def test_boolean_type(self):
        assert self.dialect.boolean_type == "bit"

    def test_type_map_boolean(self):
        assert self.dialect.type_map["Boolean"] == "bit"

    def test_type_map_binary(self):
        assert self.dialect.type_map["Binary"] == "varbinary(max)"

    def test_type_map_date(self):
        assert self.dialect.type_map["Date"] == "datetime2"

    def test_type_map_decimal(self):
        assert self.dialect.type_map["Decimal"] == "decimal(19,9)"

    def test_type_map_integer(self):
        assert self.dialect.type_map["Integer"] == "int"

    def test_type_map_string(self):
        assert self.dialect.type_map["String"] == "varchar(max)"

    def test_identity_column(self):
        result = self.dialect.identity_column("Patient")
        assert result == "PatientId INT IDENTITY(1, 1) NOT NULL PRIMARY KEY"

    def test_history_timestamp_columns(self):
        result = self.dialect.history_timestamp_columns()
        assert "ValidFrom" in result
        assert "ValidTo" in result
        assert "PERIOD FOR SYSTEM_TIME" in result

    def test_history_user_column(self):
        assert self.dialect.history_user_column() == "HistoryUser varchar(max) NOT NULL"

    def test_history_preamble_is_empty(self):
        assert self.dialect.history_preamble() == ""

    def test_table_suffix(self):
        result = self.dialect.table_suffix("Patient")
        assert "SYSTEM_VERSIONING" in result
        assert "PatientHistory" in result

    def test_string_type_short_default(self):
        assert self.dialect.string_type_short() == "varchar(256)"

    def test_string_type_short_custom(self):
        assert self.dialect.string_type_short(128) == "varchar(128)"

    def test_unicode_string_type_short_is_nvarchar(self):
        # NCHAR literals outside the database code page would become '?' in varchar (#255)
        assert self.dialect.unicode_string_type_short() == "nvarchar(256)"
        assert self.dialect.unicode_string_type_short(1024) == "nvarchar(1024)"

    def test_unique_constraint(self):
        result = self.dialect.unique_constraint("AK_Code", "CodeColumn")
        assert result == "CONSTRAINT AK_Code Unique(CodeColumn)"

    def test_create_index(self):
        result = self.dialect.create_index("IX_Test", "MyTable", "Col1", ["Col2", "Col3"])
        assert "CREATE NONCLUSTERED INDEX IX_Test ON MyTable" in result
        assert "(Col1)" in result
        assert "INCLUDE (Col2, Col3)" in result

    def test_create_index_without_include_columns_and_with_a_reserved_table_name(self):
        assert self.dialect.create_index("IX_Test", "Order", "Col1", []) == \
            "CREATE NONCLUSTERED INDEX IX_Test ON [Order] (Col1);\n"

    def test_on_delete_restrict_returns_no_action(self):
        assert self.dialect.on_delete_restrict == "NO ACTION"

    def test_on_update_returns_no_action(self):
        assert self.dialect.on_update == "NO ACTION"

    def test_boolean_default_true(self):
        assert self.dialect.boolean_default_true == "DEFAULT 1"

    def test_utc_now_column(self):
        assert self.dialect.utc_now_column("AppliedAt") == "AppliedAt datetime2 NOT NULL DEFAULT SYSUTCDATETIME()"


class TestPSQLDialect:
    """Tests for PSQLDialect implementation."""

    def setup_method(self):
        self.dialect = PSQLDialect()

    def test_name(self):
        assert self.dialect.name == "PSQL"

    def test_string_type(self):
        assert self.dialect.string_type == "text"

    def test_integer_type(self):
        assert self.dialect.integer_type == "integer"

    def test_boolean_type(self):
        assert self.dialect.boolean_type == "boolean"

    def test_type_map_boolean(self):
        assert self.dialect.type_map["Boolean"] == "boolean"

    def test_type_map_binary(self):
        assert self.dialect.type_map["Binary"] == "bytea"

    def test_type_map_date(self):
        assert self.dialect.type_map["Date"] == "timestamptz"

    def test_type_map_decimal(self):
        assert self.dialect.type_map["Decimal"] == "numeric(19,9)"

    def test_type_map_integer(self):
        assert self.dialect.type_map["Integer"] == "integer"

    def test_type_map_string(self):
        assert self.dialect.type_map["String"] == "text"

    def test_identity_column(self):
        result = self.dialect.identity_column("Patient")
        assert result == "PatientId SERIAL PRIMARY KEY"

    def test_history_timestamp_columns(self):
        result = self.dialect.history_timestamp_columns()
        assert "HistoryDateTime" in result
        assert "timestamptz" in result

    def test_history_user_column(self):
        assert self.dialect.history_user_column() == "HistoryUser text NOT NULL"

    def test_table_suffix_creates_history_table_and_triggers(self):
        # #44: the PostgreSQL counterpart of SYSTEM_VERSIONING; the history table is passed in, never derived (#80)
        assert self.dialect.table_suffix("Patient") == (
            ";\n"
            "CREATE TABLE PatientHistory (LIKE Patient);\n"
            "ALTER TABLE PatientHistory ADD COLUMN ValidTo timestamptz NOT NULL;\n"
            "CREATE TRIGGER o3_history_read_only BEFORE INSERT OR UPDATE OR DELETE ON PatientHistory "
            "FOR EACH ROW EXECUTE FUNCTION o3_history_read_only();\n"
            "CREATE TRIGGER o3_history_no_truncate BEFORE TRUNCATE ON PatientHistory "
            "FOR EACH STATEMENT EXECUTE FUNCTION o3_history_no_truncate();\n"
            "CREATE TRIGGER o3_history_stamp BEFORE INSERT OR UPDATE ON Patient "
            "FOR EACH ROW EXECUTE FUNCTION o3_history_stamp();\n"
            "CREATE TRIGGER o3_history_capture AFTER UPDATE OR DELETE ON Patient "
            "FOR EACH ROW EXECUTE FUNCTION o3_history_capture('PatientHistory');\n"
            "CREATE TRIGGER o3_history_no_truncate BEFORE TRUNCATE ON Patient "
            "FOR EACH STATEMENT EXECUTE FUNCTION o3_history_no_truncate();"
        )

    def test_table_suffix_quotes_a_reserved_table_name(self):
        suffix = self.dialect.table_suffix("User")
        assert 'CREATE TABLE UserHistory (LIKE "User");' in suffix
        assert "ON \"User\" FOR EACH ROW EXECUTE FUNCTION o3_history_capture('UserHistory');" in suffix

    def test_history_preamble_defines_the_shared_trigger_functions(self):
        sql = self.dialect.history_preamble()
        assert "CREATE OR REPLACE FUNCTION o3_history_stamp() RETURNS trigger" in sql
        assert "NEW.HistoryDateTime := now();" in sql
        assert "CREATE OR REPLACE FUNCTION o3_history_capture() RETURNS trigger" in sql
        assert "jsonb_populate_record" in sql  # name-based copy, survives column-order drift (#33)
        # history table passed in, never derived (#80), and looked up in the table's own schema
        assert "(quote_ident(TG_TABLE_SCHEMA) || '.' || TG_ARGV[0])::regclass" in sql
        assert "'validto', now()" in sql
        assert "CREATE OR REPLACE FUNCTION o3_history_no_truncate() RETURNS trigger" in sql
        # #92: history tables refuse DML except the capture trigger's INSERT (trigger depth > 1)
        assert "CREATE OR REPLACE FUNCTION o3_history_read_only() RETURNS trigger" in sql
        assert "IF TG_OP = 'INSERT' AND pg_trigger_depth() > 1 THEN" in sql
        assert sql.endswith("\n\n")
        assert "CREATE TABLE" not in sql and "FOREIGN KEY" not in sql  # the integration script counts these

    def test_history_table_name_is_plain_when_it_fits(self):
        assert self.dialect.history_table_name("Patient") == "PatientHistory"
        assert self.dialect.history_table_name("T" * 56) == "T" * 56 + "History"  # exactly 63 bytes

    def test_history_table_name_is_shortened_past_63_bytes(self):
        long_a, long_b = "A" * 70, "A" * 70 + "B"  # same first 63 characters
        name_a, name_b = self.dialect.history_table_name(long_a), self.dialect.history_table_name(long_b)
        assert len(name_a) == len(name_b) == 63
        assert name_a != name_b  # the hash keeps them apart
        assert name_a.startswith("A" * 47 + "_") and name_a.endswith("History")
        assert name_a != long_a[:63] and name_a == self.dialect.history_table_name(long_a)  # deterministic
        assert f"o3_history_capture('{name_a}')" in self.dialect.table_suffix(long_a)
        # the base table name is over 63 bytes too, so LIKE names it shortened the same way CREATE TABLE does (#80)
        assert f"CREATE TABLE {name_a} (LIKE {self.dialect.identifier(long_a)});" in self.dialect.table_suffix(long_a)

    def test_string_type_short_returns_text(self):
        assert self.dialect.string_type_short() == "text"

    def test_string_type_short_ignores_max_length(self):
        assert self.dialect.string_type_short(128) == "text"

    def test_unicode_string_type_short_is_text(self):
        assert self.dialect.unicode_string_type_short() == "text"
        assert self.dialect.unicode_string_type_short(1024) == "text"

    def test_unique_constraint(self):
        result = self.dialect.unique_constraint("AK_Code", "CodeColumn")
        assert result == "Unique(CodeColumn)"

    def test_create_index(self):
        result = self.dialect.create_index("IX_Test", "MyTable", "Col1", ["Col2", "Col3"])
        assert "CREATE INDEX IX_Test ON MyTable" in result
        assert "(Col1)" in result
        assert "INCLUDE (Col2, Col3)" in result

    def test_create_index_without_include_columns_and_with_a_reserved_table_name(self):
        assert self.dialect.create_index("IX_Test", "Order", "Col1", []) == \
            "CREATE INDEX IX_Test ON \"Order\" (Col1);\n"

    def test_on_delete_restrict_returns_restrict(self):
        assert self.dialect.on_delete_restrict == "RESTRICT"

    def test_on_update_returns_cascade(self):
        assert self.dialect.on_update == "CASCADE"

    def test_boolean_default_true(self):
        assert self.dialect.boolean_default_true == "DEFAULT TRUE"

    def test_utc_now_column_is_timestamptz_with_session_independent_default(self):
        col = self.dialect.utc_now_column("AppliedAt")
        assert col == "AppliedAt timestamptz NOT NULL DEFAULT CURRENT_TIMESTAMP"
        assert "at time zone" not in col.lower()  # naive-UTC default on timestamptz shifts by the session offset


class TestGetDialectFactory:
    """Tests for the get_dialect factory function."""

    def test_returns_mssql_dialect_for_mssql(self):
        dialect = get_dialect(SupportedSQLServers.MSSQL)
        assert isinstance(dialect, MSSQLDialect)

    def test_returns_psql_dialect_for_psql(self):
        dialect = get_dialect(SupportedSQLServers.PSQL)
        assert isinstance(dialect, PSQLDialect)

    def test_raises_for_invalid_server_type(self):
        with pytest.raises((ValueError, TypeError)):
            get_dialect("INVALID")

    def test_mssql_dialect_name_matches(self):
        dialect = get_dialect(SupportedSQLServers.MSSQL)
        assert dialect.name == "MSSQL"

    def test_psql_dialect_name_matches(self):
        dialect = get_dialect(SupportedSQLServers.PSQL)
        assert dialect.name == "PSQL"


class TestProtocolCompliance:
    """Tests that dialect implementations satisfy the SQLDialect Protocol."""

    def test_mssql_is_sql_dialect(self):
        assert isinstance(MSSQLDialect(), SQLDialect)

    def test_psql_is_sql_dialect(self):
        assert isinstance(PSQLDialect(), SQLDialect)

    def test_factory_returns_sql_dialect(self):
        mssql = get_dialect(SupportedSQLServers.MSSQL)
        psql = get_dialect(SupportedSQLServers.PSQL)
        assert isinstance(mssql, SQLDialect)
        assert isinstance(psql, SQLDialect)


class TestMSSQLSchema:
    """py_o3 targets one SQL Server schema, named once (#49)."""

    def test_history_table_uses_the_named_schema(self):
        assert MSSQL_SCHEMA == "dbo"
        assert MSSQLDialect().table_suffix("T") == (
            f"WITH (SYSTEM_VERSIONING = ON (HISTORY_TABLE = {MSSQL_SCHEMA}.THistory));\n")

    def test_migration_tables_use_the_named_schema(self):
        from migrations.mssql_script import _t

        assert _t("Patient") == f"[{MSSQL_SCHEMA}].[Patient]"
