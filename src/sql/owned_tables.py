"""Tables py_o3 owns that are not part of O3: the DVHIngestSource sidecar, the O3SchemaVersion log (#49) and the
AriaSourceKey map."""
from __future__ import annotations

import hashlib
import os

from helpers.enums import SupportedSQLServers
from sql.data_model_to_sql.foreign_keys import foreign_key_index_name, foreign_key_index_text
from sql.data_model_to_sql.table_generator import CustomTable
from sql.dialects import get_dialect


class DVHIngestSource(CustomTable):
    """
    py_o3-owned sidecar table (not part of O3) that records where each DVHCurve row came from.

    One row per DVHCurve written by the DICOM ingest: the template, the source ROI and the in-grid coverage.
    """

    def __init__(self, sql_server_type: SupportedSQLServers):
        """
        Instantiates the DVH ingest sidecar table creator.

        Parameters
        ----------
        sql_server_type: SupportedSQLServers
            the SQL server type to use
        """

        dialect = get_dialect(sql_server_type)

        static_columns = {
            "DVHCurveId": f"DVHCurveId {dialect.integer_type} NOT NULL",
            "Template": f"Template {dialect.string_type} NOT NULL",
            "ROIName": f"ROIName {dialect.string_type} NOT NULL",
            "ROINumber": f"ROINumber {dialect.integer_type} NOT NULL",
            "InGridFraction": f"InGridFraction {dialect.type_map['Decimal']} NOT NULL",
            "TotalVolumeCC": f"TotalVolumeCC {dialect.type_map['Decimal']} NOT NULL",
        }

        super().__init__(sql_server_type, "DVHIngestSource", static_columns)

        self.columns = [self.identity_column,
                        self.static_columns["DVHCurveId"],
                        self.static_columns["Template"],
                        self.static_columns["ROIName"],
                        self.static_columns["ROINumber"],
                        self.static_columns["InGridFraction"],
                        self.static_columns["TotalVolumeCC"],
                        self.history_user_column,
                        self.history_timestamp_column,
                        ]
        _id = self.dialect.identifier
        self.foreign_key_index_name = foreign_key_index_name(self.table_name, "DVHCurveId", sql_server_type)
        self.foreign_key_index = foreign_key_index_text(self.table_name, "DVHCurveId", sql_server_type)
        self.foreign_key_name = f"fk_{self.table_name}_DVHCurve"
        self.foreign_key = (f'ALTER TABLE {_id(self.table_name)} '
                            f'ADD CONSTRAINT {_id(self.foreign_key_name)} '
                            f'FOREIGN KEY (DVHCurveId) REFERENCES DVHCurve (DVHCurveId) '
                            f'ON DELETE {self.dialect.on_delete_restrict} ON UPDATE {self.dialect.on_update};')


def schema_version_create(sql_server_type: SupportedSQLServers) -> str:
    """
    Creates the CREATE TABLE statement for O3SchemaVersion, the append-only log of the schema file a database was
    built from

    A plain table: no history (system versioning or history triggers) and no foreign key.

    Parameters
    ----------
    sql_server_type: SupportedSQLServers
        The sql server type to create the command for

    Returns
    -------
        str
            The CREATE TABLE statement, on one line
    """
    dialect = get_dialect(sql_server_type)
    columns = [
        dialect.identity_column("O3SchemaVersion"),
        f"SchemaFile {_schema_file_type(sql_server_type)} NOT NULL",
        "SchemaSha256 char(64) NOT NULL",
        # varchar on MSSQL: flag names are ASCII, and `migrate --adopt-build-flags` adds the column as varchar(256)
        f"BuildFlags {dialect.string_type_short(256)} NOT NULL",
        dialect.utc_now_column("AppliedAt"),
    ]
    return f"CREATE TABLE O3SchemaVersion ({', '.join(columns)});\n"


ARIA_SOURCE_KEY_CONSTRAINTS = ("UQ_AriaSourceKey_Source", "UQ_AriaSourceKey_O3Row")


def aria_source_key_create(sql_server_type: SupportedSQLServers) -> str:
    """
    Creates the CREATE TABLE statement for AriaSourceKey, the map from an Aria source row to the O3 row it was loaded
    into

    A plain table like O3SchemaVersion: no history (system versioning or history triggers), no foreign key (O3RowId
    points at several tables) and no default on FirstLoadedAt and LastSeenAt (the loader supplies them). Both unique
    constraints are named in ``ARIA_SOURCE_KEY_CONSTRAINTS``.

    Parameters
    ----------
    sql_server_type: SupportedSQLServers
        The sql server type to create the command for

    Returns
    -------
        str
            The CREATE TABLE statement, on one line
    """
    dialect = get_dialect(sql_server_type)
    short = dialect.string_type_short(64)
    # datetime2 on MSSQL; PostgreSQL gets a naive timestamp (not the dialect's timestamptz) per spec 6.2
    timestamp = "datetime2" if sql_server_type is SupportedSQLServers.MSSQL else "timestamp"
    source, o3_row = ARIA_SOURCE_KEY_CONSTRAINTS
    columns = [
        dialect.identity_column("AriaSourceKey"),
        f"SourceTable {short} NOT NULL",
        f"SourceKey {short} NOT NULL",
        f"O3Table {short} NOT NULL",
        f"O3RowId {dialect.integer_type} NOT NULL",
        f"PatientSourceKey {short} NOT NULL",
        f"SharedValues {dialect.string_type} NULL",
        f"FirstLoadedAt {timestamp} NOT NULL",
        f"LastSeenAt {timestamp} NOT NULL",
        f"HistoryUser {short} NOT NULL",
        f"CONSTRAINT {source} UNIQUE (SourceTable, SourceKey, O3Table)",
        f"CONSTRAINT {o3_row} UNIQUE (O3Table, O3RowId)",
    ]
    return f"CREATE TABLE AriaSourceKey ({', '.join(columns)});\n"


def _schema_file_type(sql_server_type: SupportedSQLServers) -> str:
    """SchemaFile holds a file name, which may be non-ASCII: nvarchar on MSSQL (#21), text on PSQL."""
    return get_dialect(sql_server_type).unicode_string_type_short(256)


def schema_version_insert(schema_file: str, sql_server_type: SupportedSQLServers, build_flags: str) -> str:
    """
    Creates the INSERT that records the schema file a database was built from in O3SchemaVersion

    A DDL file cannot carry parameters, so the values go in as the dialect's ``string_literal`` (the quoting the
    lookup INSERTs and the migration scripts use). On MSSQL that keeps the DDL pure ASCII: a non-ASCII file name is
    spliced in with ``NCHAR`` for the nvarchar SchemaFile column, and a ``$(`` that sqlcmd would substitute is split.

    Parameters
    ----------
    schema_file: str
        Path to the O3 JSON schema file the DDL is generated from
    sql_server_type: SupportedSQLServers
        The sql server type to create the command for
    build_flags: str
        The canonical build flag string, recorded in BuildFlags

    Returns
    -------
        str
            The INSERT statement: SchemaFile is the file's basename, SchemaSha256 the lowercase hex SHA-256 of the
            file's bytes, BuildFlags the given flag string
    """
    with open(schema_file, "rb") as file:
        sha256 = hashlib.sha256(file.read()).hexdigest()
    literal = get_dialect(sql_server_type).string_literal
    return (f"INSERT INTO O3SchemaVersion (SchemaFile, SchemaSha256, BuildFlags) "
            f"VALUES ({literal(os.path.basename(schema_file))}, '{sha256}', {literal(build_flags)});\n")


if __name__ == "__main__":
    pass
