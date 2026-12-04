"""Tables py_o3 owns that are not part of O3: the DVHIngestSource sidecar and the O3SchemaVersion log (#49)."""
from __future__ import annotations

from helpers.enums import SupportedSQLServers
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
        self.foreign_key = (f'ALTER TABLE {self.table_name} '
                            f'ADD CONSTRAINT fk_{self.table_name}_DVHCurve '
                            f'FOREIGN KEY (DVHCurveId) REFERENCES DVHCurve (DVHCurveId) '
                            f'ON DELETE {self.dialect.on_delete_restrict} ON UPDATE {self.dialect.on_update};')


if __name__ == "__main__":
    pass
