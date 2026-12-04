"""Tests for the structured column definition and its renderer (src/sql/column_spec.py)."""
import dataclasses

import pytest

from helpers.enums import SupportedSQLServers
from sql.column_spec import ColumnSpec, render_column
from sql.dialects import get_dialect

MSSQL = get_dialect(SupportedSQLServers.MSSQL)
PSQL = get_dialect(SupportedSQLServers.PSQL)


class TestRenderColumn:
    @pytest.mark.parametrize("dialect, spec, text", [
        (MSSQL, ColumnSpec("MRN", "varchar(max)", nullable=True), "MRN varchar(max) NULL"),
        (MSSQL, ColumnSpec("SYNTHETICParentId", "INT", nullable=False), "SYNTHETICParentId INT NOT NULL"),
        (MSSQL, ColumnSpec("Eq", "varchar(max)", nullable=False, default="'='"),
         "Eq varchar(max) NOT NULL DEFAULT '='"),
        (MSSQL, ColumnSpec("Key", "int", nullable=True), "[Key] int NULL"),
        (PSQL, ColumnSpec("Order", "INTEGER", nullable=False), '"Order" INTEGER NOT NULL'),
        (PSQL, ColumnSpec("Eq", "text", nullable=False, default="'='"), "Eq text NOT NULL DEFAULT '='"),
    ])
    def test_renders_todays_column_text(self, dialect, spec, text):
        assert render_column(spec, dialect) == text

    def test_spec_is_frozen_and_name_is_unquoted(self):
        spec = ColumnSpec("Key", "int", nullable=True)
        with pytest.raises(dataclasses.FrozenInstanceError):
            spec.name = "Other"
        assert spec.name == "Key" and spec.default is None
