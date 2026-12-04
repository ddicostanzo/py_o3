"""Structured column definition shared by the DDL renderer and the migration snapshot."""
from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from sql.dialect import SQLDialect


@dataclass(frozen=True)
class ColumnSpec:
    """
    One generated column of an O3 key-element table, as structured data.

    The column generators build this first; the DDL text is rendered from it (``render_column``) and the migration
    snapshot reads it directly, so neither depends on the other's text format.

    Attributes
    ----------
    name : str
        Unquoted column name; dialects quote reserved words at rendering.
    sql_type : str
        The dialect's type text exactly as emitted (``varchar(max)``, ``decimal(19,9)``, ``INT``/``INTEGER`` for
        relationship columns). It is persisted in migration decisions files (``from_type``/``to_type``), so any
        change to it is a schema change, not a formatting change.
    nullable : bool
        Whether the column allows NULL.
    default : str | None
        The DEFAULT expression as SQL text (e.g. ``'='``), or None for no default.
    """

    name: str
    sql_type: str
    nullable: bool
    default: str | None = None


def render_column(spec: ColumnSpec, dialect: SQLDialect) -> str:
    """
    Render a column definition for CREATE TABLE.

    Parameters
    ----------
    spec : ColumnSpec
        The column.
    dialect : SQLDialect
        The dialect; it emits the name (PSQL shortens one over 63 bytes) and quotes a reserved word.

    Returns
    -------
    str
        ``{name} {sql_type} NULL|NOT NULL[ DEFAULT {default}]``, e.g. ``[Key] int NULL``.
    """
    text = f"{dialect.identifier(spec.name)} {spec.sql_type} {'NULL' if spec.nullable else 'NOT NULL'}"
    if spec.default is not None:
        text += f" DEFAULT {spec.default}"
    return text


if __name__ == "__main__":
    pass
