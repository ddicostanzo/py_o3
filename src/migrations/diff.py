"""Schema snapshot and diff classifier for O3 migrations (data only, no SQL emission).

``snapshot_model`` / ``snapshot_schema`` turn an O3 model into per-table column definitions taken from the SQL
generator itself (``KeyElementTableCreator``, ``AttributeToSQLColumn``, ``ForeignKeysConstraints``, MSSQL), so a
snapshot equals what a fresh build emits. ``classify_diff`` compares two snapshots and sorts every difference into
a kind. The diff never decides a rename: NumericCode matches are only ever *candidates*, and every candidate or
toggle carries the comparison of its old/new pair as if it had been applied.

Scope: O3 key-element tables only. The identity column, ``HistoryUser`` and the period columns are the same in
every table and are not in the snapshot. py_o3-owned tables (``StandardValuesLookup``, ``PatientIdentifierHash``,
``DVHIngestSource``, ``O3SchemaVersion``) are outside the diff.
"""
from __future__ import annotations

import re
from dataclasses import dataclass, fields
from pathlib import Path

from api.data_model import O3DataModel
from api.workflow import canonical_build_flags
from helpers.enums import SupportedSQLServers
from sql.data_model_to_sql.attribute_to_column import AttributeToSQLColumn
from sql.data_model_to_sql.foreign_keys import ForeignKeysConstraints
from sql.data_model_to_sql.table_generator import KeyElementTableCreator

_DIALECT = SupportedSQLServers.MSSQL

# name (bracketed when reserved), type text, NULL / NOT NULL, optional DEFAULT expression
_COLUMN_RE = re.compile(
    r"^\[?(?P<name>[^\]\s]+)\]?\s+(?P<type>.+?)\s+(?P<null>NOT NULL|NULL)(?:\s+DEFAULT\s+(?P<default>.+))?$"
)
_TYPE_RE = re.compile(r"(\w+)\s*(?:\(\s*(\w+)\s*(?:,\s*(\d+)\s*)?\))?")
_INT_DIGITS = {"tinyint": 3, "smallint": 5, "int": 10, "integer": 10, "bigint": 19}
_TEXT_TYPES = {"varchar", "nvarchar", "char", "nchar"}
_BINARY_TYPES = {"varbinary", "binary"}
_DATE_TYPES = {"datetime2", "datetime", "date", "smalldatetime", "time"}

# Type-change categories
CROSS_FAMILY = "cross_family"
NARROWING = "narrowing"
WIDENING = "widening"


# ---------------------------------------------------------------- snapshot data


@dataclass(frozen=True)
class ColumnDef:
    """
    One generated column of an O3 table, as a fresh build emits it.

    Attributes
    ----------
    name : str
        Unquoted column name (case-sensitive).
    text : str
        The generator's column text verbatim (e.g. ``[Key] int NULL``); the name is bracketed when reserved.
    sql_type : str
        Full type text as emitted (``varchar(max)``, ``decimal(19,9)``, ``INT`` for relationship columns).
    family : str
        Type family: ``text``, ``number`` (integers and decimals), ``date``, ``bit``, ``guid``, ``binary`` or the
        lowercase base type for anything else.
    length : int | None
        Character/binary length; ``-1`` is ``max`` (the SQL Server catalog convention); ``None`` when not applicable
        or unspecified.
    precision, scale : int | None
        For ``number`` types as SQL Server reports them (``int`` is precision 10, scale 0).
    nullable : bool
        ``True`` for ``NULL``.
    default : str | None
        The DEFAULT expression text (e.g. ``'='``), or ``None``.
    numeric_code : str | None
        The attribute's NumericCode; ``None`` for relationship (foreign key) columns.
    coded : bool
        Whether the attribute has a standard value list (the column is then named ``<Name>Id``).
    values : tuple[str, ...]
        The target value list: raw O3 value names, in schema order, as the writer stores them. Empty unless coded.
    source : str
        ``"attribute"`` or ``"relationship"``.
    """

    name: str
    text: str
    sql_type: str
    family: str
    length: int | None
    precision: int | None
    scale: int | None
    nullable: bool
    default: str | None
    numeric_code: str | None
    coded: bool
    values: tuple[str, ...]
    source: str


@dataclass(frozen=True)
class ForeignKey:
    """
    A foreign key as ``ForeignKeysConstraints`` generates it.

    Attributes
    ----------
    name : str
        Constraint name (``fk_<subject>_<predicate>``).
    table : str
        The referencing (subject) table.
    referenced_table : str
        The referenced (predicate) table.
    text : str
        The generator's full ``ALTER TABLE ... ADD CONSTRAINT`` statement.
    """

    name: str
    table: str
    referenced_table: str
    text: str


@dataclass(frozen=True)
class TableSnapshot:
    """
    One O3 key-element table.

    Attributes
    ----------
    name : str
        Table name (the sanitized key element string code, as the generator names it).
    numeric_code : str
        The key element's NumericCode.
    columns : tuple[ColumnDef, ...]
        Generated columns in emission order (foreign key columns, then attribute columns).
    foreign_keys : tuple[ForeignKey, ...]
        The table's foreign keys (it is the subject).
    """

    name: str
    numeric_code: str
    columns: tuple[ColumnDef, ...]
    foreign_keys: tuple[ForeignKey, ...]


@dataclass(frozen=True)
class SchemaSnapshot:
    """
    A whole schema under one set of build flags.

    Attributes
    ----------
    tables : dict[str, TableSnapshot]
        Tables by name.
    build_flags : tuple[str, ...]
        Sorted names of the set flags among ``clean``, ``include_lookup``, ``include_patient_hash``,
        ``phi_allowed``. Two snapshots with different flags cannot be diffed.
    schema_file : str | None
        Basename of the JSON file the model was read from, if any.
    """

    tables: dict[str, TableSnapshot]
    build_flags: tuple[str, ...] = ()
    schema_file: str | None = None


# ---------------------------------------------------------------- type parsing and comparison


def parse_sql_type(sql_type: str) -> tuple[str, int | None, int | None, int | None]:
    """
    Split a SQL Server type text into family, length, precision and scale.

    Parameters
    ----------
    sql_type : str
        Type text such as ``varchar(max)``, ``decimal(19,9)`` or ``INT`` (case-insensitive).

    Returns
    -------
    tuple[str, int | None, int | None, int | None]
        ``(family, length, precision, scale)``. ``int`` and friends are family ``number`` with their digit capacity
        as precision and scale 0, so integers and decimals are comparable.

    Raises
    ------
    ValueError
        If the text is not a recognizable type.
    """
    match = _TYPE_RE.fullmatch(sql_type.strip())
    if match is None:
        raise ValueError(f"Unparseable SQL type {sql_type!r}")
    base, arg1, arg2 = match.group(1).lower(), match.group(2), match.group(3)
    if base in _INT_DIGITS:
        return "number", None, _INT_DIGITS[base], 0
    if base in ("decimal", "numeric"):
        return "number", None, int(arg1) if arg1 else 18, int(arg2) if arg2 else 0
    if base in _TEXT_TYPES | _BINARY_TYPES:
        length = None if arg1 is None else -1 if arg1.lower() == "max" else int(arg1)
        if length is None:
            length = 1  # SQL Server's default for an unsized char/binary type
        return ("text" if base in _TEXT_TYPES else "binary"), length, None, None
    if base in _DATE_TYPES:
        return "date", None, None, None
    return {"uniqueidentifier": "guid"}.get(base, base), None, None, None


def _type_category(old: ColumnDef, new: ColumnDef) -> str | None:
    """Category of the type change from ``old`` to ``new``, or ``None`` when the type is the same."""
    if old.sql_type.lower() == new.sql_type.lower():
        return None
    if old.family != new.family:
        return CROSS_FAMILY
    if old.family == "number":
        old_shape = (old.precision - old.scale, old.scale)  # integer digits, decimal digits
        new_shape = (new.precision - new.scale, new.scale)
        if old_shape == new_shape:
            return None
        return WIDENING if new_shape[0] >= old_shape[0] and new_shape[1] >= old_shape[1] else NARROWING
    if old.family in ("text", "binary") and old.length is not None and new.length is not None:
        if old.length == new.length:
            return None
        old_size = float("inf") if old.length == -1 else old.length
        new_size = float("inf") if new.length == -1 else new.length
        return WIDENING if new_size > old_size else NARROWING
    # shortcut: same family with no known order (e.g. datetime2 -> date) is treated as a narrowing so it gets a
    # decision; upgrade when the generator can emit such a pair.
    return NARROWING


@dataclass(frozen=True)
class DefinitionDiff:
    """
    The comparison of an old and a new column definition, as for a surviving column.

    Attributes
    ----------
    old_type, new_type : str
        Full type texts (length and precision included).
    type_category : str | None
        ``None`` when the type is unchanged, else ``"cross_family"``, ``"narrowing"`` or ``"widening"``. In the
        ``number`` family a change is a widening only when neither the integer digits nor the decimal digits shrink
        (``int`` to ``decimal(19,9)`` and ``int`` to ``bigint`` widen, ``decimal(19,9)`` to ``int`` narrows).
    old_nullable, new_nullable : bool
        Nullability before and after.
    values_added, values_removed : tuple[str, ...]
        Value-list difference; only filled when both columns are coded.
    """

    old_type: str
    new_type: str
    type_category: str | None
    old_nullable: bool
    new_nullable: bool
    values_added: tuple[str, ...] = ()
    values_removed: tuple[str, ...] = ()

    @property
    def nullability_changed(self) -> bool:
        """Whether the nullability differs."""
        return self.old_nullable != self.new_nullable

    @property
    def changed(self) -> bool:
        """Whether the type, nullability or value list differs."""
        return bool(self.type_category or self.nullability_changed or self.values_added or self.values_removed)


def compare_columns(old: ColumnDef, new: ColumnDef) -> DefinitionDiff:
    """
    Compare two column definitions (type family, length, precision, nullability, value list).

    Parameters
    ----------
    old, new : ColumnDef
        The column before and after; names are not compared.

    Returns
    -------
    DefinitionDiff
        The comparison.
    """
    added: tuple[str, ...] = ()
    removed: tuple[str, ...] = ()
    if old.coded and new.coded:
        added = tuple(v for v in new.values if v not in old.values)
        removed = tuple(v for v in old.values if v not in new.values)
    return DefinitionDiff(old.sql_type, new.sql_type, _type_category(old, new), old.nullable, new.nullable,
                          added, removed)


# ---------------------------------------------------------------- diff result


@dataclass(frozen=True)
class ColumnRef:
    """A column by table and name."""

    table: str
    column: str


@dataclass(frozen=True)
class TableRenameCandidate:
    """Removed and added tables sharing a key element NumericCode. Only a candidate."""

    numeric_code: str
    old: str
    new: str


@dataclass(frozen=True)
class RenameCandidate:
    """
    A removed and an added column of one table sharing an attribute NumericCode and the same coded flag.

    Only a candidate: both columns also stay in ``added_columns`` / ``removed_columns``. ``comparison`` is the pair
    compared as a surviving column, i.e. what changes if the rename is accepted.
    """

    table: str
    numeric_code: str
    old: str
    new: str
    comparison: DefinitionDiff


@dataclass(frozen=True)
class Toggle:
    """
    A pair sharing an attribute NumericCode whose coded flag differs (coded ``<Name>Id`` <-> plain ``<Name>``).

    Never also a rename candidate. ``direction`` is ``"plain_to_coded"`` or ``"coded_to_plain"``. ``comparison`` is
    the pair compared as a surviving column (its value-list fields are empty: only one side is coded). ``old`` and
    ``new`` are equal in the rare case that a same-named column changes its coded flag.
    """

    table: str
    numeric_code: str | None
    old: str
    new: str
    direction: str
    comparison: DefinitionDiff


@dataclass(frozen=True)
class TypeChange:
    """A type change on a column that survives under the same name; ``category`` as in ``DefinitionDiff``."""

    table: str
    column: str
    old_type: str
    new_type: str
    category: str


@dataclass(frozen=True)
class NullabilityChange:
    """A nullability change on a surviving column."""

    table: str
    column: str
    old_nullable: bool
    new_nullable: bool


@dataclass(frozen=True)
class ValueListChange:
    """Values added to or removed from the list of a surviving coded column."""

    table: str
    column: str
    added: tuple[str, ...]
    removed: tuple[str, ...]


@dataclass(frozen=True, kw_only=True)
class ColumnDiff:
    """
    Column-level classification (the part shared by a whole diff and a table pair).

    Attributes
    ----------
    added_columns, removed_columns : tuple[ColumnRef, ...]
        Complete lists: every column whose name exists on one side only (case-sensitive), including those that
        also appear as candidates or toggles.
    rename_candidates : tuple[RenameCandidate, ...]
        Removed/added pairs with equal attribute NumericCode and equal coded flag. A NumericCode matching several
        columns yields every pair.
    toggles : tuple[Toggle, ...]
        Same match with a differing coded flag.
    type_changes, nullability_changes, value_list_changes
        Changes on columns that survive under the same name. Candidates and toggles are not repeated here; their
        pair changes are in their ``comparison``.
    """

    added_columns: tuple[ColumnRef, ...] = ()
    removed_columns: tuple[ColumnRef, ...] = ()
    rename_candidates: tuple[RenameCandidate, ...] = ()
    toggles: tuple[Toggle, ...] = ()
    type_changes: tuple[TypeChange, ...] = ()
    nullability_changes: tuple[NullabilityChange, ...] = ()
    value_list_changes: tuple[ValueListChange, ...] = ()


@dataclass(frozen=True, kw_only=True)
class MigrationDiff(ColumnDiff):
    """
    The classified difference between two snapshots.

    Column-level lists (inherited) cover tables present in both snapshots under the same name. Columns of added or
    removed tables are not listed individually.

    Attributes
    ----------
    added_tables, removed_tables : tuple[str, ...]
        Tables on one side only (case-sensitive), sorted.
    table_rename_candidates : tuple[TableRenameCandidate, ...]
        Removed/added table pairs with equal key element NumericCode (only candidates; both stay in the raw
        lists). If one is accepted, ``diff_table_pair`` classifies its columns.
    fk_added, fk_removed : tuple[ForeignKey, ...]
        Foreign keys on one side only, over all tables (including those of added or removed tables; filter on
        ``ForeignKey.table``), sorted by table and name.
    """

    added_tables: tuple[str, ...] = ()
    removed_tables: tuple[str, ...] = ()
    table_rename_candidates: tuple[TableRenameCandidate, ...] = ()
    fk_added: tuple[ForeignKey, ...] = ()
    fk_removed: tuple[ForeignKey, ...] = ()

    @property
    def has_changes(self) -> bool:
        """Whether any list is non-empty."""
        return any(getattr(self, f.name) for f in fields(self))


# ---------------------------------------------------------------- snapshotting


def _flags(phi_allowed: bool, clean: bool, include_lookup: bool, include_patient_hash: bool) -> tuple[str, ...]:
    flags = canonical_build_flags(clean=clean, include_lookup=include_lookup,
                                  include_patient_hash=include_patient_hash, phi_allowed=phi_allowed)
    return tuple(filter(None, flags.split(",")))


def _column_def(table: str, column) -> ColumnDef:
    text = column.column_creation_text
    match = _COLUMN_RE.match(text)
    if match is None:
        raise ValueError(f"Unparseable generated column text in table '{table}': {text!r}")
    sql_type = match.group("type")
    family, length, precision, scale = parse_sql_type(sql_type)
    if isinstance(column, AttributeToSQLColumn):
        attribute = column.attribute
        values = tuple(dict.fromkeys(str(v) for v in attribute.standard_values_list))
        numeric_code, coded, source = attribute.numeric_code, bool(values), "attribute"
    else:
        numeric_code, coded, values, source = None, False, (), "relationship"
    return ColumnDef(name=match.group("name"), text=text, sql_type=sql_type, family=family, length=length,
                     precision=precision, scale=scale, nullable=match.group("null") == "NULL",
                     default=match.group("default"), numeric_code=numeric_code, coded=coded, values=values,
                     source=source)


def snapshot_model(model: O3DataModel, *, phi_allowed: bool = False, clean: bool = False,
                   include_lookup: bool = False, include_patient_hash: bool = False) -> SchemaSnapshot:
    """
    Snapshot an O3 model through the SQL generator (MSSQL).

    Parameters
    ----------
    model : O3DataModel
        The model, already built (with ``clean`` applied if wanted).
    phi_allowed : bool
        The PHI flag; it changes the nullability of some columns.
    clean : bool
        Recorded only: the model must have been built with it (see ``snapshot_schema``).
    include_lookup, include_patient_hash : bool
        Recorded only: they add py_o3-owned tables, which are outside the diff.

    Returns
    -------
    SchemaSnapshot
        One ``TableSnapshot`` per key element.

    Raises
    ------
    ValueError
        On a duplicate table name, a duplicate column name within a table, or an unparseable generated column.
    """
    tables: dict[str, TableSnapshot] = {}
    for element in model.key_elements.values():
        creator = KeyElementTableCreator(_DIALECT, element, phi_allowed=phi_allowed)
        creator.sql_table()  # public way to populate creator.columns (it builds them when empty)
        name = creator.table_name
        columns = tuple(_column_def(name, c) for c in creator.columns)
        if name in tables:
            raise ValueError(f"duplicate table '{name}'")
        names = [c.name for c in columns]
        if len(set(names)) != len(names):
            dup = next(n for n in names if names.count(n) > 1)
            raise ValueError(f"duplicate column '{dup}' in table '{name}'")
        fks = {}
        for rel in element.child_of_relationships:
            fk = ForeignKeysConstraints(rel, _DIALECT)
            fks[fk.fk_name] = ForeignKey(fk.fk_name, fk.subject_table_name, fk.predicate_table_name,
                                         fk.column_creation_text)
        tables[name] = TableSnapshot(name, element.numeric_code, columns, tuple(fks.values()))
    schema_file = model.json_file.name if model.json_file is not None else None
    return SchemaSnapshot(tables, _flags(phi_allowed, clean, include_lookup, include_patient_hash), schema_file)


def snapshot_schema(path: str | Path, *, phi_allowed: bool = False, clean: bool = False,
                    include_lookup: bool = False, include_patient_hash: bool = False) -> SchemaSnapshot:
    """
    Read an O3 JSON schema and snapshot it; see ``snapshot_model`` for the flags.

    Parameters
    ----------
    path : str | Path
        The O3 JSON schema file.

    Returns
    -------
    SchemaSnapshot
        The snapshot, with ``schema_file`` set to the file's basename.
    """
    model = O3DataModel(str(path), clean=clean)
    return snapshot_model(model, phi_allowed=phi_allowed, clean=clean, include_lookup=include_lookup,
                          include_patient_hash=include_patient_hash)


# ---------------------------------------------------------------- classification


def _toggle(table: str, old: ColumnDef, new: ColumnDef, code: str | None) -> Toggle:
    direction = "plain_to_coded" if new.coded else "coded_to_plain"
    return Toggle(table, code, old.name, new.name, direction, compare_columns(old, new))


def diff_table_pair(old: TableSnapshot, new: TableSnapshot) -> ColumnDiff:
    """
    Classify the columns of one table pair (the same table, or an old/new pair of an accepted table rename).

    Parameters
    ----------
    old, new : TableSnapshot
        The table before and after. ``table`` fields in the result carry ``new.name``.

    Returns
    -------
    ColumnDiff
        Column-level classification; foreign keys are not included.
    """
    old_cols = {c.name: c for c in old.columns}
    new_cols = {c.name: c for c in new.columns}
    added = [c for c in new.columns if c.name not in old_cols]
    removed = [c for c in old.columns if c.name not in new_cols]
    table = new.name

    renames: list[RenameCandidate] = []
    toggles: list[Toggle] = []
    for r in removed:
        for a in added:
            if not r.numeric_code or r.numeric_code != a.numeric_code:
                continue
            if r.coded != a.coded:
                toggles.append(_toggle(table, r, a, r.numeric_code))
            else:
                renames.append(RenameCandidate(table, r.numeric_code, r.name, a.name, compare_columns(r, a)))

    type_changes: list[TypeChange] = []
    nullability: list[NullabilityChange] = []
    value_lists: list[ValueListChange] = []
    for name, o in old_cols.items():
        n = new_cols.get(name)
        if n is None:
            continue
        if o.coded != n.coded:
            toggles.append(_toggle(table, o, n, o.numeric_code))
            continue
        cmp = compare_columns(o, n)
        if cmp.type_category:
            type_changes.append(TypeChange(table, name, cmp.old_type, cmp.new_type, cmp.type_category))
        if cmp.nullability_changed:
            nullability.append(NullabilityChange(table, name, o.nullable, n.nullable))
        if cmp.values_added or cmp.values_removed:
            value_lists.append(ValueListChange(table, name, cmp.values_added, cmp.values_removed))

    return ColumnDiff(
        added_columns=tuple(ColumnRef(table, c.name) for c in added),
        removed_columns=tuple(ColumnRef(old.name, c.name) for c in removed),
        rename_candidates=tuple(renames), toggles=tuple(toggles), type_changes=tuple(type_changes),
        nullability_changes=tuple(nullability), value_list_changes=tuple(value_lists),
    )


def classify_diff(old: SchemaSnapshot, new: SchemaSnapshot) -> MigrationDiff:
    """
    Classify the difference between two snapshots.

    Names are compared case-sensitively. Nothing is decided here: rename candidates and toggles overlay the complete
    added/removed lists, and each carries the comparison of its pair as if applied. Results are deterministic
    (tables sorted by name, columns in the new/old snapshot's emission order).

    Parameters
    ----------
    old, new : SchemaSnapshot
        Snapshots taken with the same build flags.

    Returns
    -------
    MigrationDiff
        The classification.

    Raises
    ------
    ValueError
        If the snapshots' build flags differ.
    """
    if old.build_flags != new.build_flags:
        raise ValueError(f"build flags differ: {old.build_flags} vs {new.build_flags}")
    added_tables = tuple(sorted(set(new.tables) - set(old.tables)))
    removed_tables = tuple(sorted(set(old.tables) - set(new.tables)))
    table_candidates = tuple(
        TableRenameCandidate(old.tables[r].numeric_code, r, a)
        for r in removed_tables for a in added_tables
        if old.tables[r].numeric_code and old.tables[r].numeric_code == new.tables[a].numeric_code
    )

    merged: dict[str, list] = {f.name: [] for f in fields(ColumnDiff)}
    for name in sorted(set(old.tables) & set(new.tables)):
        part = diff_table_pair(old.tables[name], new.tables[name])
        for f in merged:
            merged[f].extend(getattr(part, f))

    old_fks = {fk for t in old.tables.values() for fk in t.foreign_keys}
    new_fks = {fk for t in new.tables.values() for fk in t.foreign_keys}
    by_table_name = lambda fk: (fk.table, fk.name)  # noqa: E731
    return MigrationDiff(
        added_tables=added_tables, removed_tables=removed_tables, table_rename_candidates=table_candidates,
        fk_added=tuple(sorted(new_fks - old_fks, key=by_table_name)),
        fk_removed=tuple(sorted(old_fks - new_fks, key=by_table_name)),
        **{f: tuple(v) for f, v in merged.items()},
    )


__all__ = [
    "ColumnDef", "ColumnDiff", "ColumnRef", "DefinitionDiff", "ForeignKey", "MigrationDiff", "NullabilityChange",
    "RenameCandidate", "SchemaSnapshot", "TableRenameCandidate", "TableSnapshot", "Toggle", "TypeChange",
    "ValueListChange", "classify_diff", "compare_columns", "diff_table_pair", "parse_sql_type", "snapshot_model",
    "snapshot_schema",
]

if __name__ == "__main__":
    pass
