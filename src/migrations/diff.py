"""Schema snapshot and diff classifier for O3 migrations (data only, no SQL emission).

``snapshot_model`` / ``snapshot_schema`` turn an O3 model into per-table column definitions taken from the SQL
generator itself (``KeyElementTableCreator``, ``AttributeToSQLColumn``, ``ForeignKeysConstraints``, MSSQL), so a
snapshot equals what a fresh build emits. Column fields come from each generator's structured ``column_spec``, not
from parsing its DDL text, so the text format can change without changing the snapshot. ``classify_diff`` compares
two snapshots and sorts every difference into a kind. The diff never decides a rename: NumericCode matches are only
ever *candidates*, and every candidate or toggle carries the comparison of its old/new pair as if it had been
applied.

Scope: O3 key-element tables only. The identity column, ``HistoryUser`` and the period columns are the same in
every table and are not in the snapshot. py_o3-owned tables (``StandardValuesLookup``, ``PatientIdentifierHash``,
``DVHIngestSource``, ``O3SchemaVersion``) are outside the diff.
"""
from __future__ import annotations

import re
from dataclasses import dataclass, fields, replace
from pathlib import Path

from api.data_model import O3DataModel
from api.workflow import canonical_build_flags
from base.o3_standard_value import is_coded
from helpers.enums import SupportedSQLServers
from helpers.string_helpers import leave_only_letters_numbers_or_underscore
from sql.column_spec import render_column
from sql.data_model_to_sql.attribute_to_column import AttributeToSQLColumn
from sql.data_model_to_sql.foreign_keys import (
    LOOKUP_TABLE_NAME,
    CodedForeignKey,
    ForeignKeysConstraints,
    parent_foreign_key_name,
    parent_foreign_key_text,
    value_table_name,
)
from sql.data_model_to_sql.table_generator import KeyElementTableCreator
from sql.dialect import ColumnGenerator

_DIALECT = SupportedSQLServers.MSSQL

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
        ``True`` for ``NULL``. A multi entry is always ``True`` (its values live in a value table, which cannot
        enforce "at least one"); ``required`` carries the attribute's own rule.
    default : str | None
        The DEFAULT expression text (e.g. ``'='``), or ``None``.
    numeric_code : str | None
        The attribute's NumericCode; ``None`` for relationship (foreign key) columns.
    coded : bool
        Whether the column stores an O3 code: ``base.o3_standard_value.is_coded`` of the attribute (a value list with
        at least one entry that is not a placeholder). The ``<Name>Id`` suffix follows the broader naming predicate, so
        a column of placeholders only has ``values`` and ``codes`` but is not coded.
    values : tuple[str, ...]
        The value list: raw O3 value names, in schema order. Empty unless the attribute has standard values (a
        placeholder-only column lists its placeholders and is not coded). A decisions file names values by these names;
        a coded column stores the matching ``codes`` entry.
    source : str
        ``"attribute"`` or ``"relationship"``.
    codes : tuple[str, ...]
        The NumericCode of each ``values`` entry, index-parallel, spelled as ``StandardValuesLookup`` stores it
        (sanitized like the lookup rows). The list is deduplicated by (name, code) pair, so a raw release that gives
        one name two codes keeps both. Value-list comparisons and membership checks use the codes.
    multi : bool
        Whether the attribute is stored in a value table (``is_multi_coded``, #270) instead of in this column. The
        entry stays a column of the parent table's snapshot, at the attribute's position, so toggles, removals,
        renames and decisions keep working per (table, column). Always ``False`` while the multi-value switch is off.
    required : bool
        Only for a multi entry: ``AttributeToSQLColumn.required``, whether the current nullability rule would make the
        column NOT NULL. ``False`` on every other entry. A change in ``required`` alone is not a diff item.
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
    codes: tuple[str, ...] = ()
    multi: bool = False
    required: bool = False


@dataclass(frozen=True)
class ForeignKey:
    """
    A foreign key as the generator emits it: a relationship FK (``ForeignKeysConstraints``), the FK from a coded
    column to ``StandardValuesLookup (NumericCode)`` (``CodedForeignKey``), or, for a multi entry, the two FKs of its
    value table (lookup and parent, ``parent_foreign_key_text``).

    Attributes
    ----------
    name : str
        Constraint name (``fk_<subject>_<predicate>``, or ``coded_foreign_key_name`` for a coded column).
    table : str
        The referencing (subject) table; a multi entry's two FKs name its value table.
    referenced_table : str
        The referenced (predicate) table; ``StandardValuesLookup`` for a coded column.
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
        The table's foreign keys (it is the subject): the relationship FKs, then one FK to ``StandardValuesLookup``
        per coded column. A multi entry adds two, both with ``table`` = its value table: the lookup FK and the parent
        FK (they are listed here, under the parent, like the table's other FKs).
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


class SnapshotError(ValueError):
    """
    A schema snapshot holds a column definition that is not index-parallel.

    Its ``values`` and ``codes`` differ in length. Snapshots built from a schema file always carry one code per
    value, so this means a hand-built or damaged definition. It subclasses ``ValueError``, so a caller that catches
    ``ValueError`` is unaffected.

    Attributes
    ----------
    args : tuple[str, ...]
        The message: the column name and the two counts, never a value or a code.

    See Also
    --------
    value_codes : Raises it when a coded column's values and codes differ in length.
    find_relabels : Raises it through the code index.
    """


def _check_parallel(column: ColumnDef) -> None:
    """Raise ``SnapshotError`` (naming the column and the two counts only) unless ``values`` and ``codes`` pair up."""
    if len(column.values) != len(column.codes):
        raise SnapshotError(f"column {column.name} has {len(column.values)} value(s) but {len(column.codes)} code(s)")


def value_codes(column: ColumnDef, name: str) -> tuple[str, ...]:
    """
    The distinct codes a coded column's value list gives one value name.

    A decisions file names values by their human-readable name; the column stores the code. Normally the result has
    one code; it is empty for a name the list does not hold and longer than one for an ambiguous name (a raw release
    that lists one name under two codes).

    Parameters
    ----------
    column : ColumnDef
        A coded column definition with ``values`` and ``codes`` index-parallel.
    name : str
        The value name, matched exactly.

    Returns
    -------
    tuple[str, ...]
        The codes in list order.

    Raises
    ------
    SnapshotError
        If ``values`` and ``codes`` differ in length (a hand-built definition without codes); the message names the
        column only.
    """
    _check_parallel(column)
    return tuple(dict.fromkeys(c for v, c in zip(column.values, column.codes, strict=True) if v == name))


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
        Value-list difference as NumericCodes (a value whose name changes but whose code stays is not a change);
        only filled when both columns are coded.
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

    The value lists are compared by NumericCode: a changed name under an unchanged code is a relabel (``find_relabels``),
    not a list change. A multi entry (``multi``) stores its values in a value table, so when either side is multi no
    type change is reported and the nullability is taken from the old side (nullability and type belong to the column
    a multi entry does not have).

    Parameters
    ----------
    old, new : ColumnDef
        The column before and after; names are not compared.

    Returns
    -------
    DefinitionDiff
        The comparison; ``values_added`` and ``values_removed`` hold codes.
    """
    added: tuple[str, ...] = ()
    removed: tuple[str, ...] = ()
    if old.coded and new.coded:
        added = tuple(dict.fromkeys(c for c in new.codes if c not in old.codes))
        removed = tuple(dict.fromkeys(c for c in old.codes if c not in new.codes))
    if old.multi or new.multi:
        return DefinitionDiff(old.sql_type, new.sql_type, None, old.nullable, old.nullable, added, removed)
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
    compared as a surviving column, i.e. what changes if the rename is accepted. ``old_multi`` / ``new_multi`` say
    whether a side is a multi entry; a pair with one multi side would be a rename and a flip in one step, which
    validation refuses.
    """

    table: str
    numeric_code: str
    old: str
    new: str
    comparison: DefinitionDiff
    old_multi: bool = False
    new_multi: bool = False


@dataclass(frozen=True)
class Toggle:
    """
    A pair sharing an attribute NumericCode whose coded flag differs (coded ``<Name>Id`` <-> plain ``<Name>``).

    Never also a rename candidate. ``direction`` is ``"plain_to_coded"`` or ``"coded_to_plain"``. ``comparison`` is
    the pair compared as a surviving column (its value-list fields are empty: only one side is coded). ``old`` and
    ``new`` are equal in the rare case that a same-named column changes its coded flag. ``old_multi`` / ``new_multi``
    say whether a side is a multi entry (value-table storage); a ``copy`` toggle with a multi side is refused.
    """

    table: str
    numeric_code: str | None
    old: str
    new: str
    direction: str
    comparison: DefinitionDiff
    old_multi: bool = False
    new_multi: bool = False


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
    """NumericCodes added to or removed from the list of a surviving coded column (names are not compared)."""

    table: str
    column: str
    added: tuple[str, ...]
    removed: tuple[str, ...]


@dataclass(frozen=True)
class Flip:
    """
    A coded column that survives under the same name but is single (a column) in one schema and multi (a value table)
    in the other. A new diff category: it needs a decision under the ``flips`` key of the decisions file.

    Never also a type change, nullability change, value-list change, toggle or rename candidate. The value lists are
    given by NumericCode (as the decisions file's ``from_codes`` / ``to_codes``).

    Attributes
    ----------
    table : str
        The table (the new name, as for every column entry).
    column : str
        The column name, the same in both schemas.
    direction : str
        ``"single_to_multi"`` or ``"multi_to_single"``.
    old_codes, new_codes : tuple[str, ...]
        The NumericCode of each value of the old and the new list, in list order.
    """

    table: str
    column: str
    direction: str
    old_codes: tuple[str, ...] = ()
    new_codes: tuple[str, ...] = ()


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
    flips : tuple[Flip, ...]
        Surviving coded columns that are single in one schema and multi in the other. Not repeated in the lists above.
    """

    added_columns: tuple[ColumnRef, ...] = ()
    removed_columns: tuple[ColumnRef, ...] = ()
    rename_candidates: tuple[RenameCandidate, ...] = ()
    toggles: tuple[Toggle, ...] = ()
    type_changes: tuple[TypeChange, ...] = ()
    nullability_changes: tuple[NullabilityChange, ...] = ()
    value_list_changes: tuple[ValueListChange, ...] = ()
    flips: tuple[Flip, ...] = ()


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


@dataclass(frozen=True)
class Relabel:
    """
    A NumericCode present in both snapshots whose lookup row changes: its label or the attribute that lists it.

    Information only: it needs no decision. The ``StandardValuesLookup`` MERGE rewrites the row; stored codes are
    untouched. The attribute is identified by its column (the column name derives from the attribute's string code)
    and the key element by its table.

    Attributes
    ----------
    code : str
        The NumericCode as the lookup stores it.
    old_table, old_column, old_label : str
        Where the code and its label were in the ``from`` snapshot.
    new_table, new_column, new_label : str
        Where the code and its label are in the ``to`` snapshot.
    """

    code: str
    old_table: str
    old_column: str
    old_label: str
    new_table: str
    new_column: str
    new_label: str


def _code_index(snapshot: SchemaSnapshot) -> dict[str, tuple[str, str, str]]:
    """``code -> (table, column, label)`` over every coded column; the first listing of a code wins.

    A column that is not coded (a placeholder-only list) is skipped: its placeholder codes are not stored anywhere.

    Raises
    ------
    SnapshotError
        If a coded column's ``values`` and ``codes`` differ in length (checked explicitly, not through ``zip``).
    """
    index: dict[str, tuple[str, str, str]] = {}
    for table in snapshot.tables.values():
        for column in table.columns:
            if not column.coded:
                continue
            _check_parallel(column)
            for label, code in zip(column.values, column.codes, strict=True):
                index.setdefault(code, (table.name, column.name, label))
    return index


def find_relabels(old: SchemaSnapshot, new: SchemaSnapshot) -> tuple[Relabel, ...]:
    """
    List the codes in both snapshots whose (attribute, label) differs.

    Parameters
    ----------
    old, new : SchemaSnapshot
        The ``from`` and ``to`` snapshots.

    Returns
    -------
    tuple[Relabel, ...]
        One entry per such code, in the ``to`` snapshot's table and column order.

    Raises
    ------
    SnapshotError
        If a snapshot has a coded column whose ``values`` and ``codes`` differ in length.
    """
    before = _code_index(old)
    out = []
    for code, (table, column, label) in _code_index(new).items():
        found = before.get(code)
        if found is not None and found != (table, column, label):
            out.append(Relabel(code, *found, table, column, label))
    return tuple(out)


# ---------------------------------------------------------------- snapshotting


def _flags(phi_allowed: bool, clean: bool, include_lookup: bool, include_patient_hash: bool) -> tuple[str, ...]:
    # include_lookup is accepted and ignored: canonical_build_flags always includes it (every coded column references
    # StandardValuesLookup, #253)
    flags = canonical_build_flags(clean=clean, include_patient_hash=include_patient_hash, phi_allowed=phi_allowed)
    return tuple(filter(None, flags.split(",")))


def _column_def(column: ColumnGenerator) -> ColumnDef:
    spec = column.column_spec
    multi = isinstance(column, AttributeToSQLColumn) and column.is_multi_coded
    text = column.column_creation_text
    if multi:  # the values live in a value table: the entry is a plain nullable column with no DEFAULT (#270 D11)
        spec = replace(spec, nullable=True, default=None)
        text = render_column(spec, column.dialect)
    family, length, precision, scale = parse_sql_type(spec.sql_type)
    if isinstance(column, AttributeToSQLColumn):
        attribute = column.attribute
        # one entry per (name, code) pair, the lookup's own code spelling: a raw release can list one name under two
        # codes, and values and codes must stay index-parallel
        pairs = tuple(dict.fromkeys((str(v), leave_only_letters_numbers_or_underscore(str(v.numeric_code)))
                                    for v in attribute.standard_values_list))
        values, codes = tuple(n for n, _ in pairs), tuple(c for _, c in pairs)
        numeric_code, coded, source = attribute.numeric_code, is_coded(attribute), "attribute"
    else:
        numeric_code, coded, values, codes, source = None, False, (), (), "relationship"
    return ColumnDef(name=spec.name, text=text, sql_type=spec.sql_type, family=family,
                     length=length, precision=precision, scale=scale, nullable=spec.nullable, default=spec.default,
                     numeric_code=numeric_code, coded=coded, values=values, source=source, codes=codes, multi=multi,
                     required=multi and column.required)


def _snapshot_columns(creator: KeyElementTableCreator, element) -> tuple[ColumnDef, ...]:
    """
    The table's generated columns in emission order: foreign key columns, then one entry per attribute.

    ``creator.columns`` leaves out the multi-coded attributes (their values live in a value table), so each is merged
    back at its attribute's position; with the switch off there is none and the columns are the creator's own.
    """
    multi = {id(c.attribute): c for c in creator.multi_coded_attributes}
    if not multi:
        return tuple(_column_def(c) for c in creator.columns)
    attributes = {id(c.attribute): c for c in creator.columns if isinstance(c, AttributeToSQLColumn)}
    columns = [c for c in creator.columns if not isinstance(c, AttributeToSQLColumn)]
    for attribute in element.list_attributes:
        columns.append(multi.get(id(attribute)) or attributes[id(attribute)])
    return tuple(_column_def(c) for c in columns)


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
        Recorded only: they add py_o3-owned tables, which are outside the diff. ``include_lookup`` is deprecated and
        ignored: the flag is always recorded.

    Returns
    -------
    SchemaSnapshot
        One ``TableSnapshot`` per key element.

    Raises
    ------
    ValueError
        On a duplicate table name, a duplicate column name within a table, or an unparseable column type text.
    """
    tables: dict[str, TableSnapshot] = {}
    for element in model.key_elements.values():
        creator = KeyElementTableCreator(_DIALECT, element, phi_allowed=phi_allowed)
        creator.sql_table()  # public way to populate creator.columns (it builds them when empty)
        name = creator.table_name
        columns = _snapshot_columns(creator, element)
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
        for column in columns:  # one FK to the lookup per coded column, named and spelled by the generator
            if column.multi:  # the pair sits on the value table: lookup FK (as coded_columns names it) and parent FK
                value_table = value_table_name(name, column.name)
                coded_fk = CodedForeignKey(value_table, column.name, _DIALECT)
                fks[coded_fk.fk_name] = ForeignKey(coded_fk.fk_name, value_table, LOOKUP_TABLE_NAME,
                                                   coded_fk.column_creation_text)
                parent_name = parent_foreign_key_name(value_table, name, _DIALECT)
                fks[parent_name] = ForeignKey(parent_name, value_table, name,
                                              parent_foreign_key_text(value_table, name, _DIALECT))
            elif column.coded:
                coded_fk = CodedForeignKey(name, column.name, _DIALECT)
                fks[coded_fk.fk_name] = ForeignKey(coded_fk.fk_name, name, LOOKUP_TABLE_NAME,
                                                   coded_fk.column_creation_text)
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
    return Toggle(table, code, old.name, new.name, direction, compare_columns(old, new), old.multi, new.multi)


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
                renames.append(RenameCandidate(table, r.numeric_code, r.name, a.name, compare_columns(r, a),
                                               r.multi, a.multi))

    type_changes: list[TypeChange] = []
    nullability: list[NullabilityChange] = []
    value_lists: list[ValueListChange] = []
    flips: list[Flip] = []
    for name, o in old_cols.items():
        n = new_cols.get(name)
        if n is None:
            continue
        if o.coded != n.coded:
            toggles.append(_toggle(table, o, n, o.numeric_code))
            continue
        if o.multi != n.multi:  # a coded column, single on one side and multi on the other: a flip, not a change
            flips.append(Flip(table, name, "single_to_multi" if n.multi else "multi_to_single", o.codes, n.codes))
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
        nullability_changes=tuple(nullability), value_list_changes=tuple(value_lists), flips=tuple(flips),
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
    "ColumnDef", "ColumnDiff", "ColumnRef", "DefinitionDiff", "Flip", "ForeignKey", "MigrationDiff", "NullabilityChange",
    "Relabel", "RenameCandidate", "SchemaSnapshot", "SnapshotError", "TableRenameCandidate", "TableSnapshot",
    "Toggle", "TypeChange", "ValueListChange", "classify_diff", "compare_columns", "diff_table_pair", "find_relabels",
    "parse_sql_type", "snapshot_model", "snapshot_schema", "value_codes",
]

if __name__ == "__main__":
    pass
