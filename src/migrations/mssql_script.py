"""MSSQL migration script generator for O3 schema migrations (spec: ``docs/specs/2026-12-03-o3-schema-migrations.md``).

``migration_script`` turns a ``ValidatedDecisions`` (task-03) into one sqlcmd script (``GO`` separators) that
migrates a database from the ``from`` schema to the ``to`` schema inside one transaction: DDL, plus two data changes,
the ``StandardValuesLookup`` MERGE and the ``AriaSourceKey`` rows of renamed and dropped tables. No stored O3 value is
rewritten.
``adopt_build_flags_script`` writes the one-off script that adds ``O3SchemaVersion.BuildFlags`` to a database built
before that column existed. ``lookup_refresh_script`` writes the same ``StandardValuesLookup`` MERGE for a database
already on its schema (#56), with no ``O3SchemaVersion`` row; ``add_indexes_script`` adds the foreign key indexes to
such a database. None of these functions writes a file;
``migrations.cli`` wires the CLI.

Script order (every batch after the guard starts with ``IF @@TRANCOUNT = 0 SET NOEXEC ON;``): header (with the
relabel list), guard (ends with the 253-foreign-key check on ``StandardValuesLookup`` and ``BEGIN TRANSACTION``),
pre-checks, ``StandardValuesLookup`` MERGE, FK drops, table renames, table drops, column renames, column DDL,
temporary default drops, new tables, FK adds, then a last batch that counts the foreign keys to
``StandardValuesLookup`` again (a step that leaves more than 253 is rolled back), the version INSERT and ``COMMIT``.
The ``AriaSourceKey`` batch follows the table drops. A closing batch without the prefix, ``SET NOEXEC OFF;``, leaves the
session usable after a stopped script. Every ``sp_rename`` is checked: it reports a failure by its return code only.
A column that stays but whose DEFAULT differs between the schemas gets the ``to`` schema's DEFAULT (``_swap_default``).
The MERGE comes before the FK adds because a coded column's foreign key to ``StandardValuesLookup`` needs the lookup
rows. A coded column stores a NumericCode (#253): membership checks, drift counts and backfill values are in codes,
while a decisions file names values by their human-readable name. A coded <-> plain ``copy`` toggle moves no value: its
pre-check aborts on any non-NULL in the current or history table (no UPDATE, no history row). The script is pure
ASCII: non-ASCII characters in value lists are spliced in with ``NCHAR``. Messages carry table, column, check and
count only, never a stored value.

Multi-coded attributes (#270) live in value tables (``<Parent>_<Column>``, one row per parent row and code), not in a
column of the parent. The step creates the value tables of an added multi column or table (rendered by
``ValueTableCreator``, in the new-tables batch, so their FKs find them), drops a dropped multi column's or parent's
(versioning OFF, then DROP of the table and its history) and leaves every other value table alone: a ``keep`` removal
leaves the table, its history and its parent FK and drops only its lookup FK. Drift counts and pre-checks of a multi
column read the value table and its history; the catalog guard has a row for every value table of the ``from`` schema.
A renamed parent table or a renamed multi column renames the value table, its history table, its PK and the renamed id
or value column (``sp_rename`` with versioning ON); its foreign keys are dropped and re-added under the new names, never
renamed. A flip (the same column single in one schema and multi in the other) and a same-name plain -> multi toggle
decided ``new_empty`` set the old storage aside (a column ``<Column>_pre_<to-stem>``, or a value table, its history and
its PK renamed ``..._pre_<to-stem>`` with its parent FK re-added under the new name); decided ``copy`` it moves no data:
a pre-check aborts on any stored value, and then the old storage is dropped instead. The step refuses a kept or
set-aside value table whose name or constraint name equals an object the step adds, a set-aside name over 128
characters, a kept value table that follows a renamed parent with a name over 128 characters, a rename target (a
renamed table, a renamed, kept or set-aside value table and their history tables and PKs) that equals, ignoring case,
any object present when the renames start, another target, or any object the step adds after the renames (an added
table and its history table, a created value table with its history table and PK, every FK the script adds, a
``DF_mig_<n>`` default; ``_check_rename_targets``), and every message names only tables, columns and counts.

A NOT NULL single column that follows a value table (a multi -> single flip, decided ``new_empty`` or ``copy``, or a
same-name multi -> plain toggle) is added from its ``backfills`` entry as an added NOT NULL column is: ``ADD ... NOT
NULL CONSTRAINT DF_mig_<n> DEFAULT <value> WITH VALUES`` fills every current and history row of the parent, then the
temporary default is dropped (``_add``: a fresh-build default is added unnamed, so no ``DF_mig_<n>`` outlives the step);
a ``nullable`` entry adds it NULL. Without the entry (validation bypassed)
generation raises ``NOT NULL column T.C is added without a backfill value``.
"""
from __future__ import annotations

import dataclasses
import hashlib
import re
from pathlib import Path

from api.data_model import O3DataModel
from api.workflow import create_standard_value_lookup_table, value_table_creators
from helpers.enums import SupportedSQLServers
from helpers.string_helpers import leave_only_letters_numbers_or_underscore
from migrations.decisions import ValidatedDecisions, implied_fk_renames, line_ending_hint
from migrations.diff import (
    CROSS_FAMILY,
    NARROWING,
    ColumnDef,
    ForeignKey,
    SchemaSnapshot,
    SnapshotError,
    compare_columns,
    find_relabels,
    parse_sql_type,
    value_codes,
)
from sql.data_model_to_sql import foreign_keys as fk_module
from sql.data_model_to_sql.foreign_keys import (
    LOOKUP_TABLE_NAME,
    check_lookup_foreign_key_limit,
    coded_columns,
    foreign_key_columns,
    foreign_key_index_name,
    foreign_key_index_text,
    parent_foreign_key_name,
    parent_foreign_key_text,
    value_table_name,
    value_table_parent_column,
    value_table_primary_key_name,
)
from sql.data_model_to_sql.table_generator import KeyElementTableCreator, LookupTableCreator, PatientIdentifierHash
from sql.dialects import get_dialect
from sql.dialects.mssql_dialect import MSSQL_SCHEMA
from sql.owned_tables import ARIA_SOURCE_KEY_CONSTRAINTS, DVHIngestSource

_MSSQL = SupportedSQLServers.MSSQL
_MSSQL_DIALECT = get_dialect(_MSSQL)
PREFIX = "IF @@TRANCOUNT = 0 SET NOEXEC ON;"
HISTORY_USER = "py-o3 migrate"
_BIN2 = "COLLATE Latin1_General_BIN2"
_FLAG_NAMES = ("clean", "include_lookup", "include_patient_hash", "phi_allowed")
_GUARD_ERROR = 50001
_CHECK_ERROR = 50002
_CLOSING_BATCH = "SET NOEXEC OFF;"  # no PREFIX: it must run in a session the prefix switched to NOEXEC
_LOOKUP_FK_COUNT = (f"(SELECT COUNT(*) FROM sys.foreign_keys WHERE referenced_object_id = "
                    f"OBJECT_ID(N'{MSSQL_SCHEMA}.{LOOKUP_TABLE_NAME}'))")
_ROWS_PER_INSERT = 100  # as StandardListTableCreator.insert_commands; a VALUES list is capped at 1000 rows
_DECIDED = (CROSS_FAMILY, NARROWING)


class MigrationScriptError(ValueError):
    """The validated decisions cannot be expressed as a migration script (the generator refuses, nothing is written)."""


# ---------------------------------------------------------------- literals and names


def _q(name: str) -> str:
    """Bracket-quote an identifier."""
    return "[" + name.replace("]", "]]") + "]"


def _t(table: str) -> str:
    """``[dbo].[table]`` (the schema is MSSQL_SCHEMA)."""
    return f"{_q(MSSQL_SCHEMA)}.{_q(table)}"


def _lit(value: str) -> str:
    """
    A T-SQL string literal with single quotes doubled; anything outside printable ASCII is spliced in with ``NCHAR``
    so the script stays pure ASCII (an expression in parentheses in that case). See ``MSSQLDialect.string_literal``.
    """
    return _MSSQL_DIALECT.string_literal(value)


def _in_list(values: tuple[str, ...]) -> str:
    return ", ".join(_lit(v) for v in values)


def _base(sql_type: str) -> str:
    """Lowercase base type name (``varchar(max)`` -> ``varchar``)."""
    return re.match(r"\w+", sql_type.strip()).group().lower()


def _sp_rename(obj: str, new: str, kind: str | None = None) -> str:
    """
    One checked ``sp_rename``. A failed one only returns a code (``XACT_ABORT`` does not see it), so without the check
    a script run without ``sqlcmd -b`` would go on to record the new schema version. The batch must declare ``@rc``.
    """
    kind_text = f", N'{kind}'" if kind else ""
    return (f"EXEC @rc = sp_rename {_lit(obj)}, {_lit(new)}{kind_text};\n"
            f"IF @rc <> 0 THROW {_CHECK_ERROR}, N'a rename failed (see the message above); the step is rolled back', 1;")


def _batch_text(batch: list[str]) -> str:
    return "\n".join(batch)


def _check_flags(build_flags: str) -> None:
    """
    Refuse build flags that ``api.workflow.canonical_build_flags`` could not have produced.

    Every build has ``StandardValuesLookup`` (#253), so ``include_lookup`` is always among the names. Two fixed-text
    messages, each quoting the flag string and nothing else: a string with no ``include_lookup`` token (compared after
    ``strip()``, so ``"clean, include_lookup"`` counts as naming it) is told ``include_lookup`` is required; one that
    names it but is not exactly ``",".join(sorted(set(names)))`` of known names (unsorted, repeated or unknown names,
    empty or padded segments) is told only that it is not canonical.
    """
    names = [n for n in build_flags.split(",") if n]
    if not any(token.strip() == "include_lookup" for token in build_flags.split(",")):
        raise ValueError(f"build flags {build_flags!r} are not canonical: include_lookup is required "
                         f"(use api.workflow.canonical_build_flags)")
    if build_flags != ",".join(sorted(set(names))) or any(n not in _FLAG_NAMES for n in names):
        raise ValueError(f"build flags {build_flags!r} are not canonical (use api.workflow.canonical_build_flags)")


# ---------------------------------------------------------------- conversion pre-check predicates


def _convert_check(old: ColumnDef, new: ColumnDef) -> tuple[str, str] | None:
    """
    The per-family pre-check for converting ``old`` to ``new``: ``(check name, row predicate)`` or ``None`` when no
    stored value can fail (text target of unlimited length). The predicate selects rows that would fail or change.
    """
    e = _q(old.name)
    if new.family == "text":
        if new.length in (None, -1):
            return None
        base = _base(new.sql_type)
        capacity = new.length * 2 if base.startswith("n") else new.length
        wide = "nvarchar(max)" if base.startswith("n") else "varchar(max)"
        # convert to max first: converting to the short type would truncate silently and hide the overflow
        return "convert-length", f"{e} IS NOT NULL AND DATALENGTH(CONVERT({wide}, {e})) > {capacity}"
    if new.family == "binary":
        if new.length in (None, -1):
            return None
        return "convert-length", f"{e} IS NOT NULL AND DATALENGTH({e}) > {new.length}"
    if old.family == "text" and new.family == "guid":
        return "convert-text-to-guid", (f"{e} IS NOT NULL AND (TRY_CONVERT(uniqueidentifier, {e}) IS NULL "
                                        f"OR LEN(LTRIM(RTRIM({e}))) <> 36)")
    if old.family == "text":
        trimmed = f"TRIM(CHAR(9) + CHAR(10) + CHAR(13) + CHAR(32) FROM {e})"
        if new.family == "bit":
            # TRY_CONVERT(bit, ...) turns any non-zero number ('2', '-1') into 1: accept only the four exact spellings
            return "convert-text-to-bit", (f"{e} IS NOT NULL AND (UPPER({trimmed}) NOT IN ('0', '1', 'TRUE', 'FALSE') "
                                           f"OR TRY_CONVERT(bit, {e}) IS NULL)")
        if new.family == "number":
            # '-' and '+' convert to int 0 and extra decimals round: parse exactly, then compare with the stored result
            exact = f"TRY_CONVERT(decimal(38,18), {trimmed})"
            return "convert-text-to-number", (f"{e} IS NOT NULL AND ({exact} IS NULL "
                                              f"OR TRY_CONVERT({new.sql_type}, {e}) IS NULL "
                                              f"OR {exact} <> CONVERT(decimal(38,18), TRY_CONVERT({new.sql_type}, {e})))")
        blank = f"LEN({trimmed}) = 0"
        return "convert-text-to-value", f"{e} IS NOT NULL AND (TRY_CONVERT({new.sql_type}, {e}) IS NULL OR {blank})"
    return "convert-round-trip", (f"{e} IS NOT NULL AND (TRY_CONVERT({new.sql_type}, {e}) IS NULL "
                                  f"OR CONVERT({old.sql_type}, TRY_CONVERT({new.sql_type}, {e})) <> {e})")


def _target_codes(col: ColumnDef) -> tuple[str, ...]:
    """The distinct codes of a coded column's value list; refuses a definition whose codes do not match its values."""
    if not col.values or len(col.values) != len(col.codes):
        raise MigrationScriptError(f"column {col.name} has {len(col.values)} value(s) and {len(col.codes)} code(s): "
                                   f"a coded column needs one code per value")
    return tuple(dict.fromkeys(col.codes))


def _membership(old: ColumnDef, new: ColumnDef) -> str:
    """
    Rows whose stored value (as text) is not in the target code list; BIN2 so a case-only difference counts.

    Precondition: both columns are coded. A coded column stores codes, so the target is always the code list of
    ``new``; a coded <-> plain copy never reaches here (its pre-check aborts on any stored value instead).

    Raises
    ------
    MigrationScriptError
        If ``old`` is not coded (a caller bug, refused explicitly because ``assert`` is stripped by ``python -O``), or
        ``new`` has no value list or one code per value is missing (``_target_codes``).
    """
    if not old.coded:
        raise MigrationScriptError(f"column {old.name} is not coded: a membership check compares stored codes with a "
                                   f"coded target")
    e = _q(old.name)
    source = e if old.family == "text" else f"CONVERT(varchar(max), {e})"
    allowed = _target_codes(new)
    return f"{e} IS NOT NULL AND {source} {_BIN2} NOT IN ({_in_list(allowed)})"


def _backfill_literal(col: ColumnDef, value: str) -> str:
    """The literal a backfill stores: the value's code for a coded column (the decisions file names it), else itself."""
    if not col.coded:
        return _lit(value)
    try:
        codes = value_codes(col, value)
    except SnapshotError as exc:
        raise MigrationScriptError(str(exc)) from exc
    if len(codes) != 1:
        raise MigrationScriptError(f"backfill value of {col.name} {'is ambiguous' if codes else 'is not in the list'}: "
                                   f"the target value list must give it exactly one code")
    return _lit(codes[0])


def _num(value: int | None) -> str:
    return "NULL" if value is None else str(value)


def _guard_row(table: str, col: ColumnDef | None) -> str:
    """One row of the guard's expected catalog: table only (``col`` is ``None``) or column type, length, nullability."""
    if col is None:
        return f"({_lit(table)}, NULL, NULL, NULL, NULL, NULL, NULL)"
    base = _base(col.sql_type)
    _, length, precision, scale = parse_sql_type(col.sql_type)
    size = None
    if base in ("varchar", "char", "varbinary", "binary"):
        size = length
    elif base in ("nvarchar", "nchar"):
        size = -1 if length == -1 else length * 2
    prec, sc = (precision, scale) if base in ("decimal", "numeric") else (None, None)
    return (f"({_lit(table)}, {_lit(col.name)}, {_lit(base)}, {_num(size)}, {_num(prec)}, {_num(sc)}, "
            f"{1 if col.nullable else 0})")


def _version_guard(sha256: str, build_flags: str, schema: str) -> list[str]:
    """
    Guard lines that ``THROW`` unless the newest ``O3SchemaVersion`` row records ``sha256`` and ``build_flags``.

    ``schema`` says in the message what the SHA-256 identifies, for example "the schema this script migrates from".
    """
    # the guard's N'dbo' / dbo.O3SchemaVersion literals are MSSQL_SCHEMA spelled out in T-SQL
    return [
        "SET XACT_ABORT ON;",
        "DECLARE @msg nvarchar(2048), @sha varchar(64), @flags varchar(256), @bad nvarchar(max);",
        "IF NOT EXISTS (SELECT 1 FROM sys.tables WHERE name = N'O3SchemaVersion' AND schema_id = SCHEMA_ID(N'dbo'))",
        f"    THROW {_GUARD_ERROR}, N'guard: table O3SchemaVersion not found', 1;",
        "IF NOT EXISTS (SELECT 1 FROM sys.columns WHERE object_id = OBJECT_ID(N'dbo.O3SchemaVersion') "
        "AND name = N'BuildFlags')",
        f"    THROW {_GUARD_ERROR}, N'guard: O3SchemaVersion has no BuildFlags column (run the "
        f"--adopt-build-flags script first)', 1;",
        # dynamic SQL: a static reference to a missing column would fail at compile time, before the THROW above
        "EXEC sp_executesql N'SELECT TOP (1) @sha = SchemaSha256, @flags = BuildFlags FROM dbo.O3SchemaVersion "
        "ORDER BY O3SchemaVersionId DESC;', N'@sha varchar(64) OUTPUT, @flags varchar(256) OUTPUT', "
        "@sha OUTPUT, @flags OUTPUT;",
        f"IF @sha IS NULL OR @sha <> {_lit(sha256)}",
        f"    THROW {_GUARD_ERROR}, N'guard: the newest O3SchemaVersion row is not {schema} (SHA-256 differs)', 1;",
        f"IF @flags <> {_lit(build_flags)}",
        f"    THROW {_GUARD_ERROR}, N'guard: the database build flags differ from the flags this script was "
        f"generated with', 1;",
    ]


# the generated CREATE TABLE and foreign key statements name no schema, so they would land in another default schema
_DEFAULT_SCHEMA_GUARD = (
    f"IF SCHEMA_NAME() <> N'{MSSQL_SCHEMA}'",
    f"    THROW {_GUARD_ERROR}, N'guard: the default schema of this login is not {MSSQL_SCHEMA}', 1;",
)


def _catalog_guard(rows: list[str]) -> list[str]:
    """Guard lines that ``THROW`` unless the database catalog matches every ``_guard_row`` in ``rows``."""
    lines = ["DECLARE @exp TABLE (T nvarchar(128) NOT NULL, C nvarchar(128) NULL, Ty nvarchar(128) NULL, Len int NULL, "
             "Prec int NULL, Sc int NULL, Nul bit NULL);"]
    for i in range(0, len(rows), _ROWS_PER_INSERT):
        lines.append("INSERT INTO @exp (T, C, Ty, Len, Prec, Sc, Nul) VALUES\n"
                     + ",\n".join(rows[i:i + _ROWS_PER_INSERT]) + ";")
    join = (f"FROM @exp e LEFT JOIN sys.tables t ON t.name {_BIN2} = e.T {_BIN2} AND t.schema_id = SCHEMA_ID(N'dbo')")
    lines += [
        f"SELECT @bad = STRING_AGG(CAST(e.T AS nvarchar(max)), N', ') {join}",
        "    LEFT JOIN sys.tables h ON h.object_id = t.history_table_id",
        f"    WHERE e.C IS NULL AND (t.object_id IS NULL OR t.temporal_type <> 2 "
        f"OR h.name {_BIN2} <> (e.T + N'History') {_BIN2});",
        "IF @bad IS NOT NULL",
        f"BEGIN SET @msg = LEFT(CONCAT(N'guard: table missing or not system-versioned with its <Table>History: ', "
        f"@bad), 2000); THROW {_GUARD_ERROR}, @msg, 1; END;",
        f"SELECT @bad = STRING_AGG(CAST(e.T + N'.' + e.C AS nvarchar(max)), N', ') {join}",
        f"    LEFT JOIN sys.columns c ON c.object_id = t.object_id AND c.name {_BIN2} = e.C {_BIN2}",
        "    LEFT JOIN sys.types ty ON ty.user_type_id = c.user_type_id",
        "    WHERE e.C IS NOT NULL AND (c.column_id IS NULL OR ty.name <> e.Ty OR c.is_nullable <> e.Nul",
        "        OR (e.Len IS NOT NULL AND c.max_length <> e.Len)",
        "        OR (e.Prec IS NOT NULL AND (c.precision <> e.Prec OR c.scale <> e.Sc)));",
        "IF @bad IS NOT NULL",
        f"BEGIN SET @msg = LEFT(CONCAT(N'guard: column missing or its type, length or nullability differs from the "
        f"from schema: ', @bad), 2000); THROW {_GUARD_ERROR}, @msg, 1; END;",
    ]
    return lines


def _lookup_fk_guard() -> list[str]:
    """
    Guard lines (before ``BEGIN TRANSACTION``): ``THROW`` unless at most 253 foreign keys reference the lookup.

    SQL Server cannot MERGE into a table that more than 253 foreign keys reference (Msg 10927). The MERGE runs before
    any foreign key is dropped, so the count here is the count the MERGE sees. The limit is read through the
    ``foreign_keys`` module at call time. The inline ``IF (SELECT COUNT(*) ...)`` declares no variable, so the
    pre-check batch (``DECLARE @n int``) stays the only batch that does.
    """
    limit = fk_module.MSSQL_MAX_LOOKUP_FOREIGN_KEYS
    return [f"IF {_LOOKUP_FK_COUNT} > {limit}",
            f"    THROW {_GUARD_ERROR}, N'guard: more than {limit} foreign keys reference {LOOKUP_TABLE_NAME}; "
            f"SQL Server cannot MERGE into it', 1;"]


def _lookup_fk_recheck() -> list[str]:
    """
    Lines for the last batch, after the foreign key adds: ``THROW`` unless at most 253 foreign keys reference the lookup.

    The next refresh or migration MERGEs into the lookup and stops at its guard above the limit; this check stops the
    step instead, and ``XACT_ABORT`` (set in the guard batch) rolls the transaction back.
    """
    limit = fk_module.MSSQL_MAX_LOOKUP_FOREIGN_KEYS
    return [f"IF {_LOOKUP_FK_COUNT} > {limit}",
            f"    THROW {_CHECK_ERROR}, N'guard: after this step more than {limit} foreign keys reference "
            f"{LOOKUP_TABLE_NAME}; the step is rolled back', 1;"]


def _kept_lookup_fks(snapshot: SchemaSnapshot, kept_tables: set[str] | frozenset[str]) -> int:
    """
    The number of foreign keys to ``StandardValuesLookup`` that ``kept_tables`` carry in ``snapshot``.

    A table the decisions file keeps is left alone by the step and is not in the ``to`` model, so its coded foreign
    keys still reference the lookup after the step, on top of the ``to`` model's own.

    Parameters
    ----------
    snapshot : SchemaSnapshot
        The ``from`` snapshot.
    kept_tables : set[str] | frozenset[str]
        The names of the tables whose removal decision is ``keep``.

    Returns
    -------
    int
        Every foreign key on those tables that references the lookup.
    """
    return sum(1 for name in kept_tables for fk in snapshot.tables[name].foreign_keys
               if fk.referenced_table == LOOKUP_TABLE_NAME)


def _lookup_merge_lines(model: O3DataModel, referencing: int = 0) -> list[str]:
    """
    The ``StandardValuesLookup`` MERGE batch (no prefix) that makes the table match ``model``'s value lists.

    ``referencing`` is the larger of two counts of foreign keys to the lookup: the count at MERGE time (a migration
    MERGEs before it drops the ``from`` schema's coded foreign keys, so every one of them still references it) and
    the count after the step (the ``model``'s coded columns plus the coded foreign keys of the tables the step keeps).
    The limit check uses the larger of it and the ``model``'s own coded-column count.
    """
    try:  # one row per NumericCode (#20): the creator drops repeated rows and refuses a code used by two values
        items = create_standard_value_lookup_table(model, _MSSQL).items
        # SQL Server cannot MERGE into a table that more than 253 foreign keys reference: refuse before any script text
        check_lookup_foreign_key_limit(max(len(coded_columns(model, _MSSQL)), referencing), _MSSQL)
    except ValueError as exc:
        raise MigrationScriptError(str(exc)) from exc
    rows: dict[str, tuple[str, str, str, str]] = {}
    for x in items:  # codes get the sanitizer StandardListTableCreator.insert_commands applies; names stay raw
        code = leave_only_letters_numbers_or_underscore(str(x.numeric_code))
        rows[code] = (leave_only_letters_numbers_or_underscore(x.key_element.string_code),
                      leave_only_letters_numbers_or_underscore(x.attribute.string_code),
                      x.value_name, code)
    user = _lit(HISTORY_USER)
    columns = LookupTableCreator(_MSSQL, []).static_columns  # @src types are the built lookup's (#255)
    lines = [f"DECLARE @src TABLE ({columns['key_element']}, {columns['attribute']}, "
             f"{columns['standard_value_item']}, {columns['numeric_code']} PRIMARY KEY);"]
    values = ["(" + ", ".join(_lit(v) for v in row) + ")" for row in rows.values()]
    for i in range(0, len(values), _ROWS_PER_INSERT):
        lines.append("INSERT INTO @src (KeyElement, Attribute, StandardValueItemName, NumericCode) VALUES\n"
                     + ",\n".join(values[i:i + _ROWS_PER_INSERT]) + ";")
    differs = " OR ".join(f"t.{c} {_BIN2} <> s.{c} {_BIN2}" for c in ("KeyElement", "Attribute", "StandardValueItemName"))
    lines += [
        f"MERGE {_t('StandardValuesLookup')} AS t",
        "USING @src AS s ON t.NumericCode = s.NumericCode",
        f"WHEN MATCHED AND (t.ActiveFlag = 0 OR {differs}) THEN",
        f"    UPDATE SET KeyElement = s.KeyElement, Attribute = s.Attribute, "
        f"StandardValueItemName = s.StandardValueItemName, ActiveFlag = 1, HistoryUser = {user}",
        "WHEN NOT MATCHED BY TARGET THEN",
        "    INSERT (KeyElement, Attribute, StandardValueItemName, NumericCode, HistoryUser)",
        f"    VALUES (s.KeyElement, s.Attribute, s.StandardValueItemName, s.NumericCode, {user})",
        "WHEN NOT MATCHED BY SOURCE AND t.ActiveFlag = 1 THEN",
        f"    UPDATE SET ActiveFlag = 0, HistoryUser = {user};",
    ]
    return lines


def _owned_object_names() -> tuple[tuple[str, str], ...]:
    """
    ``(kind, name)`` of every py_o3-owned object outside the schema snapshot, in a fixed order.

    Kinds: ``table``, ``history table``, ``foreign key``, ``constraint``. The rename-target check compares against
    all of them whatever the build flags say (``PatientIdentifierHash``, its history table and its foreign key
    included), so a database built with the other flags is still covered. Names come from the creators and constants
    that emit them; ``AK_NumericCode``, ``O3SchemaVersion`` and ``AriaSourceKey`` are literals (as in
    ``_check_value_table_names``), each pinned equal to the generated DDL by a test. ``O3SchemaVersion`` and
    ``AriaSourceKey`` have no history table.
    """
    lookup = LookupTableCreator(_MSSQL, [])
    dvh = DVHIngestSource(_MSSQL)
    patient_hash = PatientIdentifierHash(_MSSQL, "PatientIdentifierHash")
    owned: list[tuple[str, str]] = []
    for table in (lookup.table_name, dvh.table_name, patient_hash.table_name):
        owned += [("table", table), ("history table", f"{table}History")]
    owned += [("table", "O3SchemaVersion"), ("table", "AriaSourceKey")]
    owned += [("foreign key", dvh.foreign_key_name), ("foreign key", patient_hash.foreign_key_name)]
    owned += [("constraint", name) for name in ("AK_NumericCode", *ARIA_SOURCE_KEY_CONSTRAINTS)]
    return tuple(owned)


# ---------------------------------------------------------------- the builder


class _Builder:
    """Plans every change of one migration step, then renders the batches."""

    def __init__(self, validated: ValidatedDecisions, build_flags: str, schemas_dir: str | Path | None) -> None:
        _check_flags(build_flags)
        if build_flags != ",".join(validated.new.build_flags):
            raise ValueError(f"build flags {build_flags!r} differ from those the decisions were validated with "
                             f"({','.join(validated.new.build_flags)!r})")
        self.v = validated
        self.old, self.new, self.diff = validated.old, validated.new, validated.diff
        self.flags = build_flags
        self.flag_set = {n for n in build_flags.split(",") if n}
        self.schemas_dir = schemas_dir
        d = validated.decisions
        self.stem = Path(d["to"]["file"]).stem
        renames = d.get("renames") or {}
        self.table_renames = {e["from"]: e["to"] for e in renames.get("tables") or [] if e.get("decision") == "rename"}
        self.old_of = {new: old for old, new in self.table_renames.items()}
        self.col_renames = [(e["table"], e["from"], e["to"]) for e in renames.get("columns") or []
                            if e.get("decision") == "rename"]
        self.toggle_decision = {(e["table"], e["from"], e["to"]): e["decision"] for e in d.get("toggles") or []}
        self.flip_decision = {(e["table"], e["column"]): e["decision"] for e in d.get("flips") or []}
        self.type_decision = {(e["table"], e["column"]): e["decision"] for e in d.get("type_changes") or []}
        self.removal = {(e["table"], e["column"]): e["decision"] for e in d.get("removals") or []}
        backfills = d.get("backfills") or []
        self.backfill = {(e["table"], e["column"]): e["value"] for e in backfills if "value" in e}
        self.nullable_adds = {(e["table"], e["column"]) for e in backfills if e.get("nullable") is True}
        self.dropped_tables = [t for (t, c), dec in self.removal.items() if c is None and dec == "drop"]
        self.kept_tables = {t for (t, c), dec in self.removal.items() if c is None and dec == "keep"}
        self._old_cols = {(t.name, c.name): c for t in self.old.tables.values() for c in t.columns}
        self._new_cols = {(t.name, c.name): c for t in self.new.tables.values() for c in t.columns}
        # value tables (#270): value table name -> (parent table, multi entry), one per multi entry of each snapshot
        self._old_vts = {value_table_name(t, c.name): (t, c) for (t, _), c in self._old_cols.items() if c.multi}
        self.created_vts: dict[str, tuple[str, ColumnDef]] = {}
        self.dropped_vts: list[str] = []  # a dropped multi column's table and every value table of a dropped parent
        self.kept_vts: set[str] = set()  # value tables of a multi column whose removal decision is keep
        self.aside_vts: set[str] = set()  # value tables a multi -> single flip or toggle (new_empty) sets aside
        self.extra_fk_adds: list[ForeignKey] = []  # parent FKs re-added under a renamed or set-aside value table
        self._vt_renames: list[tuple[str, str]] = []  # (old, new) name of every value table the step renames
        self._vt_column_renames: dict[tuple[str, str], str] = {}  # (old parent, old column) -> new column, multi only
        self._model: O3DataModel | None = None
        self._defaults = 0

        self.guard_tables: set[str] = set()
        self.guard_columns: dict[tuple[str, str], ColumnDef] = {}
        self.touched: set[str] = set()  # old and new names of every table the script changes
        self.checks: list[str] = []
        self.locked: list[str] = []  # current tables the pre-checks read, locked until COMMIT
        self.warnings: list[str] = []
        self.rename_tables: list[str] = []
        self.rename_columns: list[str] = []
        self.ddl_alter: list[str] = []
        self.ddl_drop: list[str] = []
        self.ddl_add: list[str] = []
        self.ddl_defaults: list[str] = []
        self.default_swaps: list[str] = []
        self.source_key_rows: list[str] = []  # AriaSourceKey rows that name a dropped or renamed table
        self._plan()

    # -- lookups

    def _old_name(self, table: str) -> str:
        return self.old_of.get(table, table)

    def _oc(self, table: str, name: str) -> ColumnDef:
        return self._old_cols[(self._old_name(table), name)]

    def _nc(self, table: str, name: str) -> ColumnDef:
        return self._new_cols[(table, name)]

    @staticmethod
    def _stored(table: str, col: ColumnDef) -> tuple[str, str]:
        """
        The ``(table, column)`` that holds the stored values of ``col``, a column of ``table`` (the name in the schema
        the data is in): the value table and its value column (the column keeps its name) for a multi entry, else the
        pair itself. Every pre-check and drift count reads through it.
        """
        return (value_table_name(table, col.name), col.name) if col.multi else (table, col.name)

    @staticmethod
    def _identity(name: str) -> ColumnDef:
        """An ``int NOT NULL`` id column that the snapshot does not list (a table's PK, a value table's parent id)."""
        return ColumnDef(name=name, text="", sql_type="int", family="number", length=None, precision=10, scale=0,
                         nullable=False, default=None, numeric_code=None, coded=False, values=(), source="attribute")

    def _touch(self, table: str) -> None:
        self.touched.update((table, self._old_name(table)))

    def _expect(self, table: str, col: ColumnDef) -> None:
        old_table = self._old_name(table)
        self.guard_tables.add(old_table)
        self.guard_columns[(old_table, col.name)] = col

    def _df(self) -> str:
        self._defaults += 1
        return f"DF_mig_{self._defaults}"

    def _no_default(self, table: str, col: ColumnDef, what: str) -> None:
        if col.default is not None:
            raise MigrationScriptError(f"{what} of {table}.{col.name} is not supported: the column has a DEFAULT "
                                       f"constraint (the generator does not emit one for a column that changes)")

    # -- pre-check emission

    def _count(self, table: str, column: str, check: str, cond: str) -> None:
        if table not in self.locked:
            self.locked.append(table)
        for scope, name in (("current", table), ("history", f"{table}History")):
            message = _lit(f"pre-check {check} failed: {table}.{column} ({scope}): ")
            self.checks.append(f"SELECT @n = COUNT(*) FROM {_t(name)} WHERE {cond};")
            self.checks.append(f"IF @n > 0 BEGIN SET @msg = CONCAT({message}, @n, N' row(s)'); "
                               f"THROW {_CHECK_ERROR}, @msg, 1; END;")

    # -- per-change planning

    def _plan(self) -> None:
        produced: set[tuple[str, str]] = set()
        for name, (parent, col) in self._old_vts.items():  # the guard expects every value table of the from schema
            self.guard_tables.add(name)
            parent_column = value_table_parent_column(parent)
            self.guard_columns[(name, parent_column)] = self._identity(parent_column)
            self.guard_columns[(name, col.name)] = dataclasses.replace(col, nullable=False)
        for table, old_name, new_name in self.col_renames:
            old_col, new_col = self._oc(table, old_name), self._nc(table, new_name)
            produced.add((table, new_name))
            if old_col.multi or new_col.multi:  # the values are in a value table: nothing in the parent is renamed
                if old_col.multi != new_col.multi:  # decisions refuse it (a rename and a flip); fail closed anyway
                    raise MigrationScriptError(f"rename of {table}.{old_name} -> {new_name} changes the column between "
                                               f"single and multi storage (a rename and a flip in one step)")
                self._vt_column_renames[(self._old_name(table), old_name)] = new_name
                continue
            if self.type_decision.get((table, new_name)) == "new_empty":
                self._aside(table, old_col)
                self._add(table, new_col)
            else:
                self._rename(table, old_col, new_name)
                self._convert(table, old_col, new_col, copy=False)
        for toggle in self.diff.toggles:
            decision = self.toggle_decision[(toggle.table, toggle.old, toggle.new)]
            new_col = self._nc(toggle.table, toggle.new)
            produced.add((toggle.table, toggle.new))
            if toggle.old == toggle.new:  # same-name plain <-> multi (decisions refuses every other same-name toggle)
                old_col = self._oc(toggle.table, toggle.old)
                if decision != "new_empty" or not (old_col.multi or new_col.multi):
                    raise MigrationScriptError(f"toggle {toggle.table}.{toggle.old} keeps its name: only a plain <-> "
                                               f"multi toggle decided new_empty can be scripted")
                self._retire(toggle.table, old_col, copy=False)
                self._add(toggle.table, new_col)  # a NOT NULL target takes its backfills value
            elif decision == "copy":
                old_col = self._oc(toggle.table, toggle.old)
                self._rename(toggle.table, old_col, toggle.new)
                self._convert(toggle.table, old_col, new_col, copy=True)
            else:  # new_empty: the old column follows its removals entry
                self._add(toggle.table, new_col)
        flat = dict.fromkeys([(c.table, c.column) for c in self.diff.type_changes]
                             + [(c.table, c.column) for c in self.diff.nullability_changes])
        for table, column in flat:
            old_col, new_col = self._oc(table, column), self._nc(table, column)
            if self.type_decision.get((table, column)) == "new_empty":
                self._aside(table, old_col)
                self._add(table, new_col)
                produced.add((table, column))
            else:
                self._convert(table, old_col, new_col, copy=False)
        for (table, column), decision in self.removal.items():
            if column is None:
                continue
            old_col = self._oc(table, column)
            if old_col.multi:  # the column is a value table, not a column of the parent: nothing changes in the parent
                name = value_table_name(self._old_name(table), column)
                if decision == "drop":
                    self.dropped_vts.append(name)
                else:
                    self.kept_vts.add(name)
                continue
            self._expect(table, old_col)
            self._touch(table)
            if decision == "drop":
                self._no_default(table, old_col, "dropping the column")
                self.ddl_drop.append(f"ALTER TABLE {_t(table)} DROP COLUMN {_q(column)};")
            elif not old_col.nullable:
                self._no_default(table, old_col, "relaxing the column")
                self.ddl_alter.append(self._alter(table, column, old_col.sql_type, True))
        for ref in self.diff.added_columns:
            if (ref.table, ref.column) not in produced:
                self._add(ref.table, self._nc(ref.table, ref.column))
        for old_name, new_name in self.table_renames.items():
            self.touched.update((old_name, new_name))
            self.guard_tables.add(old_name)
            pk = self._identity(f"{old_name}Id")  # the identity column the script renames (not in the snapshot)
            self.guard_columns[(old_name, pk.name)] = pk
            self.rename_tables.append(_sp_rename(_t(old_name), new_name))
            self.rename_tables.append(_sp_rename(_t(old_name + "History"), new_name + "History"))
            self.rename_tables.append(_sp_rename(f"{_t(new_name)}.{_q(old_name + 'Id')}", f"{new_name}Id", "COLUMN"))
        for child, old_col, new_col in implied_fk_renames(self.old, self.new, self.table_renames):
            self.touched.add(child)
            self._expect(child, self._old_cols[(child, old_col)])
            self.rename_tables.append(_sp_rename(f"{_t(child)}.{_q(old_col)}", new_col, "COLUMN"))
        for flip in self.diff.flips:
            decision = self.flip_decision.get((flip.table, flip.column))
            if decision not in ("new_empty", "copy"):
                raise MigrationScriptError(f"flip {flip.table}.{flip.column} has no usable decision (new_empty or "
                                           f"copy)")
            old_col, new_col = self._oc(flip.table, flip.column), self._nc(flip.table, flip.column)
            self._retire(flip.table, old_col, copy=decision == "copy")
            self._add(flip.table, new_col)  # a NOT NULL target takes its backfills value
        for table in self.dropped_tables:
            self.touched.add(table)
            self.guard_tables.add(table)
            self.dropped_vts += [name for name, (parent, _) in self._old_vts.items() if parent == table]
        self.dropped_vts = list(dict.fromkeys(self.dropped_vts))
        self._plan_source_keys()
        for (table, column), new_col in self._new_cols.items():
            old_col = self._old_cols.get((self._old_name(table), column))
            # the columns in ``produced`` and ``flat`` were handled above (_convert swaps the DEFAULT, _add sets it)
            if (old_col is not None and (table, column) not in produced and (table, column) not in flat
                    and not old_col.multi and not new_col.multi):
                self._swap_default(table, old_col, new_col)
        for table in self.diff.added_tables:
            for col in self.new.tables[table].columns:
                if col.multi:
                    self.created_vts[value_table_name(table, col.name)] = (table, col)
        self._plan_value_tables()
        self._drift()

    def _plan_source_keys(self) -> None:
        """
        ``AriaSourceKey`` names the O3 table of each loaded row: rename it with the table, delete it with a dropped one.

        Without this ``load-aria`` would insert every row of a renamed table again. The table is optional: a database
        built before it existed has none. The deletes come first, so no rename meets a dropped table's rows.
        """
        found = f"IF OBJECT_ID(N'{MSSQL_SCHEMA}.AriaSourceKey', N'U') IS NOT NULL"
        rows = _t("AriaSourceKey")
        self.source_key_rows += [f"{found} DELETE FROM {rows} WHERE O3Table = {_lit(t)};" for t in self.dropped_tables]
        self.source_key_rows += [f"{found} UPDATE {rows} SET O3Table = {_lit(new)} WHERE O3Table = {_lit(old)};"
                                 for old, new in self.table_renames.items()]

    def _swap_default(self, table: str, old_col: ColumnDef, new_col: ColumnDef) -> None:
        """
        Give a column that stays the ``to`` schema's DEFAULT; stored values do not change.

        A fresh build leaves the constraint unnamed, so the script looks its name up when it runs.
        """
        if old_col.default == new_col.default:
            return
        self._expect(table, old_col)
        if old_col.default is not None:
            declare = "DECLARE @df nvarchar(max);"
            if declare not in self.default_swaps:
                self.default_swaps.append(declare)
            self.default_swaps += [
                "SET @df = NULL;",
                f"SELECT @df = {_lit(f'ALTER TABLE {_t(table)} DROP CONSTRAINT ')} + QUOTENAME(d.name) "
                f"FROM sys.default_constraints d JOIN sys.columns c ON c.default_object_id = d.object_id "
                f"WHERE c.object_id = OBJECT_ID({_lit(_t(table))}) AND c.name = {_lit(new_col.name)};",
                "IF @df IS NOT NULL EXEC sp_executesql @df;",
            ]
        if new_col.default is not None:
            self.default_swaps.append(f"ALTER TABLE {_t(table)} ADD DEFAULT {new_col.default} FOR {_q(new_col.name)};")

    def _retire(self, table: str, old_col: ColumnDef, *, copy: bool) -> None:
        """
        Plan what happens to the old storage of a column that is single in one schema and multi in the other.

        ``table`` is the new table name; the old storage is under ``_old_name(table)``. ``copy`` moves no data: a
        pre-check aborts on any stored value (a non-NULL parent column, or any value row, in the current or the history
        table), then the old storage is dropped. Otherwise it is set aside: a column is renamed ``<Column>_pre_<stem>``
        and made nullable, a value table is renamed (see ``_plan_value_tables``). Nothing is written or destroyed.
        """
        old_table = self._old_name(table)
        stored_table, stored_column = self._stored(old_table, old_col)
        if copy:
            cond = "1 = 1" if old_col.multi else f"{_q(old_col.name)} IS NOT NULL"
            self._count(stored_table, stored_column, "flip-copy", cond)
        if old_col.multi:
            if copy:
                self.dropped_vts.append(stored_table)
            else:
                self.aside_vts.add(stored_table)
        elif copy:
            self._expect(table, old_col)
            self._touch(table)
            self._no_default(table, old_col, "dropping the column")
            self.ddl_drop.append(f"ALTER TABLE {_t(table)} DROP COLUMN {_q(old_col.name)};")
        else:
            self._aside(table, old_col)

    @staticmethod
    def _object_names(table: str) -> tuple[str, str, str]:
        """The value table's own objects: the table, its history table and its primary key (``PK_<table>``)."""
        return table, f"{table}History", value_table_primary_key_name(table, _MSSQL)

    @classmethod
    def _over_long(cls, table: str, fk_name: str) -> str | None:
        """
        The first object of a value table over 128 characters, as the message names it, or ``None``.

        The order is the table, its history table, its primary key, then its parent foreign key ``fk_name`` (of
        ``table`` to its parent); the primary key is shorter than the history table, so it is never first.
        """
        objects = zip(("table", "history table", "primary key", "foreign key"), (*cls._object_names(table), fk_name),
                      strict=True)
        return next((what for what, obj in objects if len(obj) > 128), None)

    def _plan_value_tables(self) -> None:
        """
        Give every value table of the ``from`` schema its one fate and emit the renames (``rename_tables``).

        A table the step drops (a dropped column or parent, a ``copy`` flip) is left under its old name: the DROP batch
        runs after the renames and names it as it is. A value table of a kept whole table is left alone. Every other
        value table is renamed when its parent table or its column is renamed, or set aside by a flip (the table, its
        history table and its PK, ``<name>_pre_<to-stem>``): one ``sp_rename`` per object, straight to the final name,
        with versioning ON. A value table that a ``keep`` removal leaves behind follows its parent's rename like a kept
        column does. Foreign keys are never renamed: the old ones are dropped (``foreign_keys``) and a parent FK is
        re-added under the final names here. Refuses a set-aside name, or a kept value table's name under a renamed
        parent, over 128 characters; then a kept or set-aside name equal to one the step adds; then, once every rename
        is planned, a rename target equal to an object present when the renames start, to another target or to an
        object the step adds after the renames: an added table or created value table with its history table (and
        the value table's PK), an added foreign key, a ``DF_mig_<n>`` default (``_check_rename_targets``).
        """
        kept_names: dict[str, str] = {}  # lower-cased name -> description, of objects that stay or are set aside
        added_names: dict[str, str] = {}  # lower-cased name -> description, of objects the step adds or renames to
        for name, (parent, col) in self._old_vts.items():
            if name in self.dropped_vts:
                continue
            if parent in self.kept_tables:  # left alone, with both its FKs
                self._note(kept_names, f"kept value table {name}", self._object_names(name))
                self._note(kept_names, f"kept value table {name}",
                           tuple(fk.name for fk in self.old.tables[parent].foreign_keys if fk.table == name))
                continue
            new_parent = self.table_renames.get(parent, parent)
            new_col = self._vt_column_renames.get((parent, col.name), col.name)
            target = value_table_name(new_parent, new_col)
            aside = name in self.aside_vts
            if aside:
                target = f"{target}_pre_{self.stem}"
            fk_name = parent_foreign_key_name(target, new_parent, _MSSQL)
            if aside:
                if not re.fullmatch(r"[A-Za-z0-9_]+", self.stem):
                    # the set-aside parent FK is written unquoted, like every FK the DDL renders
                    raise MigrationScriptError(f"cannot set aside the value table of {parent}.{col.name}: the to-schema "
                                               f"file name stem must hold only letters, digits and underscores")
                too_long = self._over_long(target, fk_name)
                if too_long:
                    raise MigrationScriptError(f"the set-aside {too_long} name for {parent}.{col.name} exceeds 128 "
                                               f"characters")
            elif name in self.kept_vts and new_parent != parent:
                # a kept table follows its parent under names a fresh build would give it (and a fresh build has no 128
                # check), so refuse here what SQL Server would reject at run time
                too_long = self._over_long(target, fk_name)
                if too_long:
                    raise MigrationScriptError(f"the kept {too_long} name for {new_parent}.{new_col} exceeds 128 "
                                               f"characters (its parent {parent} is renamed)")
            if target != name:
                self._rename_value_table(name, target, parent, new_parent, col.name, new_col)
            if aside or (name in self.kept_vts and new_parent != parent):
                self.extra_fk_adds.append(ForeignKey(fk_name, target, new_parent,
                                                     parent_foreign_key_text(target, new_parent, _MSSQL)))
            if aside:
                self._note(kept_names, f"set-aside value table {target}", (*self._object_names(target), fk_name))
            elif name in self.kept_vts:
                self._note(kept_names, f"kept value table {target}", (*self._object_names(target), fk_name))
            elif target != name:
                self._note(added_names, f"renamed value table {target}", self._object_names(target))
        for table in self.diff.added_tables:
            self._note(added_names, f"added table {table}", (table, f"{table}History"))
        for table in self.table_renames.values():
            self._note(added_names, f"renamed table {table}", (table, f"{table}History"))
        for name in self.created_vts:
            self._note(added_names, f"added value table {name}", self._object_names(name))
        for fk in self.diff.fk_added:
            self._note(added_names, f"added foreign key {fk.name}", (fk.name,))
        for lowered, description in kept_names.items():
            if lowered in added_names:
                raise MigrationScriptError(f"{description} and {added_names[lowered]} would have the same object name "
                                           f"{lowered!r}: SQL Server object names are schema-wide and compare ignoring "
                                           f"case")
        self._check_rename_targets()

    def _rename_targets(self) -> list[tuple[str, str, str]]:
        """
        ``(description, new name, its own old name)`` of every object the rename batch gives a new name, in a fixed
        order: each renamed table and its history table, then each renamed value table's table, history table and PK (a
        value table set aside by a flip, kept or following its parent alike), in the order of the ``from`` schema's
        value tables.
        """
        targets: list[tuple[str, str, str]] = []
        for old, new in self.table_renames.items():
            targets += [(f"renamed table {new}", new, old), (f"history table of renamed table {new}", f"{new}History",
                                                            f"{old}History")]
        for old, new in self._vt_renames:
            what = "set-aside" if old in self.aside_vts else "renamed"
            kinds = ("", "history table of ", "primary key of ")
            targets += [(f"{kind}{what} value table {new}", after, before)
                        for kind, before, after in zip(kinds, self._object_names(old), self._object_names(new),
                                                       strict=True)]
        return targets

    def _check_rename_targets(self) -> None:
        """
        Refuse a rename target that equals, ignoring case, an object present when the rename batch starts, another
        target, or an object the step adds after the renames.

        The batch runs after the FK drops and before the DROP batch, and its order is not simulated (conservative): a
        target is compared with every table and history table of the ``from`` schema (the ones the step later drops
        too), every value table of it with its history table and PK (a renamed one under its old name), every FK the
        drops batch leaves, the py_o3-owned objects (``_owned_object_names``, whatever the build flags), every other
        target, and every object the step adds: each added table and its history table, each created value table with
        its history table and PK, every FK the script adds (``foreign_keys()[1]``: the re-adds of a touched or kept
        table too, which ``diff.fk_added`` lacks) and the ``DF_mig_<n>`` defaults. Only a target's own old name is not
        compared with the present objects, so a case-only rename is fine. ``diff.py`` pairs removed and added names
        exactly, so these collisions come by case or across kinds. Each target is checked in the order of
        ``_rename_targets``: present, then another target, then an added object; the first target with a match
        raises ``MigrationScriptError`` naming both objects.
        """
        targets = self._rename_targets()
        if not targets:
            return
        present: dict[str, str] = {}  # lower-cased name -> description, the first object that has it

        def have(description: str, name: str) -> None:
            present.setdefault(name.lower(), description)

        for table in self.old.tables:
            have(f"existing table {table}", table)
            have(f"existing history table of table {table}", f"{table}History")
        for name in self._old_vts:
            table, history, pk = self._object_names(name)
            have(f"existing value table {table}", table)
            have(f"existing history table of value table {name}", history)
            have(f"existing primary key of value table {name}", pk)
        drops, fk_adds = self.foreign_keys()
        dropped = set(drops)
        for table in self.old.tables.values():
            for fk in table.foreign_keys:
                if fk not in dropped:
                    have(f"existing foreign key {fk.name}", fk.name)
        for kind, name in _owned_object_names():
            have(f"py_o3 {kind} {name}", name)
        added: dict[str, str] = {}  # lower-cased name -> description, the first object the step adds with it
        for table in self.diff.added_tables:
            self._note(added, f"added table {table}", (table,))
            self._note(added, f"history table of added table {table}", (f"{table}History",))
        for name in self.created_vts:
            for kind, obj in zip(("added value table ", "history table of added value table ",
                                  "primary key of added value table "), self._object_names(name), strict=True):
                self._note(added, f"{kind}{name}", (obj,))
        for fk in fk_adds:
            self._note(added, f"added foreign key {fk.name}", (fk.name,))
        for n in range(1, self._defaults + 1):
            self._note(added, f"added default constraint DF_mig_{n}", (f"DF_mig_{n}",))
        claimed: dict[str, str] = {}
        for description, name, own_old in targets:
            lowered = name.lower()
            other = None if lowered == own_old.lower() else present.get(lowered)
            other = other or claimed.get(lowered)
            if other:
                raise MigrationScriptError(f"{description} and {other} would have the same object name {lowered!r}: "
                                           f"SQL Server object names are schema-wide and compare ignoring case, and "
                                           f"the renames run before any table is dropped")
            if lowered in added:
                raise MigrationScriptError(f"{description} and {added[lowered]} would have the same object name "
                                           f"{lowered!r}: SQL Server object names are schema-wide and compare "
                                           f"ignoring case, and the step adds that object after the renames")
            claimed[lowered] = description

    @staticmethod
    def _note(registry: dict[str, str], description: str, names: tuple[str, ...]) -> None:
        for name in names:
            registry.setdefault(name.lower(), description)

    def _rename_value_table(self, old: str, new: str, old_parent: str, new_parent: str, old_col: str,
                            new_col: str) -> None:
        """``sp_rename`` of a value table, its history table, its PK, then its parent id and value columns."""
        old_pk, new_pk = self._object_names(old)[2], self._object_names(new)[2]
        self._vt_renames.append((old, new))
        self.rename_tables += [
            _sp_rename(_t(old), new),
            _sp_rename(_t(old + "History"), new + "History"),
            _sp_rename(_t(old_pk), new_pk, "OBJECT"),
        ]
        for before, after in ((value_table_parent_column(old_parent), value_table_parent_column(new_parent)),
                              (old_col, new_col)):
            if before != after:
                self.rename_tables.append(_sp_rename(f"{_t(new)}.{_q(before)}", after, "COLUMN"))

    @staticmethod
    def _alter(table: str, column: str, sql_type: str, nullable: bool) -> str:
        return f"ALTER TABLE {_t(table)} ALTER COLUMN {_q(column)} {sql_type} {'NULL' if nullable else 'NOT NULL'};"

    def _rename(self, table: str, old_col: ColumnDef, new_name: str) -> None:
        self._touch(table)
        self._expect(table, old_col)
        self.rename_columns.append(_sp_rename(f"{_t(table)}.{_q(old_col.name)}", new_name, "COLUMN"))

    def _aside(self, table: str, old_col: ColumnDef) -> None:
        """Rename the old column aside (``<Column>_pre_<to-stem>``) and make it nullable; nothing is destroyed."""
        aside = f"{old_col.name}_pre_{self.stem}"
        if len(aside) > 128:
            raise MigrationScriptError(f"aside column name for {table}.{old_col.name} exceeds 128 characters")
        self._rename(table, old_col, aside)
        if not old_col.nullable:
            self._no_default(table, old_col, "renaming aside")
            self.ddl_alter.append(self._alter(table, aside, old_col.sql_type, True))

    def _convert(self, table: str, old_col: ColumnDef, new_col: ColumnDef, *, copy: bool) -> None:
        """ALTER COLUMN to the new definition (after any rename) plus the pre-checks the change needs."""
        comparison = compare_columns(old_col, new_col)
        category = comparison.type_category
        alter = category is not None or comparison.nullability_changed
        old_table = self._old_name(table)
        if alter:
            self._touch(table)
            self._expect(table, old_col)
            self._no_default(table, old_col, "altering the column")
            self._no_default(table, new_col, "altering the column")
        if copy and old_col.coded != new_col.coded:
            # a coded column stores a code and a plain one a value name; the script never UPDATEs an O3 row, so a
            # stored value cannot be translated and none may cross: abort unless the column is all NULL, in the current
            # and the history table. That makes the membership and conversion checks below unnecessary for this copy.
            self._count(*self._stored(old_table, old_col), "coded-plain-copy", f"{_q(old_col.name)} IS NOT NULL")
        elif category in _DECIDED:
            check = _convert_check(old_col, new_col)
            if check is None:
                self.checks.append(f"-- {old_table}.{old_col.name}: converts to {new_col.sql_type}, which has no length "
                                   f"limit; nothing to check")
            else:
                self._count(*self._stored(old_table, old_col), check[0], check[1])
        if new_col.coded and (copy or category in _DECIDED) and old_col.coded == new_col.coded:
            self._count(*self._stored(old_table, old_col), "membership", _membership(old_col, new_col))
        if old_col.nullable and not new_col.nullable:
            self._count(*self._stored(old_table, old_col), "not-null", f"{_q(old_col.name)} IS NULL")
        if alter:
            self.ddl_alter.append(self._alter(table, new_col.name, new_col.sql_type, new_col.nullable))
        else:
            self._swap_default(table, old_col, new_col)

    def _add(self, table: str, col: ColumnDef) -> None:
        if col.multi:  # a value table, created with the new tables; the parent gets no column
            self.created_vts[value_table_name(table, col.name)] = (table, col)
            return
        self._touch(table)
        if col.nullable:
            self.ddl_add.append(f"ALTER TABLE {_t(table)} ADD {col.text};")
            return
        if (table, col.name) in self.nullable_adds:
            # #26: no Unknown-like member, so existing rows stay NULL (no WITH VALUES); new writes still supply it
            self.ddl_add.append(f"ALTER TABLE {_t(table)} ADD {_q(col.name)} {col.sql_type} NULL;")
            if col.default:
                self.ddl_defaults.append(f"ALTER TABLE {_t(table)} ADD DEFAULT {col.default} FOR {_q(col.name)};")
            return
        if (table, col.name) not in self.backfill:
            raise MigrationScriptError(f"NOT NULL column {table}.{col.name} is added without a backfill value")
        value = _backfill_literal(col, self.backfill[(table, col.name)])
        # A kept default is unnamed, as in a fresh build; a DF_mig_<n> name never outlives its step (#284), so a later
        # step can use it again.
        if col.default == value:
            self.ddl_add.append(f"ALTER TABLE {_t(table)} ADD {_q(col.name)} {col.sql_type} NOT NULL DEFAULT {value} "
                                f"WITH VALUES;")
            return
        constraint = self._df()
        self.ddl_add.append(f"ALTER TABLE {_t(table)} ADD {_q(col.name)} {col.sql_type} NOT NULL CONSTRAINT "
                            f"{constraint} DEFAULT {value} WITH VALUES;")
        self.ddl_defaults.append(f"ALTER TABLE {_t(table)} DROP CONSTRAINT {constraint};")
        if col.default:
            self.ddl_defaults.append(f"ALTER TABLE {_t(table)} ADD DEFAULT {col.default} FOR {_q(col.name)};")

    def _drift(self) -> None:
        """
        Warning-only counts of stored values (current and history) that the target value list no longer holds.

        A coded column present in both schemas gets these warnings for its values, and a coded -> coded rename gets
        drift warnings only, like a same-name column: no membership check (``_convert`` adds one only for a copy or a
        decided type change). The warning names the column by its pre-rename name.
        """
        source = {(t, n): o for t, o, n in self.col_renames}
        for table in self.new.tables.values():
            old_table = self._old_name(table.name)
            if old_table not in self.old.tables:
                continue
            for col in table.columns:
                if not col.coded:
                    continue
                old_col = self._old_cols.get((old_table, source.get((table.name, col.name), col.name)))
                if old_col is None or not old_col.coded or old_col.multi != col.multi:  # a flip is not a drift
                    continue
                read_table, read_column = self._stored(old_table, old_col)  # a multi column is read in its value table
                e = _q(read_column)
                cond = f"{e} IS NOT NULL AND {e} {_BIN2} NOT IN ({_in_list(_target_codes(col))})"
                tail = _lit(" stored value(s) not in the target value list")
                for scope, name in (("current", read_table), ("history", f"{read_table}History")):
                    message = _lit(f"warning drift: {read_table}.{read_column} ({scope}): ")
                    self.warnings.append(f"SELECT @n = COUNT(*) FROM {_t(name)} WHERE {cond};")
                    self.warnings.append(f"IF @n > 0 PRINT CONCAT({message}, @n, {tail});")

    # -- foreign keys

    def _owned_fks(self) -> list[ForeignKey]:
        owned = [ForeignKey("fk_DVHIngestSource_DVHCurve", "DVHIngestSource", "DVHCurve",
                            DVHIngestSource(_MSSQL).foreign_key)]
        if "include_patient_hash" in self.flag_set:
            owned.append(ForeignKey("fk_PatientIdentifierHash_Patient", "PatientIdentifierHash", "Patient",
                                    PatientIdentifierHash(_MSSQL, "PatientIdentifierHash").foreign_key))
        return owned

    def _value_table_fk(self, fk: ForeignKey, removed: bool, drops: list[ForeignKey]) -> None:
        """
        Plan one FK of an existing value table (#270): append it to ``drops`` or leave it alone (re-adds are planned
        elsewhere: ``fk_added``, ``extra_fk_adds``).

        A value table is not touched by a changed parent (the parent's identity column does not change), so its FKs
        are not dropped and re-added with the parent's. The two FKs go only with a ``from``-schema FK that the ``to``
        schema lacks (``removed``): a dropped column or parent, a column or parent that is renamed (the new FKs are in
        ``fk_added``), a flipped column, or the lookup FK of a kept column. The parent FK of a kept column stays by an
        explicit branch (the table, its history and that FK stay, the lookup FK is dropped, as a kept column's FK is
        today) unless its parent table is renamed: then it is dropped here and ``_plan_value_tables`` re-adds it under
        the new names. Both FKs of a value table of a kept parent table stay.
        """
        parent = self._old_vts[fk.table][0]
        if parent in self.kept_tables:
            return
        if fk.table in self.kept_vts:
            if fk.referenced_table == LOOKUP_TABLE_NAME or parent in self.table_renames:
                drops.append(fk)  # the parent FK of a value table that follows a renamed parent is re-added
            return
        if removed:
            drops.append(fk)

    def foreign_keys(self) -> tuple[list[ForeignKey], list[ForeignKey]]:
        """``(FKs to drop, FKs to add)``: those touching a changed table or gone from the target, then the target's."""
        removed = set(self.diff.fk_removed)
        renamed_old = set(self.table_renames)
        new_fks = {fk.name: fk for t in self.new.tables.values() for fk in t.foreign_keys}
        drops: list[ForeignKey] = []
        adds: dict[str, ForeignKey] = {fk.name: fk for fk in [*self.diff.fk_added, *self.extra_fk_adds]}
        for fk in [f for t in self.old.tables.values() for f in t.foreign_keys] + self._owned_fks():
            if fk.table in self._old_vts:  # a value table's FK (it is a key of no snapshot table)
                self._value_table_fk(fk, fk in removed, drops)
                continue
            hit = fk.table in self.touched or fk.referenced_table in self.touched
            if fk.table in self.kept_tables:
                if not hit:
                    continue  # a kept table is left alone
                if fk.referenced_table in renamed_old:
                    raise MigrationScriptError(f"kept table {fk.table} references renamed table {fk.referenced_table}: "
                                               f"not supported")
                drops.append(fk)
                if fk.referenced_table not in self.dropped_tables:  # FKs to removed parents are not re-added
                    adds.setdefault(fk.name, fk)
            elif fk in removed or hit:
                drops.append(fk)
                if fk not in removed:
                    adds.setdefault(fk.name, new_fks.get(fk.name, fk))
        return drops, sorted(adds.values(), key=lambda f: (f.table, f.name))

    @staticmethod
    def _indexed(fks: tuple[ForeignKey, ...], snapshot: SchemaSnapshot) -> list[tuple[str, str]]:
        """
        The indexed (table, column) of every relationship FK in ``fks``.

        A coded column has no index, and neither has a value table's parent id (its primary key starts with it; a
        value table is no key of the snapshot).
        """
        return [(fk.table, f"{fk.referenced_table}Id") for fk in fks
                if fk.table in snapshot.tables and fk.referenced_table != LOOKUP_TABLE_NAME]

    # -- new tables and the lookup MERGE

    def model(self) -> O3DataModel:
        if self._model is None:
            name = self.new.schema_file
            if self.schemas_dir is None or name is None:
                raise MigrationScriptError("the 'to' schema file is needed (new tables, StandardValuesLookup) but "
                                           "schemas_dir was not given")
            path = Path(self.schemas_dir) / name
            recorded = self.v.decisions["to"]["sha256"]
            data = path.read_bytes() if path.is_file() else None
            if data is None or hashlib.sha256(data).hexdigest() != recorded:
                hint = line_ending_hint(data, recorded) if data is not None else ""
                raise MigrationScriptError(f"schema file {name} in schemas_dir is missing or differs from the "
                                           f"decisions file's SHA-256{hint}")
            self._model = O3DataModel(str(path), clean="clean" in self.flag_set)
        return self._model

    def new_tables(self) -> list[str]:
        """The CREATE TABLE statements: the added tables, then the value tables the step creates (``ValueTableCreator``)."""
        if not self.diff.added_tables and not self.created_vts:
            return []
        phi = "phi_allowed" in self.flag_set
        creators = {c.table_name: c for c in (KeyElementTableCreator(_MSSQL, ke, phi_allowed=phi)
                                              for ke in self.model().key_elements.values())}
        statements = [creators[name].sql_table().rstrip("\n") for name in self.diff.added_tables]
        if self.created_vts:
            try:  # the model's order (key element, then attribute), as ddl_commands emits them
                value_tables = {c.table_name: c for c in value_table_creators(self.model(), _MSSQL, phi)}
            except ValueError as exc:
                raise MigrationScriptError(str(exc)) from exc
            missing = sorted(set(self.created_vts) - set(value_tables))
            if missing:
                raise MigrationScriptError(f"value table(s) {', '.join(missing)} are in the 'to' snapshot but not in "
                                           f"the 'to' schema file's model")
            statements += [c.sql_table().rstrip("\n") for name, c in value_tables.items() if name in self.created_vts]
        return statements

    def lookup_merge(self) -> list[str]:
        # at MERGE time the FROM schema's coded FKs all still reference the lookup; after the step the TO model's coded
        # columns do, plus the coded FKs of the kept tables (left alone, and not in the TO model)
        old_fks = sum(1 for t in self.old.tables.values() for fk in t.foreign_keys if fk.referenced_table == LOOKUP_TABLE_NAME)
        model = self.model()
        after = len(coded_columns(model, _MSSQL)) + _kept_lookup_fks(self.old, self.kept_tables)
        return _lookup_merge_lines(model, max(old_fks, after))

    # -- rendering

    def guard(self) -> list[str]:
        d = self.v.decisions
        rows = [_guard_row(t, None) for t in sorted(self.guard_tables | {"StandardValuesLookup"})]
        rows += [_guard_row(t, c) for (t, _), c in sorted(self.guard_columns.items())]
        return [*_version_guard(d["from"]["sha256"], self.flags, "the schema this script migrates from"),
                *_DEFAULT_SCHEMA_GUARD, *_catalog_guard(rows), *_lookup_fk_guard(), "BEGIN TRANSACTION;"]

    def batches(self) -> list[list[str]]:
        """Every batch after the guard, in order, without the ``@@TRANCOUNT`` prefix."""
        out: list[list[str]] = []
        if self.checks or self.warnings:
            # exclusive table locks held to COMMIT: no other session can write a value between a pre-check and
            # the ALTER that converts it (history rows only change through the current table)
            locks = [f"SELECT @n = COUNT(*) FROM {_t(t)} WITH (TABLOCKX, HOLDLOCK);" for t in self.locked]
            out.append(["DECLARE @n int, @msg nvarchar(2048);", *locks, *self.checks, *self.warnings])
        # the lookup rows come first: a coded column's FK (added below) needs them, and the MERGE never deletes a row
        out.append(self.lookup_merge())
        drops, adds = self.foreign_keys()
        # an index goes and comes with its relationship FK in the schema diff, not with the FKs that are only dropped
        # and re-added around a change to their table; IF EXISTS, as a database built before the indexes has none
        index_drops = [f"DROP INDEX IF EXISTS {_q(foreign_key_index_name(table, column, _MSSQL))} ON {_t(table)};"
                       for table, column in self._indexed(self.diff.fk_removed, self.old)
                       if table not in self.kept_tables]
        index_adds = [foreign_key_index_text(table, column, _MSSQL).rstrip("\n")
                      for table, column in self._indexed(self.diff.fk_added, self.new)]
        if drops or index_drops:
            out.append([f"ALTER TABLE {_t(fk.table)} DROP CONSTRAINT IF EXISTS {_q(fk.name)};" for fk in drops]
                       + index_drops)
        if self.rename_tables:
            out.append(["DECLARE @rc int;", *self.rename_tables])
        dropped = [*self.dropped_vts, *self.dropped_tables]  # value tables first: their FKs are gone, the parent stays
        if dropped:
            out.append([f"ALTER TABLE {_t(t)} SET (SYSTEM_VERSIONING = OFF);" for t in dropped])
            out.append([f"DROP TABLE {_t(name)};" for t in dropped for name in (t, f"{t}History")])
        if self.source_key_rows:
            out.append(self.source_key_rows)
        if self.rename_columns:
            out.append(["DECLARE @rc int;", *self.rename_columns])
        for statements in (self.ddl_alter + self.ddl_drop + self.ddl_add, self.ddl_defaults + self.default_swaps,
                           self.new_tables()):
            if statements:
                out.append(statements)
        if adds or index_adds:
            out.append([fk.text.rstrip("\n") for fk in adds] + index_adds)
        d = self.v.decisions
        out.append([
            *_lookup_fk_recheck(),  # the FK adds are done: stop here, not at the next refresh or migration
            f"INSERT INTO {_t('O3SchemaVersion')} (SchemaFile, SchemaSha256, BuildFlags) VALUES "
            f"({_lit(d['to']['file'])}, {_lit(d['to']['sha256'])}, {_lit(self.flags)});",
            "COMMIT TRANSACTION;",
        ])
        return out


# ---------------------------------------------------------------- public API


def _relabel_lines(validated: ValidatedDecisions) -> list[str]:
    """Header comment lines listing every relabel (information only); labels go through ``string_literal``."""
    try:
        relabels = find_relabels(validated.old, validated.new)
    except SnapshotError as exc:
        raise MigrationScriptError(str(exc)) from exc
    if not relabels:
        return []
    lines = [f"-- {len(relabels)} StandardValuesLookup row(s) are relabeled or moved to another attribute (information "
             f"only, no decision needed): the MERGE below rewrites them; stored codes are untouched."]
    for r in relabels:
        where = (f"{r.new_table}.{r.new_column}" if (r.old_table, r.old_column) == (r.new_table, r.new_column)
                 else f"{r.old_table}.{r.old_column} -> {r.new_table}.{r.new_column}")
        lines.append(f"--   {r.code} [{where}]: {_lit(r.old_label)} -> {_lit(r.new_label)}")
    return lines


def migration_script(validated: ValidatedDecisions, build_flags: str, *,
                     schemas_dir: str | Path | None = None) -> str:
    """
    Generate the MSSQL migration script for one validated step.

    The script runs under ``sqlcmd -b`` (and stops at the guard even without it): ``:on error exit``, a guard batch
    that ends by opening the transaction, then pre-checks, schema changes and the ``O3SchemaVersion`` INSERT, then
    ``COMMIT``. It changes the schema by DDL; the data statements are the ``StandardValuesLookup`` MERGE
    (every build has the lookup) and the ``AriaSourceKey`` rows of renamed and dropped tables. Every batch after the guard starts with ``IF @@TRANCOUNT = 0 SET NOEXEC ON;``.
    A multi-coded column (#270) is handled through its value table: see the module docstring.

    Parameters
    ----------
    validated : ValidatedDecisions
        The result of ``load_decisions`` / ``check_decisions``.
    build_flags : str
        The canonical build flag string (``api.workflow.canonical_build_flags``); it must equal the flags the
        decisions were validated with and is what the guard compares to the database's ``BuildFlags``.
    schemas_dir : str | Path | None
        Directory holding the ``to`` schema file. Always needed: the ``StandardValuesLookup`` MERGE rows carry
        NumericCodes the snapshot lacks (and new tables' CREATE TABLE comes from the generator); the file must match
        the decisions file's SHA-256.

    Returns
    -------
    str
        The script text: pure ASCII, ``\\n`` line ends, ``GO`` on a line of its own between batches.

    Raises
    ------
    ValueError
        If ``build_flags`` is not canonical (``include_lookup`` is required, or the string is malformed: see
        ``_check_flags``) or differs from the validated flags.
    MigrationScriptError
        If a change cannot be expressed (for example a column with a DEFAULT constraint that must change, the
        ``to`` schema is needed but ``schemas_dir`` was not given, a snapshot column has fewer codes than values, or
        more than 253 foreign keys would reference ``StandardValuesLookup``, which SQL Server cannot MERGE into).
    """
    builder = _Builder(validated, build_flags, schemas_dir)
    d = validated.decisions
    header = [
        ":on error exit",
        f"-- py-o3 migration step: {d['from']['file']} -> {d['to']['file']}",
        f"-- build flags: {build_flags or '(none)'}",
        "-- Take a full backup first. Run with: sqlcmd -b -C -S <server> -d <database> -i <this file>",
        *_relabel_lines(validated),
    ]
    parts = [_batch_text(header), "GO", _batch_text(builder.guard()), "GO"]
    for batch in builder.batches():
        parts += [PREFIX, _batch_text(batch), "GO"]
    parts += [_CLOSING_BATCH, "GO"]
    return "\n".join(parts) + "\n"


def adopt_build_flags_script(build_flags: str) -> str:
    """
    Generate the one-off script that adds ``O3SchemaVersion.BuildFlags`` to a database built before that column.

    A guard batch ``THROW``s unless ``O3SchemaVersion`` exists without a ``BuildFlags`` column; then, in one
    transaction, the column is added ``varchar(256) NOT NULL`` with a temporary default holding the given flags
    (``WITH VALUES`` fills every existing row) and the default is dropped, so the catalog equals a fresh build's.

    Parameters
    ----------
    build_flags : str
        The canonical build flag string the database was built with (``api.workflow.canonical_build_flags``).

    Returns
    -------
    str
        The script text (pure ASCII, ``GO`` separators).

    Raises
    ------
    ValueError
        If ``build_flags`` is not canonical (``include_lookup`` is required, or the string is malformed: see
        ``_check_flags``).
    """
    _check_flags(build_flags)
    header = [
        ":on error exit",
        "-- py-o3: add O3SchemaVersion.BuildFlags to a database built before the column existed",
        f"-- build flags recorded on every existing row: {build_flags or '(none)'}",
        "-- Take a full backup first. Run with: sqlcmd -b -C -S <server> -d <database> -i <this file>",
    ]
    # the guard's N'dbo' / dbo.O3SchemaVersion literals are MSSQL_SCHEMA spelled out in T-SQL
    guard = [
        "SET XACT_ABORT ON;",
        "IF NOT EXISTS (SELECT 1 FROM sys.tables WHERE name = N'O3SchemaVersion' AND schema_id = SCHEMA_ID(N'dbo'))",
        f"    THROW {_GUARD_ERROR}, N'guard: table O3SchemaVersion not found', 1;",
        "IF EXISTS (SELECT 1 FROM sys.columns WHERE object_id = OBJECT_ID(N'dbo.O3SchemaVersion') "
        "AND name = N'BuildFlags')",
        f"    THROW {_GUARD_ERROR}, N'guard: O3SchemaVersion already has a BuildFlags column; nothing to adopt', 1;",
        "BEGIN TRANSACTION;",
    ]
    add = (f"ALTER TABLE {_t('O3SchemaVersion')} ADD [BuildFlags] varchar(256) NOT NULL CONSTRAINT "
           f"DF_O3SchemaVersion_BuildFlags_tmp DEFAULT {_lit(build_flags)} WITH VALUES;")
    drop = f"ALTER TABLE {_t('O3SchemaVersion')} DROP CONSTRAINT DF_O3SchemaVersion_BuildFlags_tmp;"
    parts = [_batch_text(header), "GO", _batch_text(guard), "GO", PREFIX, add, "GO", PREFIX, drop,
             "COMMIT TRANSACTION;", "GO", _CLOSING_BATCH, "GO"]
    return "\n".join(parts) + "\n"


def lookup_refresh_script(schema_path: str | Path, build_flags: str) -> str:
    """
    Generate the script that brings ``StandardValuesLookup`` up to date on a database whose schema version is current.

    Databases built before #40 lack lookup rows; a migration step's MERGE fixes that, but a database already on the
    newest schema has no step to run (#56). This script runs the same MERGE (insert missing codes, re-activate and
    relabel changed ones, deactivate codes not in the schema) under a guard that ``THROW``s unless the newest
    ``O3SchemaVersion`` row records this schema file's SHA-256 and ``build_flags``, and ``StandardValuesLookup`` exists
    system-versioned with its ``StandardValuesLookupHistory``. It writes no ``O3SchemaVersion`` row: the schema
    version does not change.

    Parameters
    ----------
    schema_path : str | Path
        The O3 schema file the database was built from (its bytes must hash to the recorded ``SchemaSha256``).
    build_flags : str
        The canonical build flag string (``api.workflow.canonical_build_flags``).

    Returns
    -------
    str
        The script text: pure ASCII, ``\\n`` line ends, ``GO`` on a line of its own between batches.

    Raises
    ------
    ValueError
        If ``build_flags`` is not canonical (``include_lookup`` is required, or the string is malformed: see
        ``_check_flags``).
    MigrationScriptError
        If a NumericCode is used by two different values in the schema's value lists (rows repeated verbatim collapse to
        one; the MERGE needs unique codes, see #20), or more than 253 foreign keys would reference
        ``StandardValuesLookup`` (SQL Server cannot MERGE into such a table).
    """
    _check_flags(build_flags)
    flag_set = {n for n in build_flags.split(",") if n}
    path = Path(schema_path)
    sha256 = hashlib.sha256(path.read_bytes()).hexdigest()
    merge = _lookup_merge_lines(O3DataModel(str(path), clean="clean" in flag_set))
    header = [
        ":on error exit",
        f"-- py-o3 StandardValuesLookup refresh: {path.name} (SHA-256 {sha256})",
        f"-- build flags: {build_flags}",
        "-- Take a full backup first. Run with: sqlcmd -b -C -S <server> -d <database> -i <this file>",
    ]
    guard = [*_version_guard(sha256, build_flags, "the schema this script refreshes"),
             *_catalog_guard([_guard_row("StandardValuesLookup", None)]), *_lookup_fk_guard(), "BEGIN TRANSACTION;"]
    parts = [_batch_text(header), "GO", _batch_text(guard), "GO", PREFIX, _batch_text(merge), "COMMIT TRANSACTION;",
             "GO", _CLOSING_BATCH, "GO"]
    return "\n".join(parts) + "\n"


def add_indexes_script(schema_path: str | Path, build_flags: str) -> str:
    """
    Generate the script that adds the foreign key indexes to a database built before the DDL had them.

    One ``CREATE INDEX`` per relationship foreign key column of the schema and one on ``DVHIngestSource.DVHCurveId``,
    each only when the table has no index of that name, so the script can run again. The guard is the lookup refresh
    script's version check plus the default schema check; it writes no ``O3SchemaVersion`` row.

    Parameters
    ----------
    schema_path : str | Path
        The O3 schema file the database was built from (its bytes must hash to the recorded ``SchemaSha256``).
    build_flags : str
        The canonical build flag string (``api.workflow.canonical_build_flags``).

    Returns
    -------
    str
        The script text: pure ASCII, ``\\n`` line ends, ``GO`` on a line of its own between batches.

    Raises
    ------
    ValueError
        If ``build_flags`` is not canonical (see ``_check_flags``).
    """
    _check_flags(build_flags)
    path = Path(schema_path)
    sha256 = hashlib.sha256(path.read_bytes()).hexdigest()
    model = O3DataModel(str(path), clean="clean" in build_flags.split(","))
    header = [
        ":on error exit",
        f"-- py-o3 foreign key indexes: {path.name} (SHA-256 {sha256})",
        f"-- build flags: {build_flags}",
        "-- Take a full backup first. Run with: sqlcmd -b -C -S <server> -d <database> -i <this file>",
    ]
    guard = [*_version_guard(sha256, build_flags, "the schema this script adds indexes for"), *_DEFAULT_SCHEMA_GUARD,
             "BEGIN TRANSACTION;"]
    creates = [
        f"IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = OBJECT_ID({_lit(_t(table))}) "
        f"AND name = {_lit(foreign_key_index_name(table, column, _MSSQL))})\n"
        f"    {foreign_key_index_text(table, column, _MSSQL)}".rstrip("\n")
        for table, column in [*foreign_key_columns(model), (DVHIngestSource(_MSSQL).table_name, "DVHCurveId")]
    ]
    parts = [_batch_text(header), "GO", _batch_text(guard), "GO", PREFIX, _batch_text(creates), "COMMIT TRANSACTION;",
             "GO", _CLOSING_BATCH, "GO"]
    return "\n".join(parts) + "\n"


__all__ = ["HISTORY_USER", "PREFIX", "MigrationScriptError", "add_indexes_script", "adopt_build_flags_script", "lookup_refresh_script",
           "migration_script"]

if __name__ == "__main__":
    pass
