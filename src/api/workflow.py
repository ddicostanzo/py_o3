"""Workflow functions for O3 model creation, SQL generation, and file output."""
from __future__ import annotations

import logging
import os
import warnings

from api.data_model import O3DataModel
from helpers.enums import SupportedSQLServers
from helpers.string_helpers import leave_only_letters_numbers_or_underscore
from sql.data_model_to_sql.foreign_keys import (
    LOOKUP_TABLE_NAME,
    CodedForeignKey,
    ForeignKeysConstraints,
    check_lookup_foreign_key_limit,
    coded_columns,
    coded_foreign_key_name,
    parent_foreign_key_name,
    parent_foreign_key_text,
)
from sql.data_model_to_sql.table_generator import (
    KeyElementTableCreator,
    LookupTableCreator,
    PatientIdentifierHash,
    StandardListTableCreator,
    ValueTableCreator,
)
from sql.dialects import get_dialect
from sql.dialects.psql_dialect import PSQLDialect
from sql.owned_tables import (
    ARIA_SOURCE_KEY_CONSTRAINTS,
    DVHIngestSource,
    aria_source_key_create,
    schema_version_create,
    schema_version_insert,
)


def create_key_element_tables(model: O3DataModel,
                              sql_type: SupportedSQLServers,
                              phi_allowed: bool) -> dict[str, str]:
    """
    Creates the sql commands for the given data model, sql type, and PHI flag

    Parameters
    ----------
    model: O3DataModel
        The O3 model to create the tables for
    sql_type: SupportedSQLServers
        The enumerated supported SQL servers
    phi_allowed: bool
        Whether the table and data model should be generated to store PHI or not
    Returns
    -------
        dict[str, str]
            A dictionary with the table name as a key and value as the sql command
    """
    _tables: dict = {}
    for data in model.key_elements.values():
        _tables[data.key_element_name] = KeyElementTableCreator(sql_type, data, phi_allowed=phi_allowed).sql_table()

    return _tables


def create_individual_standard_value_tables(model: O3DataModel,
                                            sql_type: SupportedSQLServers) -> dict[str, str]:

    """
    Creates individual tables for each standard value list in the model, one per coded attribute and named by the
    attribute string code (ValueName repeats across key elements, #40)

    Parameters
    ----------
    model: O3DataModel
        The data model to use
    sql_type: SupportedSQLServers
        Supported SQL server type

    Returns
    -------
        dict[str, str]
            A dictionary with key of table name and value as sql command
    """
    _tables: dict = {}
    _creators = []
    for (_, table_name), data in model.standard_value_lists.items():
        _creators.append(StandardListTableCreator(sql_type, table_name, data))
        _tables[table_name] = _creators[-1].sql_table()

    if sql_type is SupportedSQLServers.PSQL:
        _check_psql_relations([c.table_name for c in _creators], [c.index_name for c in _creators])
    return _tables


def _check_psql_relations(history_tables: list[str], index_names: list[str],
                          plain_tables: tuple[str, ...] = (), plain_indexes: tuple[str, ...] = ()) -> None:
    """
    Refuse a PostgreSQL build whose tables, history tables and indexes (one pg_class namespace per schema) would
    collide or be truncated (#80)

    Parameters
    ----------
    history_tables: list[str]
        logical names of the history-tracked tables; each contributes itself and its history table
    index_names: list[str]
        logical index names
    plain_tables: tuple[str, ...]
        logical names of tables without history (O3SchemaVersion, AriaSourceKey)
    plain_indexes: tuple[str, ...]
        names of the indexes PostgreSQL builds for the plain tables' unique constraints (their relation names
        share the namespace)

    Raises
    ------
    ValueError
        if two relation names collide or one is over 63 bytes
    """
    dialect = PSQLDialect()
    physical = [dialect.identifier(n).strip('"') for n in (*history_tables, *index_names, *plain_tables, *plain_indexes)]
    physical += [dialect.history_table_name(n) for n in history_tables]
    PSQLDialect.check_unique_identifiers("relation", physical)


def _check_psql_foreign_keys(foreign_keys: list[tuple[str, str]]) -> None:
    """
    Refuse PostgreSQL foreign key names that would collide on one table or be truncated (#80); constraint names are
    unique per table in PostgreSQL

    Parameters
    ----------
    foreign_keys: list[tuple[str, str]]
        (logical table name, logical constraint name) for every foreign key in the build

    Raises
    ------
    ValueError
        if two constraint names on one table collide or one is over 63 bytes
    """
    dialect = PSQLDialect()
    by_table: dict[str, list[str]] = {}
    for table, name in foreign_keys:
        by_table.setdefault(dialect.identifier(table).strip('"').lower(), []).append(
            dialect.identifier(name).strip('"'))
    for table, names in by_table.items():
        PSQLDialect.check_unique_identifiers(f"foreign key on {table}", names)


def create_standard_value_lookup_table(model: O3DataModel,
                                       sql_type: SupportedSQLServers) -> LookupTableCreator:

    """
    Creates a single table for the standard value lists that acts as a lookup table

    Parameters
    ----------
    model: O3DataModel
        The O3 model to use to construct the list
    sql_type: SupportedSQLServers
        The sql server type to create the command for
    Returns
    -------
        LookupTableCreator
            The lookup table creator instance with methods to generate SQL table and INSERT commands
    """
    items: list = []
    for values in model.standard_value_lists.values():
        items.extend(values)

    return LookupTableCreator(sql_type, items)


def create_tables(model: O3DataModel, sql_type: SupportedSQLServers, phi_allowed: bool) -> dict[str, str]:
    """
    Parses the O3 model to create the necessary tables for database instantiation

    Parameters
    ----------
    model: O3DataModel
        The O3 data model to use to create the tables from
    sql_type: SupportedSQLServers
        The sql server type to create the commands for
    phi_allowed: bool
        Whether PHI can be stored in the DB or not

    Returns
    -------
        dict[str, str]
            A dictionary that contains all commands necessary to instantiate the database.
            The key is the table name and the value is the sql command

    """
    _tables = create_key_element_tables(model, sql_type, phi_allowed)
    return _tables


def value_table_creators(model: O3DataModel, sql_type: SupportedSQLServers,
                         phi_allowed: bool = False) -> list[ValueTableCreator]:
    """
    One ``ValueTableCreator`` per multi-coded attribute of the model (#270), in key element then attribute order

    Parameters
    ----------
    model: O3DataModel
        The O3 model to read the multi-coded attributes from
    sql_type: SupportedSQLServers
        The sql server type to create the tables for
    phi_allowed: bool
        The PHI flag; it changes nullability only, never which attributes are multi-coded

    Returns
    -------
        list[ValueTableCreator]
            The value tables, empty while no attribute is multi-coded
    """
    creators: list[ValueTableCreator] = []
    for key_element in model.key_elements.values():
        creators.extend(KeyElementTableCreator(sql_type, key_element, phi_allowed).value_table_creators())
    return creators


def create_value_tables(model: O3DataModel, sql_type: SupportedSQLServers, phi_allowed: bool = False) -> dict[str, str]:
    """
    Creates the sql commands of the value tables, one per multi-coded attribute

    Parameters
    ----------
    model: O3DataModel
        The O3 model to read the multi-coded attributes from
    sql_type: SupportedSQLServers
        The sql server type to create the commands for
    phi_allowed: bool
        The PHI flag

    Returns
    -------
        dict[str, str]
            A dictionary with the value table name as a key and the CREATE TABLE command (with its history) as value
    """
    return {creator.table_name: creator.sql_table() for creator in value_table_creators(model, sql_type, phi_allowed)}


def history_preamble(sql_type: SupportedSQLServers) -> list[str]:
    """
    The statements that must come before the first CREATE TABLE in the DDL: for PSQL, the history trigger functions
    every table's triggers call (#44); for MSSQL, none

    Parameters
    ----------
    sql_type: SupportedSQLServers
        The sql server type to create the commands for

    Returns
    -------
        list[str]
            The preamble statements, empty for MSSQL
    """
    preamble = get_dialect(sql_type).history_preamble()
    return [preamble] if preamble else []


def dvh_ingest_source_table(sql_server_type: SupportedSQLServers) -> list[str]:
    """
    Creates the DDL for the py_o3-owned DVHIngestSource sidecar table (not part of O3)

    Parameters
    ----------
    sql_server_type: SupportedSQLServers
        The sql server type to create the commands for

    Returns
    -------
        list[str]
            The CREATE TABLE statement followed by the ALTER TABLE statement that adds the foreign key to DVHCurve
    """
    _table = DVHIngestSource(sql_server_type)
    return [_table.sql_table(), _table.foreign_key]


def canonical_build_flags(*, clean: bool = False, include_lookup: bool = True, include_patient_hash: bool = False,
                          phi_allowed: bool = False) -> str:
    """
    The single source of the O3SchemaVersion.BuildFlags string: the sorted names of the flags that were set, joined
    with "," and no spaces. Build and migration code both call this. ``include_lookup`` is always in the result: the
    coded columns reference StandardValuesLookup, so every build has it (#253).

    Parameters
    ----------
    clean: bool
        The model was parsed with clean=True
    include_lookup: bool
        Deprecated and ignored: the DDL always includes the StandardValuesLookup table
    include_patient_hash: bool
        The DDL includes the PatientIdentifierHash table
    phi_allowed: bool
        The DDL was generated with PHI columns allowed

    Returns
    -------
        str
            e.g. "include_lookup,include_patient_hash,phi_allowed"; "include_lookup" alone when no other flag is set
    """
    flags = {"clean": clean, "include_lookup": True,
             "include_patient_hash": include_patient_hash, "phi_allowed": phi_allowed}
    return ",".join(sorted(name for name, on in flags.items() if on))


def o3_schema_version_table(schema_file: str, sql_server_type: SupportedSQLServers,
                            build_flags: str) -> list[str]:
    """
    Creates the DDL for the O3SchemaVersion table and the INSERT that records the schema file it was built from

    A plain table (no system versioning, no foreign key). The file name goes into the INSERT as a SQL string
    literal with single quotes doubled: a DDL file cannot carry parameters, so this is the one place a literal is
    unavoidable.

    Parameters
    ----------
    schema_file: str
        Path to the O3 JSON schema file the DDL is generated from
    sql_server_type: SupportedSQLServers
        The sql server type to create the commands for
    build_flags: str
        The canonical build flag string (see canonical_build_flags), recorded in BuildFlags

    Returns
    -------
        list[str]
            The CREATE TABLE statement followed by the INSERT statement (SchemaFile is the file's basename,
            SchemaSha256 the lowercase hex SHA-256 of the file's bytes, BuildFlags the given flag string)
    """
    return [schema_version_create(sql_server_type),
            schema_version_insert(schema_file, sql_server_type, build_flags)]


def ddl_commands(model: O3DataModel, sql_type: SupportedSQLServers, schema_file: str, *, clean: bool = False,
                 phi_allowed: bool = False, include_lookup: bool | None = None,
                 include_patient_hash: bool = False) -> list[str]:
    """
    The full DDL the py-o3 CLI writes, in order: the history preamble, the key element tables, the value tables of the
    multi-coded attributes (#270; none while no attribute is multi-coded), the StandardValuesLookup table and its
    INSERTs, the optional PatientIdentifierHash table, the O3 relationship foreign keys, the value tables' foreign keys
    to their parent tables, the coded column foreign keys to the lookup (key element then attribute order; a
    multi-coded attribute's is on its value table), the DVHIngestSource table and its foreign key, the AriaSourceKey
    table, then the O3SchemaVersion table and the INSERT that records the build

    Parameters
    ----------
    model: O3DataModel
        The O3 data model, parsed with the same ``clean`` value as passed here
    sql_type: SupportedSQLServers
        The sql server type to create the commands for
    schema_file: str
        Path to the O3 JSON schema file the model was parsed from; recorded in O3SchemaVersion
    clean: bool
        The model was parsed with clean=True (recorded in BuildFlags only)
    phi_allowed: bool
        Whether PHI can be stored in the DB or not
    include_lookup: bool | None
        Deprecated and ignored: the lookup is always included. Passing any value raises a DeprecationWarning.
    include_patient_hash: bool
        Include the PatientIdentifierHash table and its foreign key

    Returns
    -------
        list[str]
            The statements; ``"".join(...)`` is the CLI's output file

    Raises
    ------
    ValueError
        on SQL Server, when more than 253 foreign keys would reference StandardValuesLookup (SQL Server cannot MERGE
        into such a table); on PostgreSQL, when two names collide or one is over 63 bytes; on either, when a value
        table, its history table or one of its constraints would share a name with another object (#270 D6)
    """
    if include_lookup is not None:
        warnings.warn("ddl_commands(include_lookup=...) is deprecated and ignored: StandardValuesLookup is always "
                      "included", DeprecationWarning, stacklevel=2)
    commands = history_preamble(sql_type) + list(create_tables(model, sql_type, phi_allowed).values())
    value_tables = value_table_creators(model, sql_type, phi_allowed)
    commands.extend(creator.sql_table() for creator in value_tables)  # after the key element tables they reference
    _check_value_table_names(model, sql_type, phi_allowed, value_tables, include_patient_hash=include_patient_hash)

    lookup = create_standard_value_lookup_table(model, sql_type)
    commands.append(lookup.sql_table())
    commands.extend(lookup.insert_commands())

    if include_patient_hash:
        patient_hash = PatientIdentifierHash(sql_type, "PatientIdentifierHash")
        commands.append(patient_hash.sql_table())
        commands.append(patient_hash.foreign_key)

    commands.extend(foreign_key_constraints(model, sql_type))
    commands.extend(value_table_parent_foreign_keys(value_tables, sql_type))
    commands.extend(coded_foreign_key_constraints(model, sql_type, phi_allowed))
    commands.extend(dvh_ingest_source_table(sql_type))  # py_o3-owned sidecar, after the O3 (DVHCurve) FKs
    # the DVHIngestSource FK has no trailing newline, so separate the version table from it
    commands.append("\n")
    commands.append(aria_source_key_create(sql_type))  # py_o3-owned plain table, always emitted
    build_flags = canonical_build_flags(clean=clean, include_patient_hash=include_patient_hash,
                                        phi_allowed=phi_allowed)
    commands.extend(o3_schema_version_table(schema_file, sql_type, build_flags))  # last statements of the DDL

    if sql_type is SupportedSQLServers.PSQL:
        _check_psql_ddl_names(model, include_patient_hash=include_patient_hash, value_tables=value_tables)
    return commands


def _check_psql_ddl_names(model: O3DataModel, *, include_patient_hash: bool,
                          value_tables: list[ValueTableCreator] | None = None) -> None:
    """
    Refuse the PostgreSQL DDL that ``ddl_commands`` built when any of its relation or foreign key names would collide
    or be truncated (#80)

    Parameters
    ----------
    model: O3DataModel
        The O3 data model the DDL was built from
    include_patient_hash: bool
        The DDL includes the PatientIdentifierHash table and its foreign key
    value_tables: list[ValueTableCreator] | None
        The value tables (#270): each adds its table, its history table, its primary key (an index relation) and its
        parent foreign key; their lookup foreign keys come with the coded columns. Built from the model when None.

    Raises
    ------
    ValueError
        if two names collide or one is over 63 bytes
    """
    if value_tables is None:
        value_tables = value_table_creators(model, SupportedSQLServers.PSQL)
    tables = [leave_only_letters_numbers_or_underscore(ke.string_code) for ke in model.key_elements.values()]
    owned = [DVHIngestSource(SupportedSQLServers.PSQL)]
    if include_patient_hash:
        owned.append(PatientIdentifierHash(SupportedSQLServers.PSQL, "PatientIdentifierHash"))
    tables += [t.table_name for t in owned]
    indexes = []
    foreign_keys = [(fk.subject_table_name, fk.fk_name)
                    for ke in model.key_elements.values() for rel in ke.child_of_relationships
                    for fk in [ForeignKeysConstraints(rel, SupportedSQLServers.PSQL)]]
    foreign_keys += [(t.table_name, t.foreign_key_name) for t in owned]
    # the coded foreign keys share each table's constraint namespace with the relationship ones; their names are
    # the stored ones, from the one naming function
    foreign_keys += [(table, coded_foreign_key_name(table, column, SupportedSQLServers.PSQL))
                     for table, column in coded_columns(model, SupportedSQLServers.PSQL)]
    tables += [creator.table_name for creator in value_tables]
    indexes += [creator.primary_key_name for creator in value_tables]  # a primary key builds an index relation
    foreign_keys += [(creator.table_name, parent_foreign_key_name(creator.table_name, creator.parent_table_name,
                                                                  SupportedSQLServers.PSQL))
                     for creator in value_tables]
    lookup = LookupTableCreator(SupportedSQLServers.PSQL, [])
    tables.append(lookup.table_name)
    indexes.append(lookup.index_name)
    _check_psql_relations(tables, indexes, plain_tables=("O3SchemaVersion", "AriaSourceKey"),
                          plain_indexes=ARIA_SOURCE_KEY_CONSTRAINTS)
    _check_psql_foreign_keys(foreign_keys)


def value_table_parent_foreign_keys(value_tables: list[ValueTableCreator], sql_type: SupportedSQLServers) -> list[str]:
    """
    One foreign key from every value table to its parent table's identity column (NO ACTION on both dialects), named
    by ``parent_foreign_key_name``

    Parameters
    ----------
    value_tables: list[ValueTableCreator]
        the value tables, as ``value_table_creators`` returns them
    sql_type: SupportedSQLServers
        the sql server type to create the commands for

    Returns
    -------
    list[str]
        A list of the foreign key constraints as SQL commands
    """
    return [parent_foreign_key_text(creator.table_name, creator.parent_table_name, sql_type)
            for creator in value_tables]


class _NameRegistry:
    """
    The names that share one namespace; it refuses a collision that involves a value table (#270 D6).

    A collision between two objects that are not value tables is not this check's business (it is as it was before
    value tables), so it is skipped and the build behaves as it did.
    """

    def __init__(self, namespace: str, note: str):
        self._namespace = namespace
        self._note = note
        self._seen: dict[str, tuple[str, bool]] = {}

    def add(self, description: str, name: str, *, value_table: bool = False) -> None:
        """
        Parameters
        ----------
        description: str
            what the name belongs to, for the message (table and column names only)
        name: str
            the name as emitted, unquoted
        value_table: bool
            the object is a value table or belongs to one

        Raises
        ------
        ValueError
            if an object already holds the name (compared ignoring case) and one of the two is a value table's
        """
        first = self._seen.get(name.lower())
        if first is None:
            self._seen[name.lower()] = (description, value_table)
            return
        if value_table or first[1]:
            raise ValueError(f"{first[0]} and {description} would have the same {self._namespace} name {name!r} "
                             f"({self._note})")


def _check_value_table_names(model: O3DataModel, sql_type: SupportedSQLServers, phi_allowed: bool,
                             value_tables: list[ValueTableCreator], *, include_patient_hash: bool) -> None:
    """
    Refuse a build in which a value table, its history table or one of its constraints would share a name with
    another object (#270 D6, AC5). Nothing runs while no attribute is multi-coded.

    - A value table or history table named like another table or history table, ignoring case, fails on both
      dialects. SQL Server also shares the one object namespace between tables and constraints.
    - Two equal constraint names fail on SQL Server, where constraint names are schema-wide (PK and FK alike).
    - On PostgreSQL, relation names (tables, history tables, primary key indexes) are compared after the 63-byte
      shortening, and a value table's own constraint names per table.

    Parameters
    ----------
    model: O3DataModel
        The O3 data model the DDL is built from
    sql_type: SupportedSQLServers
        The sql server type
    phi_allowed: bool
        The PHI flag (it does not change names)
    value_tables: list[ValueTableCreator]
        The value tables of the model
    include_patient_hash: bool
        The DDL includes the PatientIdentifierHash table and its foreign key

    Raises
    ------
    ValueError
        naming both objects (table and column names only) and the shared name
    """
    if not value_tables:
        return
    psql = sql_type is SupportedSQLServers.PSQL
    dialect = get_dialect(sql_type)
    note = ("PostgreSQL folds names to lower case and shortens one over 63 bytes" if psql
            else "SQL Server compares names ignoring case")
    objects = _NameRegistry("relation" if psql else "object", note)

    def emitted(name: str) -> str:
        return dialect.identifier(name).strip('"[]')

    def history(name: str) -> str:
        return PSQLDialect.history_table_name(name) if psql else f"{name}History"

    value_names = {creator.table_name for creator in value_tables}
    key_tables = [KeyElementTableCreator(sql_type, ke, phi_allowed).table_name for ke in model.key_elements.values()]
    lookup = LookupTableCreator(sql_type, [])
    owned = [DVHIngestSource(sql_type)]
    if include_patient_hash:
        owned.append(PatientIdentifierHash(sql_type, "PatientIdentifierHash"))
    tracked = [*key_tables, lookup.table_name, *(t.table_name for t in owned)]
    plain = ["O3SchemaVersion", "AriaSourceKey"]
    for name in (*tracked, *plain):
        objects.add(f"table '{name}'", emitted(name))
    for name in tracked:
        objects.add(f"the history table of table '{name}'", history(name))
    for creator in value_tables:
        objects.add(f"value table '{creator.table_name}' (attribute column {creator.column_name} of "
                    f"'{creator.parent_table_name}')", emitted(creator.table_name), value_table=True)
    for creator in value_tables:
        objects.add(f"the history table of value table '{creator.table_name}'", history(creator.table_name),
                    value_table=True)
        objects.add(f"the primary key of value table '{creator.table_name}'", emitted(creator.primary_key_name),
                    value_table=True)

    if psql:
        # the lookup's and AriaSourceKey's index relations share the pg_class namespace
        objects.add(f"index '{lookup.index_name}'", emitted(lookup.index_name))
        for name in ARIA_SOURCE_KEY_CONSTRAINTS:
            objects.add(f"constraint index '{name}'", emitted(name))
        # constraint names are per table: a value table has a primary key and two foreign keys
        for creator in value_tables:
            constraints = _NameRegistry(f"constraint on '{creator.table_name}'", note)
            constraints.add("the primary key", emitted(creator.primary_key_name), value_table=True)
            constraints.add("the foreign key to the parent table",
                            parent_foreign_key_name(creator.table_name, creator.parent_table_name, sql_type),
                            value_table=True)
            constraints.add(f"the foreign key of column {creator.column_name} to {LOOKUP_TABLE_NAME}",
                            coded_foreign_key_name(creator.table_name, creator.column_name, sql_type),
                            value_table=True)
        return

    # SQL Server: constraint names are schema-wide, and share the object namespace with the tables
    for ke in model.key_elements.values():
        for rel in ke.child_of_relationships:
            fk = ForeignKeysConstraints(rel, sql_type)
            objects.add(f"foreign key '{fk.fk_name}' on table '{fk.subject_table_name}'", emitted(fk.fk_name))
    for table, column in coded_columns(model, sql_type, phi_allowed):
        objects.add(f"the foreign key of column {column} on '{table}' to {LOOKUP_TABLE_NAME}",
                    coded_foreign_key_name(table, column, sql_type), value_table=table in value_names)
    for creator in value_tables:
        objects.add(f"the foreign key of value table '{creator.table_name}' to its parent table",
                    parent_foreign_key_name(creator.table_name, creator.parent_table_name, sql_type),
                    value_table=True)
    for table in owned:
        objects.add(f"foreign key '{table.foreign_key_name}' on table '{table.table_name}'",
                    emitted(table.foreign_key_name))
    for name in ("AK_NumericCode", *ARIA_SOURCE_KEY_CONSTRAINTS):
        objects.add(f"constraint '{name}'", emitted(name))


def create_model(file_location: str, clean: bool) -> O3DataModel:
    """
    Instantiates an O3 data model from a JSON schema

    Parameters
    ----------
    file_location: str
        the file location of the JSON data model schema
    clean: bool
        a flag to clean the model during reading and parsing for common typos or omissions

    Returns
    -------
        O3DataModel
            the instantiated data model
    """
    return O3DataModel(file_location, clean=clean)


def get_table_names_from_relationships(model: O3DataModel) -> tuple[set[str], set[str], set[str]]:
    """
    Gets the table names and relationships from the data model

    Parameters
    ----------
    model: O3DataModel
        the data model to accrue the relationships from

    Returns
    -------
        tuple[set[str], set[str], set[str]]
            a tuple with the subject names, predicate names, and relationship categories as sets
    """
    subject_names = set()
    predicate_names = set()
    relationship_categories = set()

    for ke in model.key_elements.values():
        for rel in ke.relationships:
            subject_names.add(rel.subject_element)
            predicate_names.add(rel.predicate_element)
            relationship_categories.add(rel.relationship_category)

    return subject_names, predicate_names, relationship_categories


def validate_names_in_relationships(subject: set[str], predicate: set[str], model: O3DataModel) -> None:
    """
    Validates the key elements in the table names to be sure they exist

    Parameters
    ----------
    subject: set[str]
        the subject table names
    predicate: set[str]
        the predicate table names
    model: O3DataModel
        the model to validate the tables against

    Returns
    -------
        None
    """
    for ke in model.key_elements.values():
        if ke.string_code not in subject:
            logging.warning(f"String Code {ke.string_code} not in subject table names")

        if ke.string_code not in predicate:
            logging.warning(f"String Code {ke.string_code} not in predicate table names")


def foreign_key_constraints(model: O3DataModel, sql_type: SupportedSQLServers) -> list[str]:
    """
    Generates foreign key constraints from the data model using Child Of relationships

    Parameters
    ----------
    model: O3DataModel
        the data model to accrue the relationships from
    sql_type: SupportedSQLServers
        the sql server type to create the commands for

    Returns
    -------
    list[str]
        A list of the foreign key constraints as SQL commands
    """
    _commands = []
    for ke in model.key_elements.values():
        for rel in ke.child_of_relationships:
            _commands.append(ForeignKeysConstraints(rel, sql_type).column_creation_text)

    return _commands


def coded_foreign_key_constraints(model: O3DataModel, sql_type: SupportedSQLServers,
                                  phi_allowed: bool = False) -> list[str]:
    """
    Generates one foreign key from every coded column to ``StandardValuesLookup (NumericCode)``, in key element then
    attribute order. The list comes from the predicate that gives a column its ``varchar(32)`` type
    (``AttributeToSQLColumn.is_coded``); the constraint names come from ``coded_foreign_key_name``.
    ``foreign_key_constraints`` stays relationship-only.

    Parameters
    ----------
    model: O3DataModel
        the data model to read the coded attributes from
    sql_type: SupportedSQLServers
        the sql server type to create the commands for
    phi_allowed: bool
        the PHI flag; it does not change which columns are coded

    Returns
    -------
    list[str]
        A list of the foreign key constraints as SQL commands

    Raises
    ------
    ValueError
        on SQL Server, when more than 253 foreign keys would reference StandardValuesLookup
    """
    pairs = coded_columns(model, sql_type, phi_allowed)
    check_lookup_foreign_key_limit(len(pairs), sql_type)
    return [CodedForeignKey(table, column, sql_type).column_creation_text for table, column in pairs]


def write_sql_to_text(file_location: str, commands: list[str], write_mode: str = 'a') -> None:
    """
    Writes the SQL command to text file

    Parameters
    ----------
    file_location: str
        The file location to write the SQL command to
    commands: list[str]
        The SQL commands to write
    write_mode: str
        The open function mode to use. Must be 'w' or 'a' (default: 'a')

    Output is UTF-8 with LF line endings on every OS. Appending to an existing file that is not valid UTF-8 (for
    example one an older Windows build wrote as cp1252) is refused, so one file never mixes two encodings.

    Returns
    -------
    None

    Raises
    ------
    ValueError
        If write_mode is not 'w' or 'a', or write_mode is 'a' and the existing file is not valid UTF-8
    """
    if write_mode not in ('w', 'a'):
        raise ValueError(f"write_mode must be 'w' or 'a', got {write_mode!r}")

    if write_mode == 'a' and os.path.isfile(file_location):
        with open(file_location, 'rb') as existing:
            try:
                existing.read().decode('utf-8')
            except UnicodeDecodeError:
                # name only the file, never its contents (#62)
                raise ValueError(f"{os.path.basename(file_location)} is not valid UTF-8 (written by an older "
                                 f"build?); write a new file with write_mode='w'") from None

    # LF on every OS: generated DDL is byte-compared with the goldens (#41)
    with open(file_location, write_mode, encoding='utf-8', newline='\n') as file:
        file.write(''.join(commands))


if __name__ == "__main__":
    pass
