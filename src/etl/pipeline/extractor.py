"""Generates SELECT SQL from DWH models using crosswalk mappings and registry policies."""

from __future__ import annotations

from dataclasses import dataclass

from etl.manifest import SemanticManifest
from etl.mapping.mapping_store import CrosswalkEntry
from etl.registry import EntryPoint, JoinSpec, ModelRegistry


def check_no_control_characters(text: str) -> str:
    """Refuse text that would break out of a ``--`` comment or an identifier in the exported SQL (#91, #94).

    Args:
        text: A name or header value written into an exported SQL file.

    Returns:
        ``text`` unchanged.

    Raises:
        ValueError: If the text contains a control character (a line break would end a ``--`` comment).
            The text itself is not echoed.
    """
    if any(ord(ch) < 32 or ord(ch) == 127 for ch in text):
        raise ValueError("Identifier contains a control character; fix the crosswalk or registry entry.")
    return text


def bracket(name: str) -> str:
    """Bracket-quote an MSSQL identifier, doubling any ``]`` (#18).

    Args:
        name: The identifier, for example a DWH column or alias from the crosswalk.

    Returns:
        ``[name]`` with every ``]`` doubled.

    Raises:
        ValueError: If the name contains a control character. A line break would also end a ``--``
            comment in the exported SQL. The name itself is not echoed.
    """
    return "[" + check_no_control_characters(name).replace("]", "]]") + "]"


def _qualified(name: str) -> str:
    """Bracket-quote each part of a dotted registry table name, e.g. ``[DWH].[FactActivityBilling]`` (#94)."""
    return ".".join(bracket(part) for part in name.split("."))


@dataclass
class ExtractQuery:
    """A generated SELECT query for one entry point."""

    entry_point: str
    model_name: str
    base_table: str
    sql: str
    date_key: str
    joins: list[JoinSpec]
    columns_mapped: list[CrosswalkEntry]


class Extractor:
    """Generates SELECT SQL from DWH models guided by crosswalk entries."""

    def __init__(
        self,
        crosswalk: list[CrosswalkEntry],
        manifest: SemanticManifest,
        registry: ModelRegistry,
    ):
        self.__crosswalk = crosswalk
        self.__manifest = manifest
        self.__registry = registry

    @property
    def entry_point_names(self) -> tuple[str, ...]:
        """The registry's entry point names, in registry order."""
        return tuple(self.__registry.entry_points)

    @staticmethod
    def reads(entry_point: EntryPoint, model_name: str | None, dwh_table: str) -> bool:
        """Whether ``generate_query`` for ``entry_point`` reads a crosswalk entry with this model and DWH table.

        The one filter between the crosswalk and an extract (the PHI deny list is applied separately, by
        ``FieldPolicy.denies``); tests that trim the manifest use it too (#95).

        Args:
            entry_point: The registry entry point.
            model_name: The crosswalk entry's model, or None for a table column.
            dwh_table: The crosswalk entry's DWH table.

        Returns:
            True when the entry belongs to the entry point's model or base table.
        """
        return model_name == entry_point.preferred_conceptual_model or dwh_table == entry_point.base_table

    def __denied_by_own_model(self, entry: CrosswalkEntry, model_name: str) -> bool:
        """Whether the entry's own model denies it (#73).

        An entry from another model can reach this query through a shared base table. Its own
        model's deny list applies on top of the entry point's, so the union can only remove
        columns.

        Args:
            entry: The crosswalk entry to check.
            model_name: The entry point's preferred conceptual model.

        Returns:
            True when the entry belongs to a different model whose policy denies it.
        """
        if not entry.model_name or entry.model_name == model_name:
            return False
        own_policy = self.__registry.policy_for(entry.model_name)
        return own_policy.denies(entry.dwh_column, entry.model_alias, entry.model_expr)

    def generate_query(
        self,
        entry_point: str,
        date_basis: str | None = None,
        lookback_days: int | None = None,
    ) -> ExtractQuery:
        """Generate a SELECT query for a given entry point."""
        if entry_point not in self.__registry.entry_points:
            raise ValueError(
                f"Unknown entry point '{entry_point}'; "
                f"valid: {list(self.__registry.entry_points.keys())}"
            )

        ep = self.__registry.entry_points[entry_point]
        model_name = ep.preferred_conceptual_model
        model_config = self.__registry.models.get(model_name)
        base_table = ep.base_table

        # Resolve date key
        time_policy = ep.time_policy
        if date_basis and time_policy.date_basis:
            date_key = time_policy.date_basis.resolve(date_basis)
        else:
            date_key = time_policy.default_date_key or ""

        if lookback_days is not None:
            lookback = lookback_days
        elif time_policy.default_lookback_days is not None:
            lookback = time_policy.default_lookback_days
        else:
            lookback = 90

        # Deny list: defaults merged with the model's list; checks column, alias
        # and expression case-insensitively.
        policy = self.__registry.policy_for(model_name)

        # Filter crosswalk entries for this entry point's base table
        relevant = [
            e
            for e in self.__crosswalk
            if e.is_active
            and not policy.denies(e.dwh_column, e.model_alias, e.model_expr)
            and not self.__denied_by_own_model(e, model_name)
        ]

        # Filter to entries related to this model or base table
        model_entries = [e for e in relevant if self.reads(ep, e.model_name, e.dwh_table)]

        if not model_entries:
            raise ValueError(
                f"No crosswalk entries match entry point '{entry_point}' "
                f"(model={model_name!r}, base_table={base_table!r}). "
                f"Check the crosswalk or registry configuration."
            )

        # Determine which dimension joins are needed
        needed_joins: list[JoinSpec] = []
        if model_config:
            joined_tables = set()
            for entry in model_entries:
                for join in model_config.join_policy.allowed_dimension_joins:
                    if (
                        join.from_column == entry.dwh_column
                        and join.table not in joined_tables
                    ):
                        needed_joins.append(join)
                        joined_tables.add(join.table)

        # Build SELECT columns
        select_columns = []
        for entry in model_entries:
            alias = entry.model_alias or entry.dwh_column
            if entry.model_expr and entry.model_expr != entry.dwh_column:
                # model_expr is an opaque manifest expression, emitted as written.
                select_columns.append(f"  {entry.model_expr} AS {bracket(alias)}")
            else:
                select_columns.append(f"  base.{bracket(entry.dwh_column)}")

        # Build SQL
        row_limit = self.__registry.global_policy.query_safety.default_row_limit
        select_clause = f"SELECT TOP {row_limit}\n" + ",\n".join(select_columns)
        # quoted only here: requires_date and joined_tables compare the raw registry names
        from_clause = f"FROM {_qualified(base_table)} AS base"

        join_clauses = []
        for join in needed_joins:
            join_alias = bracket(join.table.split(".")[-1])
            join_clauses.append(
                f"LEFT JOIN {_qualified(join.table)} AS {join_alias}\n"
                f"  ON base.{bracket(join.from_column)} = {join_alias}.{bracket(join.to_column)}"
            )

        # Date filter
        requires_date = (
            base_table
            in self.__registry.global_policy.query_safety.require_date_filter_for_tables
        )
        where_clause = ""
        if date_key and requires_date:
            where_clause = (
                f"WHERE base.{bracket(date_key)} >= "
                f"(SELECT DimDateID FROM DWH.DimDate WHERE FullDate = CAST(DATEADD(DAY, -{lookback}, GETDATE()) AS DATE))"
            )

        parts = [select_clause, from_clause]
        if join_clauses:
            parts.extend(join_clauses)
        if where_clause:
            parts.append(where_clause)

        sql = "\n".join(parts)

        return ExtractQuery(
            entry_point=entry_point,
            model_name=model_name,
            base_table=base_table,
            sql=sql,
            date_key=date_key,
            joins=needed_joins,
            columns_mapped=model_entries,
        )

    def generate_all_queries(
        self,
        date_basis: str | None = None,
        lookback_days: int | None = None,
    ) -> list[ExtractQuery]:
        """Generate extract queries for all entry points."""
        results = []
        errors = []
        for ep in self.__registry.entry_points:
            try:
                results.append(self.generate_query(ep, date_basis, lookback_days))
            except Exception as e:
                errors.append(
                    f"Entry point '{ep}': {type(e).__name__}: {e}"
                )

        if errors:
            raise RuntimeError(
                f"{len(errors)} entry point(s) failed during query generation:\n"
                + "\n".join(errors)
            )

        return results


if __name__ == "__main__":
    pass
