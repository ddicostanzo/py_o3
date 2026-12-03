"""ETL orchestration: export extract SQL and its O3 target mapping as files (offline-only, #43)."""

from __future__ import annotations

import os

from etl.pipeline.extractor import Extractor, bracket
from etl.pipeline.loader import Loader


class ETLRunner:
    """Writes one SQL file per entry point: the extract SELECT plus a commented O3 target mapping.

    The ETL is offline-only. It never connects to a database; the exported files contain no
    INSERT, MERGE, UPDATE or DELETE (#43).

    Parameters
    ----------
    extractor : Extractor
        Generates the extract SELECT for each entry point.
    loader : Loader
        Maps each extract's columns onto O3 key-element tables.
    """

    def __init__(
        self,
        extractor: Extractor,
        loader: Loader,
    ):
        self.__extractor = extractor
        self.__loader = loader

    def export_sql(
        self,
        output_dir: str,
        entry_points: list[str] | None = None,
        date_basis: str | None = None,
        lookback_days: int | None = None,
    ) -> None:
        """Write ``<entry_point>_etl.sql`` files to ``output_dir``.

        Each file holds the extract SELECT and a commented TARGET MAPPING block with one
        ``-- <table>.[<column>] <- [<source alias>]`` line per mapped column.

        Parameters
        ----------
        output_dir : str
            Directory for the SQL files; created if missing.
        entry_points : list[str] | None
            Entry points to export; all registered entry points when None.
        date_basis : str | None
            Date basis passed to the extractor.
        lookback_days : int | None
            Lookback window passed to the extractor.

        Raises
        ------
        RuntimeError
            If any entry point fails; the other entry points are still written.
        """
        os.makedirs(output_dir, exist_ok=True)

        if entry_points:
            queries = [
                self.__extractor.generate_query(ep, date_basis, lookback_days)
                for ep in entry_points
            ]
        else:
            queries = self.__extractor.generate_all_queries(
                date_basis, lookback_days
            )

        errors: list[str] = []
        for query in queries:
            try:
                mapping_lines = []
                for mapping in self.__loader.target_map(query):
                    mapping_lines.append(f"\n-- {mapping.key_element}")
                    mapping_lines.extend(
                        f"-- {mapping.table}.{bracket(column)} <- {bracket(alias)}"
                        for column, alias in mapping.column_map.items()
                    )
                filepath = os.path.join(output_dir, f"{query.entry_point}_etl.sql")

                with open(filepath, "w", encoding="utf-8") as f:
                    f.write(f"-- ETL: {query.entry_point}\n")
                    f.write(f"-- Model: {query.model_name}\n")
                    f.write(f"-- Base Table: {query.base_table}\n")
                    f.write(f"-- Date Key: {query.date_key}\n\n")
                    f.write("-- ===== EXTRACT =====\n\n")
                    f.write(query.sql)
                    f.write("\n\n-- ===== TARGET MAPPING (not executable) =====\n")
                    f.write("\n".join(mapping_lines) + "\n")
            except Exception as e:
                errors.append(
                    f"Export failed for '{query.entry_point}': "
                    f"{type(e).__name__}: {e}"
                )

        if errors:
            raise RuntimeError(
                f"{len(errors)} entry point(s) failed during export:\n"
                + "\n".join(errors)
            )


if __name__ == "__main__":
    pass
