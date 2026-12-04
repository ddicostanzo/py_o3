"""ETL orchestration: export extract SQL and its O3 target mapping as files (offline-only, #43)."""

from __future__ import annotations

import os
import re

from etl.pipeline.extractor import Extractor, bracket, check_no_control_characters
from etl.pipeline.loader import Loader

# An entry point name becomes part of a file name: letters, digits, "_" and "-" only, so it can name neither a
# directory, a drive nor a parent (#94).
_ENTRY_POINT_NAME = re.compile(r"[A-Za-z0-9_-]+")


def _output_path(output_dir: str, entry_point: str) -> str:
    """The SQL file path for an entry point, refused unless it is a plain name resolving inside ``output_dir``.

    Args:
        output_dir: The export directory.
        entry_point: The entry point name.

    Returns:
        ``<output_dir>/<entry_point>_etl.sql``.

    Raises:
        ValueError: If the name breaks the name rule or the path resolves outside ``output_dir``. The name
            itself is not echoed.
    """
    if not _ENTRY_POINT_NAME.fullmatch(entry_point):
        raise ValueError("Invalid entry point name: use only letters, digits, '_' and '-'.")
    path = os.path.join(output_dir, f"{entry_point}_etl.sql")
    root = os.path.realpath(output_dir)
    resolved = os.path.realpath(path)
    if resolved == root or os.path.commonpath([root, resolved]) != root:
        raise ValueError("Output file would resolve outside the output directory.")
    return path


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

    def __render(self, entry_point: str, date_basis: str | None, lookback_days: int | None) -> str:
        """The full text of one entry point's SQL file; every value in a comment line is checked first."""
        query = self.__extractor.generate_query(entry_point, date_basis, lookback_days)
        mapping_lines = []
        for mapping in self.__loader.target_map(query):
            mapping_lines.append(f"\n-- {check_no_control_characters(mapping.key_element)}")
            table = check_no_control_characters(mapping.table)
            mapping_lines.extend(
                f"-- {table}.{bracket(column)} <- {bracket(alias)}"
                for column, alias in mapping.column_map.items()
            )
        header = [("ETL", query.entry_point), ("Model", query.model_name), ("Base Table", query.base_table),
                  ("Date Key", query.date_key)]
        lines = [f"-- {label}: {check_no_control_characters(value)}" for label, value in header]
        return ("\n".join(lines) + "\n\n"
                + "-- ===== EXTRACT =====\n\n"
                + query.sql
                + "\n\n-- ===== TARGET MAPPING (not executable) =====\n"
                + "\n".join(mapping_lines) + "\n")

    def export_sql(
        self,
        output_dir: str,
        entry_points: list[str] | None = None,
        date_basis: str | None = None,
        lookback_days: int | None = None,
    ) -> None:
        """Write ``<entry_point>_etl.sql`` files to ``output_dir``.

        Each file holds the extract SELECT and a commented TARGET MAPPING block with one
        ``-- <table>.[<column>] <- [<source alias>]`` line per mapped column. Entry point names must match
        ``[A-Za-z0-9_-]+`` and every file must resolve inside ``output_dir`` (#94).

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
            If any entry point fails (query generation, mapping, a name or value check, or writing); the other
            entry points are still written.
        """
        os.makedirs(output_dir, exist_ok=True)
        names = entry_points if entry_points else self.__extractor.entry_point_names

        errors: list[str] = []
        for number, name in enumerate(names, 1):
            # a name that breaks the rule is not echoed; it is named by its position instead
            label = repr(name) if _ENTRY_POINT_NAME.fullmatch(name) else f"entry point #{number}"
            try:
                path = _output_path(output_dir, name)
                text = self.__render(name, date_basis, lookback_days)
                with open(path, "w", encoding="utf-8") as f:
                    f.write(text)
            except Exception as e:
                errors.append(f"Export failed for {label}: {type(e).__name__}: {e}")

        if errors:
            raise RuntimeError(
                f"{len(errors)} entry point(s) failed during export:\n"
                + "\n".join(errors)
            )


if __name__ == "__main__":
    pass
