"""Command-line interface for O3 schema parsing and SQL generation."""
from __future__ import annotations

import argparse
import json
import os
import sys

from api.workflow import create_model, ddl_commands, write_sql_to_text
from helpers.enums import SupportedSQLServers
from helpers.same_file import same_file

INCLUDE_LOOKUP_DEPRECATED = ("Warning: --include-lookup is deprecated and ignored: StandardValuesLookup is always "
                             "included (every coded column references it)")


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="py-o3",
        description="Parse an O3 JSON schema and generate SQL DDL for database creation.",
    )
    parser.add_argument(
        "-i", "--input",
        required=True,
        help="Path to the O3 JSON schema file.",
    )
    parser.add_argument(
        "-o", "--output",
        required=True,
        help="Path for the output SQL file.",
    )
    parser.add_argument(
        "-s", "--server",
        choices=["mssql", "psql"],
        default="mssql",
        help="Target SQL server type (default: mssql).",
    )
    parser.add_argument(
        "--phi-allowed",
        action="store_true",
        default=False,
        help="Allow PHI columns (MRN) to be NOT NULL.",
    )
    parser.add_argument(
        "--clean",
        action="store_true",
        default=False,
        help="Clean common typos and data type issues during parsing.",
    )
    parser.add_argument(
        "--include-lookup",
        action="store_true",
        default=False,
        help="Deprecated, ignored: StandardValuesLookup and its INSERT commands are always included.",
    )
    parser.add_argument(
        "--include-patient-hash",
        action="store_true",
        default=False,
        help="Include the PatientIdentifierHash table.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    """Entry point for the py-o3 CLI."""
    argv = sys.argv[1:] if argv is None else argv
    if argv and argv[0] == "ingest-dicom":
        from dicom_ingest.cli import main as ingest_main  # lazy: the DDL path needs no numpy/pydicom

        return ingest_main(argv[1:])
    if argv and argv[0] in ("migration-draft", "migrate"):
        from migrations.cli import main as migrations_main  # lazy: the DDL path needs no migrations package

        return migrations_main(argv)
    if argv and argv[0] == "load-aria":
        from aria_load.cli import main as load_aria_main  # lazy: the DDL path needs no loader or pyodbc

        return load_aria_main(argv[1:])
    parser = _build_parser()
    args = parser.parse_args(argv)
    if args.include_lookup:
        print(INCLUDE_LOOKUP_DEPRECATED, file=sys.stderr)

    if same_file(args.input, args.output):
        print("Error: --output is the input schema file; nothing was written", file=sys.stderr)
        return 1

    server_map = {
        "mssql": SupportedSQLServers.MSSQL,
        "psql": SupportedSQLServers.PSQL,
    }
    sql_type = server_map[args.server]

    try:
        model = create_model(args.input, clean=args.clean)
        if not model.key_elements:
            raise ValueError("the file holds no key elements")
    except OSError as e:
        print(f"Error: {e}", file=sys.stderr)
        return 1
    except (json.JSONDecodeError, KeyError, TypeError, AttributeError) as e:
        print(f"Error: Failed to parse input schema: {e}", file=sys.stderr)
        return 1
    except ValueError as e:  # an unrecognized MoreThanOneValueAllowed flag (#270 D2); also a UnicodeDecodeError
        # (a ValueError subclass) from reading the schema file
        print(f"Error: Invalid input schema: {e}", file=sys.stderr)
        return 1

    try:
        all_commands = ddl_commands(model, sql_type, args.input, clean=args.clean, phi_allowed=args.phi_allowed,
                                    include_patient_hash=args.include_patient_hash)

        output_dir = os.path.dirname(args.output)
        if output_dir:
            os.makedirs(output_dir, exist_ok=True)

        write_sql_to_text(args.output, all_commands, write_mode="w")
        print(f"SQL written to {args.output}")

        return 0
    except (ValueError, TypeError) as e:
        print(f"Error during SQL generation: {e}", file=sys.stderr)
        return 1
    except OSError as e:
        print(f"Error: {e}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
