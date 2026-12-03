# Triage #51: MSSQL connection string values are not ODBC-escaped

Worktree `py_o3-odbc-conn-string-escaping`, branch `fix/51-odbc-conn-string-escaping`, base origin/master 74d5e87.
Baseline: `uv run --extra dev pytest -q` gives 1 failed (owner_only, #52), 1504 passed, 32 skipped.

## Vault

`vault-find pyodbc odbc connection string braces password`: no pattern on ODBC escaping. Nearest hit,
`[[mssql-server-image-doubles-as-pyodbc-test-client]]`, only confirms the integration harness can run a real
ODBC Driver 18 client (used for cycle 3).

## Pass 0: feedback loop

A scratch script built `MSSQLConnection` from a synthetic config with `PASSWORD="FAKE;Database=master"`, patched
`pyodbc`, called `.connection()` and printed the string passed to `pyodbc.connect`:

```
Driver={ODBC Driver 18 for SQL Server};Server=localhost;Database=SYNTHETIC_DB;Trusted_Connection=no;UID=sa;PWD=FAKE;Database=master;Encrypt=yes;TrustServerCertificate=no
keys: ['Driver', 'Server', 'Database', 'Trusted_Connection', 'UID', 'PWD', 'Database', 'Encrypt', 'TrustServerCertificate']
```

The password is cut to `FAKE` and the rest becomes extra keywords. The SQLDriverConnect docs say the first
occurrence of a repeated keyword wins. So an injected `Database` is ignored, but anything injected through PWD
lands before the real `Encrypt` and `TrustServerCertificate` and wins over them. That means a TLS downgrade:
`PWD=x;Encrypt=no;TrustServerCertificate=yes`. A `;` in SERVER or DATABASE can override `Trusted_Connection`,
UID or PWD the same way.

The draft RED tests (cycles 1 and 2 below) gave 7 failed and 6 passed against the current code.

## Construction sites (all places a connection string is built)

| Site | Builds a string? | Status |
|---|---|---|
| `src/sql/connection/mssql.py` `MSSQLConnection.connection()` | yes, `';'.join(f'{k}={v}')` | BUG: no escaping on any value |
| `src/dicom_ingest/cli.py` (`ingest-dicom`) | no, calls `MSSQLConnection.create_connection(O3).connection` | covered by the fix |
| `src/main.py` | no, calls `MSSQLConnection.create_connection` (O3 and Aura) | covered by the fix |
| `src/etl/pipeline/runner.py` | no, receives an already open connection | n/a |
| `scripts/mssql_integration.sh` | no ODBC string; sqlcmd/psql get passwords through `SQLCMDPASSWORD` / `PGPASSWORD` env vars; SA password is `It<hex>!` | fine |
| `tests/test_o3_writer_mssql.py` `_config` | no, goes through `MSSQLConnection` | covered by the fix |
| `tests/test_migration_mssql.py` `_connect` | yes, its own f-string; braces `PWD={...}` but does not double `}` | latent, test-only (the generated password has no `}`) |

## ODBC rules (SQLDriverConnect reference, learn.microsoft.com)

- Grammar: `attribute ::= keyword=value | DRIVER=[{]value[}]`. Values that contain `[]{}(),;?*=!@` and are not
  enclosed in braces "should be avoided". A braced value is passed intact to the driver.
- DRIVER needs braces only when the value contains `;`. The Driver Manager parses it; braces are conventional.
- If a keyword repeats, the first occurrence wins.
- Inside a braced value, `}` is written as `}}`. msodbcsql and unixODBC both parse it this way, and so do
  SQLAlchemy's `check_quote` and the pyodbc wiki. The SQLDriverConnect page does not spell this out. Cycle 3
  proves it against a real Driver 18.
- pyodbc passes the string verbatim to SQLDriverConnectW, so pyodbc itself does not escape.
- Braced UID, PWD, SERVER and DATABASE are accepted by msodbcsql. The repo's own `tests/test_migration_mssql.py`
  already connects with `PWD={...}` against Driver 18 in the integration container. `RetryExec={a;b}` in the
  msodbcsql docs is the same mechanism.

## Root cause (HIGH)

`MSSQLConnection.connection()` joins raw config values. Nothing quotes values that contain `;`, `{` or `}`.
`__connection_string()` returns a dict of raw values (existing tests assert on that dict), and the join is the only
serialisation step. The existing tests never look at the joined string, so nothing caught this.

## Fix design

Add a module-level helper in `sql/connection/mssql.py` that serialises the attribute dict:
- Driver: strip one surrounding `{...}` if present, then always brace it, doubling any `}`. The `.env` and every
  test config give `{ODBC Driver 1x for SQL Server}` already braced, so naive quoting would double-brace it.
- Every other value: brace it with `}` doubled when it contains `;`, `{` or `}` or has leading or trailing
  whitespace. Otherwise leave it raw. This is the SQLAlchemy `check_quote` rule, widened. Plain configs produce a
  byte-identical string, and `Encrypt=yes` and similar constants stay unbraced.
- Keep `__connection_string()` returning raw values, so the existing tests are unchanged.

A scratch prototype of the helper was checked with the reference parser for `;`, `}`, `{x}`, `{`, spaces, `=`,
`a}}b;` and the empty string. All of them round-trip.

## advisor

No `advisor` tool in this session; step skipped.
