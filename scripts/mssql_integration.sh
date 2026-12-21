#!/usr/bin/env bash
# Container harness for the generated O3 DDL, the DICOM writer (issue #8, task-09) and the schema migrations (AC6-AC13).
#  1. Generates the CLI DDL on the host for 2025 and 2026 _Fixed, both dialects. Every build holds StandardValuesLookup
#     and one foreign key per coded column (#253), so no command passes --include-lookup (a deprecated no-op).
#  2. Loads each file into a fresh SQL Server 2022 / PostgreSQL 16 database (sqlcmd -b / psql ON_ERROR_STOP=1) and
#     asserts base-table count, FK count (per CREATE TABLE / FOREIGN KEY occurrence), the foreign keys that reference
#     the lookup (one per coded column), the O3SchemaVersion row (file, hash and the literal BuildFlags of each load),
#     that a value name ('Male') in Patient.SexAtBirthId is refused by the FK while its O3 code is accepted, and that the
#     one non-ASCII label (O3_0030070_00026, curly quotes) reads back as the model's raw value name (compared in the
#     server on the bytes of its UTF-8 / UTF-16 form, so no client encoding can hide a mangled label, #255).
#     On PostgreSQL it also counts the <T>History tables and
#     the history triggers (#44) and, for 2026 _Fixed, runs one synthetic row through INSERT, UPDATE, DELETE and
#     TRUNCATE on StandardValuesLookup to check the trigger-based history periods and the read-only history guard (#92).
#  3. Runs tests/test_o3_writer_mssql.py, tests/test_migration_mssql.py and tests/test_aria_load_mssql.py (pyodbc and
#     sqlcmd; the server image doubles as the client) in one pytest run and fails on any skip in any file.
#     The writer and migration tests build their own databases from the CLI DDL; the migration tests also check the
#     coded foreign keys and codes after a 2025 -> 2026 migration and that a coded <-> plain copy fails closed.
#     The load-aria test builds its own databases on the same instance: a synthetic Aria DWH (tests/fixtures/aria_dwh)
#     and an O3 database from the CLI DDL (--phi-allowed --clean). It points MSSQLConnection at both by patching
#     create_connection per ServerToConnect (the AURA_* and O3_* keys), so no .env file exists under /work.
# One private network, --rm containers, no published ports; the trap removes every container and the network.
# Passwords are random and travel by environment variable only (never as a command-line value).
set -euo pipefail

MSSQL_IMAGE=mcr.microsoft.com/mssql/server:2022-latest
PG_IMAGE=postgres:16-alpine
REPO=$(cd "$(dirname "$0")/.." && pwd)
TAG=py-o3-it-$$
UV=$(command -v uv) || { echo "uv not found on PATH" >&2; exit 1; }
# The Python uv uses here and in the client container (which has none, so uv downloads it). Without a pin uv takes
# the newest release (3.15 at the time), which has no pyodbc wheel; the client image has no compiler to build one.
export UV_PYTHON="${UV_PYTHON:-3.13}"
WORK=$(mktemp -d)
trap 'rm -rf -- "$WORK"' EXIT  # replaced by the full cleanup below

export MSSQL_SA_PASSWORD="It$(openssl rand -hex 16)!"
export POSTGRES_PASSWORD="pg$(openssl rand -hex 16)"
export SQLCMDPASSWORD="$MSSQL_SA_PASSWORD" PGPASSWORD="$POSTGRES_PASSWORD"  # read by sqlcmd / psql in docker exec -e
export PY_O3_IT_MSSQL_PASSWORD="$MSSQL_SA_PASSWORD"  # read by the pyodbc test client via docker run -e

cleanup() {
  docker rm -f "$TAG-db" "$TAG-pg" "$TAG-client" >/dev/null 2>&1 || true
  docker network rm "$TAG" >/dev/null 2>&1 || true
  rm -rf -- "$WORK"
}
trap cleanup EXIT

fail() { echo "FAIL: $*" >&2; exit 1; }

docker network create "$TAG" >/dev/null
docker run -d --rm --name "$TAG-db" --network "$TAG" -e ACCEPT_EULA=Y -e MSSQL_SA_PASSWORD "$MSSQL_IMAGE" >/dev/null
docker run -d --rm --name "$TAG-pg" --network "$TAG" -e POSTGRES_PASSWORD "$PG_IMAGE" >/dev/null

sqlcmd_() { docker exec -e SQLCMDPASSWORD "$TAG-db" /opt/mssql-tools18/bin/sqlcmd -b -C -S localhost -U sa "$@"; }
# -h 127.0.0.1: the image's temporary init server listens on the socket only, so this waits for the real one
psql_() { docker exec -e PGPASSWORD "$TAG-pg" psql -h 127.0.0.1 -U postgres -X -q -A -t -v ON_ERROR_STOP=1 "$@"; }

# 1. DDL on the host (flags as in the README; the lookup is always built, so there is no --include-lookup; the 2025
# duplicate NumericCode is one row, #20)
gen() { # <schema file> <server> <out> [extra flags]
  local schema=$1 server=$2 out=$3; shift 3
  (cd "$REPO" && uv run --locked py-o3 -i "src/Resources/$schema" -o "$out" -s "$server" --phi-allowed \
    --include-patient-hash "$@" >/dev/null)
}
VARIANTS=(O3_20250128_Fixed.json O3_20261106_Fixed.json)
for v in "${VARIANTS[@]}"; do
  for server in mssql psql; do
    gen "$v" "$server" "$WORK/$v.$server.sql"
  done
done

# 2. wait for the servers (bounded)
for i in $(seq 60); do  # ~2 min
  sqlcmd_ -Q "SELECT 1" >/dev/null 2>&1 && break
  [ "$i" = 60 ] && fail "SQL Server did not start"
  sleep 2
done
for i in $(seq 30); do  # ~1 min
  psql_ -c "SELECT 1" >/dev/null 2>&1 && break
  [ "$i" = 30 ] && fail "PostgreSQL did not start"
  sleep 2
done

check() { # <label> <expected> <actual>
  [ "$2" = "$3" ] || fail "$1: expected $2, got $3"
  printf '  %-12s expected %-6s actual %s\n' "$1" "$2" "$3"
}
occurrences() { { grep -o "$1" "$2" || true; } | wc -l | tr -d '[:space:]'; }

load() { # <schema file> <server> <sql file>
  local schema=$1 server=$2 file=$3 db out tables fks row
  db="o3_${schema:3:8}_$server"  # e.g. o3_20261106_mssql
  local want_tables want_fks want_hash want_flags
  case "$schema" in  # literal, mirroring the flags gen() passes: --phi-allowed --include-patient-hash (+ the lookup, always)
    O3_20250128_Fixed.json) want_flags=include_lookup,include_patient_hash,phi_allowed ;;
    O3_20261106_Fixed.json) want_flags=include_lookup,include_patient_hash,phi_allowed ;;
    *) fail "no expected BuildFlags for $schema" ;;
  esac
  want_tables=$(occurrences 'CREATE TABLE' "$file")
  want_fks=$(occurrences 'FOREIGN KEY' "$file")
  want_hash=$(sha256sum "$REPO/src/Resources/$schema" | cut -d' ' -f1)
  echo "== $schema on $server (database $db)"
  # a non-zero exit fails the script: a failed statement in a GO-less batch does not stop the later ones
  if [ "$server" = mssql ]; then
    sqlcmd_ -Q "CREATE DATABASE $db" >/dev/null || fail "create database $db"
    docker cp "$file" "$TAG-db:/tmp/$db.sql"
    out=$(sqlcmd_ -d "$db" -i "/tmp/$db.sql" 2>&1) || { echo "$out" | head -20 >&2; fail "sqlcmd -b load of $schema"; }
    q() { sqlcmd_ -d "$db" -h -1 -W -Q "SET NOCOUNT ON; $1" | tr -d '\r' | head -1; }
    tables=$(q "SELECT COUNT(*) FROM sys.tables WHERE temporal_type <> 1")
    fks=$(q "SELECT COUNT(*) FROM sys.foreign_keys")
  else
    psql_ -c "CREATE DATABASE $db" >/dev/null || fail "create database $db"
    docker cp "$file" "$TAG-pg:/tmp/$db.sql"
    out=$(psql_ -d "$db" -f "/tmp/$db.sql" 2>&1) || { echo "$out" | head -20 >&2; fail "psql load of $schema"; }
    q() { psql_ -d "$db" -c "$1" | head -1; }
    tables=$(q "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='public' AND table_type='BASE TABLE'")
    fks=$(q "SELECT COUNT(*) FROM information_schema.table_constraints WHERE table_schema='public' AND constraint_type='FOREIGN KEY'")
  fi
  check "base tables" "$want_tables" "$tables"
  check "foreign keys" "$want_fks" "$fks"
  check "version rows" 1 "$(q 'SELECT COUNT(*) FROM O3SchemaVersion')"
  if [ "$server" = mssql ]; then
    row=$(q "SELECT RTRIM(SchemaFile) + ' ' + SchemaSha256 FROM O3SchemaVersion")
  else
    row=$(q "SELECT SchemaFile || ' ' || SchemaSha256 FROM O3SchemaVersion")
  fi
  check "version" "$schema $want_hash" "$row"
  check "build flags" "$want_flags" "$(q 'SELECT BuildFlags FROM O3SchemaVersion')"
  coded_foreign_keys "$schema" "$server" "$file" q
  coded_values_round_trip "$schema" "$server" "$db"
  if [ "$server" = psql ]; then  # trigger-based history (#44): every table but the plain owned ones
    # counted in the database, not the file: every base table but O3SchemaVersion and AriaSourceKey (plain, not
    # versioned) has exactly one history table
    local history tracked
    history=$(q "SELECT COUNT(*) FROM information_schema.columns WHERE table_schema='public' AND column_name='validto'")
    check "history tbls" "$(( tables - 2 - history ))" "$history"
    check "history file" "$(occurrences 'History (LIKE ' "$file")" "$history"
    tracked=$(q "SELECT COUNT(DISTINCT c.relname) FROM pg_trigger t JOIN pg_class c ON c.oid = t.tgrelid
      JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = 'public' AND NOT t.tgisinternal")
    check "tracked tbls" "$(( 2 * history ))" "$tracked"  # <T> and <T>History (#92)
    check "triggers" "$(( 5 * history ))" "$(q "SELECT COUNT(*) FROM pg_trigger t JOIN pg_class c ON c.oid = t.tgrelid
      JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = 'public' AND NOT t.tgisinternal
      AND t.tgname IN ('o3_history_stamp', 'o3_history_capture', 'o3_history_no_truncate', 'o3_history_read_only')")"
    if [ "$schema" = O3_20261106_Fixed.json ]; then
      psql_history_lifecycle "$db"
    fi
  fi
}

# Every coded column references the lookup (#253): the foreign keys that reference it are the file's
# "REFERENCES StandardValuesLookup (NumericCode)" statements, in both dialects
coded_foreign_keys() { # <schema file> <server> <sql file> <query function>
  local schema=$1 server=$2 file=$3 query=$4 want
  want=$(occurrences 'REFERENCES StandardValuesLookup (NumericCode)' "$file")
  [ "$want" -gt 100 ] || fail "$schema on $server: only $want coded foreign keys in the DDL"
  if [ "$server" = mssql ]; then
    check "coded fks" "$want" "$($query "SELECT COUNT(*) FROM sys.foreign_keys WHERE referenced_object_id = OBJECT_ID('StandardValuesLookup')")"
  else
    check "coded fks" "$want" "$($query "SELECT COUNT(*) FROM pg_constraint WHERE contype = 'f' AND confrelid = 'standardvalueslookup'::regclass")"
  fi
}

LABEL_CODE=O3_0030070_00026  # DiagStaging_Histology: the one value name with non-ASCII characters (curly quotes)
MALE_CODE=O3_0010100_00001   # Patient_SexAtBirth: Male

label_hex() { # <schema file>: the model's raw value name of LABEL_CODE as "<UTF-8 hex> <UTF-16LE hex>" (ASCII only)
  (cd "$REPO" && uv run --locked python - "src/Resources/$1" "$LABEL_CODE" <<'PY'
import sys
import warnings

warnings.simplefilter("ignore")
from api.workflow import create_model

model = create_model(sys.argv[1], clean=False)  # the DDL is generated without --clean
(label,) = {x.value_name for values in model.standard_value_lists.values() for x in values
            if str(x.numeric_code) == sys.argv[2]}
assert not label.isascii()
print(label.encode("utf-8").hex(), label.encode("utf-16-le").hex().upper())
PY
  )
}

fk_name() { # <server>: the lowercased name of the Patient.SexAtBirthId foreign key, from the code that emits it
  (cd "$REPO" && uv run --locked python - "$1" <<'PY'
import sys
import warnings

warnings.simplefilter("ignore")
from helpers.enums import SupportedSQLServers
from sql.data_model_to_sql.foreign_keys import coded_foreign_key_name

server = {"mssql": SupportedSQLServers.MSSQL, "psql": SupportedSQLServers.PSQL}[sys.argv[1]]
print(coded_foreign_key_name("Patient", "SexAtBirthId", server).lower())
PY
  )
}

coded_values_round_trip() { # <schema file> <server> <db>: the FK refuses a value name; the curly-quote label reads back
  local schema=$1 server=$2 db=$3 hexes hex8 hex16 cols="MRN, PatIDS, SexAtBirthId, HistoryUser" extra="" out fk
  if [ "$schema" = O3_20250128_Fixed.json ]; then  # the 2025 Patient has more NOT NULL columns (synthetic values)
    cols="$cols, DateOfBirth, YearOfBirth, AgeAtDeath"
    extra=", '1900-01-01', 1900, 0"
  fi
  insert() { echo "INSERT INTO Patient ($cols) VALUES ('SYNTHETIC_MRN', 'FAKE', '$1', 'FAKE'$extra)"; }
  # the O3 code is accepted (rolled back), the value name is refused by the foreign key, and nothing is stored
  if [ "$server" = mssql ]; then
    sqlcmd_ -d "$db" -Q "BEGIN TRAN; $(insert "$MALE_CODE"); ROLLBACK TRAN" >/dev/null || fail "$schema: Patient insert with a code failed"
    if out=$(sqlcmd_ -d "$db" -Q "$(insert Male)" 2>&1); then fail "$schema on mssql: a value name was accepted in SexAtBirthId"; fi
  else
    psql_ -d "$db" -c "BEGIN; $(insert "$MALE_CODE"); ROLLBACK" >/dev/null || fail "$schema: Patient insert with a code failed"
    if out=$(psql_ -d "$db" -c "$(insert Male)" 2>&1); then fail "$schema on psql: a value name was accepted in SexAtBirthId"; fi
  fi
  # the refusal names the constraint: SQL Server writes "... conflicted with the FOREIGN KEY constraint "<name>"" and
  # PostgreSQL "... violates foreign key constraint "<name>"" (the name comes from coded_foreign_key_name, lowercased
  # here because PostgreSQL folds it and the message is lowercased for the match)
  out=${out,,}
  fk=$(fk_name "$server") || fail "could not read the SexAtBirthId foreign key name for $server"
  case "$out" in
    *'foreign key constraint "'"$fk"'"'*) ;;
    *) echo "$out" >&2; fail "$schema on $server: the value name was refused, but not by the SexAtBirthId foreign key" ;;
  esac
  hexes=$(label_hex "$schema") || fail "could not read the model's label of $LABEL_CODE"
  hex8=${hexes% *}
  hex16=${hexes#* }
  if [ "$server" = mssql ]; then
    check "curly label" 1 "$(q "SELECT COUNT(*) FROM StandardValuesLookup WHERE NumericCode = '$LABEL_CODE' AND CONVERT(varchar(max), CONVERT(varbinary(max), CONVERT(nvarchar(max), StandardValueItemName)), 2) = '$hex16'")"
  else
    check "curly label" 1 "$(q "SELECT COUNT(*) FROM StandardValuesLookup WHERE NumericCode = '$LABEL_CODE' AND encode(convert_to(StandardValueItemName, 'UTF8'), 'hex') = '$hex8'")"
  fi
}

psql_history_lifecycle() { # <db>: one synthetic row (no PHI) through the history triggers on StandardValuesLookup
  local db=$1 t1 t2 key="NumericCode = 'SYNTHETIC_44'"
  hq() { psql_ -d "$db" -c "$1" | head -1; }  # each call is its own transaction, so now() moves between calls
  asof() { # <timestamptz text>: the row's name as of that time, by the README's as-of query
    hq "SELECT StandardValueItemName FROM (SELECT NumericCode, StandardValueItemName FROM StandardValuesLookup
        WHERE HistoryDateTime <= '$1' UNION ALL SELECT NumericCode, StandardValueItemName FROM StandardValuesLookupHistory
        WHERE HistoryDateTime <= '$1' AND '$1' < ValidTo) s WHERE $key"
  }
  echo "  -- history lifecycle on StandardValuesLookup"
  # INSERT with an explicit old HistoryDateTime: the stamp trigger replaces it with the transaction time
  t1=$(hq "INSERT INTO StandardValuesLookup (KeyElement, Attribute, StandardValueItemName, NumericCode, HistoryUser,
      HistoryDateTime) VALUES ('SYNTHETIC_KE', 'SYNTHETIC_ATTR', 'SYNTHETIC_ITEM_1', 'SYNTHETIC_44', 'SYNTHETIC_USER',
      '2000-01-01T00:00:00Z') RETURNING HistoryDateTime::text")
  check "insert stamp" t "$(hq "SELECT '$t1'::timestamptz > '2000-01-02'::timestamptz")"
  check "history rows" 0 "$(hq "SELECT COUNT(*) FROM StandardValuesLookupHistory WHERE $key")"
  # UPDATE (a later transaction): HistoryDateTime moves on; the old version is kept with the period [t1, t2)
  t2=$(hq "UPDATE StandardValuesLookup SET StandardValueItemName = 'SYNTHETIC_ITEM_2', HistoryDateTime = '2000-01-01'
      WHERE $key RETURNING HistoryDateTime::text")
  check "update stamp" t "$(hq "SELECT '$t2'::timestamptz > '$t1'::timestamptz")"
  check "history rows" 1 "$(hq "SELECT COUNT(*) FROM StandardValuesLookupHistory WHERE $key")"
  check "update period" t "$(hq "SELECT StandardValueItemName = 'SYNTHETIC_ITEM_1' AND HistoryDateTime = '$t1'
      AND ValidTo = '$t2' AND HistoryUser = 'SYNTHETIC_USER' AND ActiveFlag FROM StandardValuesLookupHistory WHERE $key")"
  check "as of t1" SYNTHETIC_ITEM_1 "$(asof "$t1")"
  check "as of t2" SYNTHETIC_ITEM_2 "$(asof "$t2")"
  # DELETE: the last version goes to history with the period [t2, delete time)
  psql_ -d "$db" -c "DELETE FROM StandardValuesLookup WHERE $key" >/dev/null
  check "history rows" 2 "$(hq "SELECT COUNT(*) FROM StandardValuesLookupHistory WHERE $key")"
  check "delete period" t "$(hq "SELECT HistoryDateTime = '$t2' AND ValidTo > '$t2' FROM StandardValuesLookupHistory
      WHERE $key AND StandardValueItemName = 'SYNTHETIC_ITEM_2'")"
  check "as of t2" SYNTHETIC_ITEM_2 "$(asof "$t2")"
  local now gone
  now=$(hq 'SELECT now()::text')  # assigned first, so a psql failure stops the script here
  gone=$(asof "$now")
  check "as of now" "" "$gone"
  # A transaction that started before the version it changes was written is refused (SQL Server: error 13535):
  # "late" begins, sleeps, then updates; meanwhile a later-starting UPDATE commits a newer version of the same row
  psql_ -d "$db" -c "INSERT INTO StandardValuesLookup (KeyElement, Attribute, StandardValueItemName, NumericCode,
      HistoryUser) VALUES ('SYNTHETIC_KE', 'SYNTHETIC_ATTR', 'SYNTHETIC_ITEM_A', 'SYNTHETIC_45', 'SYNTHETIC_USER')" >/dev/null
  psql_ -d "$db" -c "BEGIN; SELECT pg_sleep(4); UPDATE StandardValuesLookup SET StandardValueItemName = 'SYNTHETIC_LATE'
      WHERE NumericCode = 'SYNTHETIC_45'; COMMIT;" >"$WORK/late.out" 2>&1 &
  local late=$!
  sleep 2
  psql_ -d "$db" -c "UPDATE StandardValuesLookup SET StandardValueItemName = 'SYNTHETIC_ITEM_B'
      WHERE NumericCode = 'SYNTHETIC_45'" >/dev/null
  if wait "$late"; then fail "an UPDATE from an older transaction wrote a backwards history period"; fi
  grep -q "would end" "$WORK/late.out" || { cat "$WORK/late.out" >&2; fail "late UPDATE failed for another reason"; }
  check "late refused" SYNTHETIC_ITEM_B "$(hq "SELECT StandardValueItemName FROM StandardValuesLookup
      WHERE NumericCode = 'SYNTHETIC_45'")"
  check "no backwards" 0 "$(hq "SELECT COUNT(*) FROM StandardValuesLookupHistory WHERE ValidTo < HistoryDateTime")"
  psql_ -d "$db" -c "DELETE FROM StandardValuesLookup WHERE NumericCode = 'SYNTHETIC_45'" >/dev/null
  # TRUNCATE is refused, as SQL Server refuses it on a temporal table; the lookup rows survive. The coded columns'
  # foreign keys reference the lookup, and PostgreSQL refuses a plain TRUNCATE of a referenced table before any trigger
  # runs ("cannot truncate a table referenced in a foreign key constraint"); CASCADE lists every referencing table,
  # whose BEFORE TRUNCATE guard raises, so the statement still fails by o3_history_no_truncate and removes nothing
  local out
  if out=$(psql_ -d "$db" -c "TRUNCATE StandardValuesLookup CASCADE" 2>&1); then fail "TRUNCATE on a history table succeeded"; fi
  case "$out" in
    *"TRUNCATE is not allowed on history-tracked table"*) ;;
    *) echo "$out" >&2; fail "TRUNCATE failed, but not by the o3_history_no_truncate trigger" ;;
  esac
  check "truncate" t "$(hq "SELECT COUNT(*) > 0 FROM StandardValuesLookup")"
  # the history table is read-only except to o3_history_capture (#92), as SQL Server refuses DML on it (13559)
  local stmt
  for stmt in "UPDATE StandardValuesLookupHistory SET StandardValueItemName = 'SYNTHETIC_X' WHERE $key"               "DELETE FROM StandardValuesLookupHistory WHERE $key"               "INSERT INTO StandardValuesLookupHistory SELECT * FROM StandardValuesLookupHistory WHERE $key"               "TRUNCATE StandardValuesLookupHistory"; do
    if out=$(psql_ -d "$db" -c "$stmt" 2>&1); then fail "history table accepted: ${stmt%% *}"; fi
    local want="${stmt%% *} is not allowed on history table"  # o3_history_read_only
    [ "${stmt%% *}" = TRUNCATE ] && want="TRUNCATE is not allowed on history-tracked table"  # o3_history_no_truncate
    case "$out" in
      *"$want"*) ;;
      *) echo "$out" >&2; fail "${stmt%% *} on a history table failed, but not by its guard trigger" ;;
    esac
  done
  check "history kept" 2 "$(hq "SELECT COUNT(*) FROM StandardValuesLookupHistory WHERE $key")"
  # maintenance: the table owner disables the guard in one transaction; leave no synthetic rows behind
  psql_ -d "$db" -c "BEGIN; ALTER TABLE StandardValuesLookupHistory DISABLE TRIGGER o3_history_read_only;
      DELETE FROM StandardValuesLookupHistory WHERE NumericCode IN ('SYNTHETIC_44', 'SYNTHETIC_45');
      ALTER TABLE StandardValuesLookupHistory ENABLE TRIGGER o3_history_read_only; COMMIT;" >/dev/null
  check "synthetic gone" 0 "$(hq "SELECT COUNT(*) FROM StandardValuesLookupHistory
      WHERE NumericCode IN ('SYNTHETIC_44', 'SYNTHETIC_45')")"
  check "guard enabled" O "$(hq "SELECT tgenabled FROM pg_trigger WHERE tgname = 'o3_history_read_only'
      AND tgrelid = 'standardvalueslookuphistory'::regclass")"
}

for v in "${VARIANTS[@]}"; do
  for server in mssql psql; do
    load "${v%%:*}" "$server" "$WORK/${v%%:*}.$server.sql"
  done
done

# 3. pyodbc writer test. The client gets a tarball of git's file list only (tracked, plus untracked files that are not
# ignored, so a local run still tests the working tree), never the repo itself: ignored local files (.env*, DICOM
# folders, Sql_Commands/, tool caches) stay on the host (#16). The image has no git, so the list is built here; the
# [ -e ] filter drops tracked files deleted locally. Any skipped test fails the run (a missing driver would otherwise
# skip silently). git is installed in the client only so uv can fetch the rt_dvh git dependency (a git+https pin since
# #176); the source still arrives as the tarball, never as a clone.
(cd "$REPO" && git ls-files -z --cached --others --exclude-standard \
  | while IFS= read -r -d '' f; do if [ -e "$f" ]; then printf '%s\0' "$f"; fi; done \
  | tar --null -T - -cf "$WORK/src.tar") || fail "could not build the source tarball"
echo "== writer test (2026 _Fixed, Pelvis - Prostate), migration tests (AC6-AC11, AC13) and load-aria test"
docker run --rm --name "$TAG-client" --network "$TAG" --user root --entrypoint bash \
  -v "$WORK/src.tar":/src.tar:ro -v "$UV":/usr/local/bin/uv:ro \
  -e PY_O3_IT_MSSQL_PASSWORD -e PY_O3_IT_MSSQL_HOST="$TAG-db" -e UV_PYTHON \
  "$MSSQL_IMAGE" -c 'set -o pipefail; { command -v git >/dev/null || { apt-get update -qq \
      && DEBIAN_FRONTEND=noninteractive apt-get install -y -qq --no-install-recommends git ca-certificates >/dev/null; } \
      || { echo "FAIL: could not install git (needed for the rt_dvh git dependency)" >&2; exit 1; }; } \
    && mkdir /work && tar -C /work -xf /src.tar \
    && { [ -z "$(find /work \( -name .env -o -name ".env.*" \) ! -name .env.example)" ] || { echo "FAIL: ignored env file copied" >&2; exit 1; }; } \
    && cd /work && uv run --locked -q --extra dev pytest -q --tb=short -rs --durations=5 tests/test_o3_writer_mssql.py tests/test_migration_mssql.py tests/test_aria_load_mssql.py "$@" | tee /tmp/pytest.out \
    && { ! grep -Eq "[0-9]+ skipped" /tmp/pytest.out || { echo "FAIL: integration tests were skipped" >&2; exit 1; }; }' bash "$@"

echo "OK: all loads, writer tests, migration tests and load-aria tests passed"
