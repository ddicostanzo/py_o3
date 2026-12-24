"""Generate the byte-identity artifacts (spec AC11, AC19) from the checkout in the working directory into argv[1]."""
import hashlib
import pathlib
import sys

out = pathlib.Path(sys.argv[1])
out.mkdir(parents=True, exist_ok=True)
sys.path.insert(0, str(pathlib.Path("src").resolve()))
from api.workflow import canonical_build_flags  # noqa: E402
from cli import main  # noqa: E402
from migrations.decisions import load_decisions  # noqa: E402
from migrations.mssql_script import migration_script  # noqa: E402

for clean in (False, True):
    name = f"ddl_mssql{'_clean' if clean else ''}.sql"
    args = ["-i", "src/Resources/O3_20261106_Fixed.json", "-o", str(out / name), "--phi-allowed", "--include-patient-hash"]
    if clean:
        args.append("--clean")
    assert main(args) == 0
flags = dict(phi_allowed=True, include_patient_hash=True)
validated = load_decisions(pathlib.Path("tests/fixtures/migrations/real/0001_O3_20250128_Fixed_to_O3_20261106_Fixed.json"),
                           pathlib.Path("src/Resources"), **flags)
(out / "real_0001.sql").write_bytes(migration_script(validated, canonical_build_flags(**flags),
                                                     schemas_dir=pathlib.Path("src/Resources")).encode("utf-8"))
for f in sorted(out.iterdir()):
    data = f.read_bytes()
    assert data, f
    print(f.name, len(data), hashlib.sha256(data).hexdigest())
