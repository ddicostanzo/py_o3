"""Independent check that a file is readable by its owner only (icacls on Windows, st_mode elsewhere)."""
import os
import subprocess
from pathlib import Path


def assert_owner_only(path: Path) -> None:
    """POSIX: mode 0600. Windows: icacls lists exactly one explicit ACE, full control for the current user."""
    if os.name != "nt":
        assert path.stat().st_mode & 0o777 == 0o600
        return
    out = subprocess.run(["icacls", str(path)], capture_output=True, text=True, check=True).stdout
    aces = [ln.strip() for ln in out[len(str(path)):].split("\n\n")[0].splitlines() if ln.strip()]
    assert len(aces) == 1, aces
    assert aces[0].lower().endswith("\\" + f"{os.environ['USERNAME'].lower()}:(f)"), aces  # no (I): not inherited


def assert_owned_by_current_user(path: Path) -> None:
    """Windows only: the file's owner (Get-Acl) is the account running the tests (whoami)."""
    # drop PSModulePath: under a pwsh 7 parent (the CI default) Windows PowerShell 5.1 would try to load pwsh 7's
    # Microsoft.PowerShell.Security and fail to find Get-Acl
    env = {k: v for k, v in os.environ.items() if k.upper() != "PSMODULEPATH"} | {"PY_O3_ACL_PATH": str(path)}
    owner = subprocess.run(["powershell", "-NoProfile", "-NonInteractive", "-Command",
                            "(Get-Acl -LiteralPath $env:PY_O3_ACL_PATH).Owner"],
                           env=env,
                           capture_output=True, text=True, check=True).stdout.strip()
    me = subprocess.run(["whoami"], capture_output=True, text=True, check=True).stdout.strip()
    assert owner and owner.lower() == me.lower(), (owner, me)


def assert_not_owner_only(path: Path) -> None:
    """The opposite of ``assert_owner_only``, to show a test's starting file is really open to others."""
    try:
        assert_owner_only(path)
    except AssertionError:
        return
    raise AssertionError("file is already owner-only")
