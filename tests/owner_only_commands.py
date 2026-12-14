"""The commands that make a file owner-only, shared by the tests that run them and the docs test that checks the README.

Windows: reset the ACL to the inherited default (so explicit entries, such as SYSTEM and Administrators on a file
made in a folder with a protected ACL, become inherited ones), remove inheritance and grant the current user full control (the grant replaces any other explicit entry),
then make that user the owner (a new file made by an elevated session is owned by Administrators, who keep implicit
rights to read and change the ACL). POSIX: mode 600.
"""
from __future__ import annotations

import getpass
import os
import subprocess

# Command templates as the README shows them: ``{file}`` is the path, ``%USERNAME%`` the Windows user variable.
WINDOWS_COMMANDS = (
    "icacls {file} /reset",
    'icacls {file} /inheritance:r /grant:r "%USERNAME%:F"',
    'icacls {file} /setowner "%USERNAME%"',
)
POSIX_COMMANDS = ("chmod 600 {file}",)


def current_user() -> str:
    """The account name the Windows commands grant and own (``%USERNAME%``)."""
    return os.environ.get("USERNAME") or getpass.getuser()


def owner_only_argvs(path: str | os.PathLike) -> list[list[str]]:
    """The argv lists for this platform that make ``path`` owner-only, with the real user name filled in."""
    file = os.fspath(path)
    if os.name == "nt":
        return [
            ["icacls", file, "/reset"],
            ["icacls", file, "/inheritance:r", "/grant:r", f"{current_user()}:F"],
            ["icacls", file, "/setowner", current_user()],
        ]
    return [["chmod", "600", file]]


def acl_report(path: str | os.PathLike) -> str:
    """The file's ACL and the running user, for an assertion message when the owner-only check fails (Windows only;
    a test temp file, no PHI)."""
    if os.name != "nt":
        return ""
    out = [subprocess.run(argv, capture_output=True, text=True).stdout.strip()
           for argv in (["icacls", os.fspath(path)], ["whoami", "/user", "/groups"])]
    return "\n".join(out)
