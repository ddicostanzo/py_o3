"""Repo hygiene (#15): no tracked file may be one that .gitignore ignores, and new files under scripts/ are not ignored.

``git ls-files -ci`` catches committed generated output (``Sql_Commands/``), but not tracked files under an ignored
parent folder, so the ``scripts/`` case (the venv block's ``[Ss]cripts`` used to swallow it) has its own probe.
"""
import shutil
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]


class TestGitignore:
    @pytest.mark.skipif(shutil.which("git") is None or not (ROOT / ".git").exists(), reason="needs a git checkout")
    def test_no_tracked_file_is_gitignored(self):
        out = subprocess.run(["git", "ls-files", "-ci", "--exclude-standard"], cwd=ROOT,
                             capture_output=True, text=True, check=True).stdout.split()
        assert out == []

    @pytest.mark.skipif(shutil.which("git") is None or not (ROOT / ".git").exists(), reason="needs a git checkout")
    def test_new_file_under_scripts_is_not_ignored(self):
        # check-ignore exits 1 when the path is not ignored; the file need not exist
        r = subprocess.run(["git", "check-ignore", "-q", "scripts/new_tool.sh"], cwd=ROOT)
        assert r.returncode == 1


class TestPersonalPaths:
    @pytest.mark.skipif(shutil.which("git") is None or not (ROOT / ".git").exists(), reason="needs a git checkout")
    def test_no_tracked_file_names_a_windows_user_profile(self):
        # a placeholder such as C:/Users/<you>/ is fine; a real profile name is a personal detail in history
        r = subprocess.run(["git", "grep", "-n", "-I", "-i", "-E", r"[a-z]:[/\\]+users[/\\]+[a-z0-9._-]+[/\\]"],
                           cwd=ROOT, capture_output=True, text=True)
        assert r.returncode in (0, 1), r.stderr
        assert r.stdout == ""
