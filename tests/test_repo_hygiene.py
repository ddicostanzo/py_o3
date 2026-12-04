"""Repo hygiene (#15): no tracked file may be one that .gitignore ignores.

Catches committed generated output (``Sql_Commands/``) and gitignore patterns that swallow real source folders: the
venv block's ``[Ss]cripts`` used to ignore every new file under ``scripts/``.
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
