"""Repo hygiene (#15): no tracked file may be one that .gitignore ignores, and new files under scripts/ are not ignored.

``git ls-files -ci`` catches committed generated output (``Sql_Commands/``), but not tracked files under an ignored
parent folder, so the ``scripts/`` case (the venv block's ``[Ss]cripts`` used to swallow it) has its own probe.

``TestDeprecatedFlag`` keeps the deprecated lookup flag (a no-op since #253) out of ``tests/`` except in the tests that
check the deprecation itself (``DEPRECATION_TESTS``).
"""
import ast
import os
import re
import shutil
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
TESTS = ROOT / "tests"

# The three spellings of the deprecated flag: the CLI option, the keyword argument (the name, ``=``, True) and the dict
# key (the quoted name, ``:``, True). The name and True are whole words (#268): no letter, digit or underscore before
# the name or after True. The pattern is built from pieces so this file does not match itself, and so no exception for
# it is needed; the literals in the self-tests below are built from pieces for the same reason.
_FLAG = "--include" + "-lookup"
_FLAG_PATTERN = re.compile(_FLAG + "|(?<![A-Za-z0-9_])include_" + "lookup" + r"""(?:\s*=|["']\s*:)\s*True\b""")

# The only places under tests/ that may name the flag: the tests that check the deprecation itself. A key is
# "<file under tests/>::<Class>::<test>" (a function) or "<file>::<Class>" (a class: its tests and docstring).
DEPRECATION_TESTS = frozenset({
    "test_cli.py::TestMainIntegration::test_include_lookup_is_a_deprecated_no_op",
    "test_cli.py::TestMainIntegration::test_include_lookup_raises_no_python_deprecation_warning",
    "test_migration_cli.py::TestIncludeLookupIsDeprecated",
})

# The tests that run git skip outside a checkout (no git on PATH, or no .git)
_GIT_CHECKOUT = pytest.mark.skipif(shutil.which("git") is None or not (ROOT / ".git").exists(),
                                   reason="needs a git checkout")

_DEFS = (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)


class TestGitignore:
    @_GIT_CHECKOUT
    def test_no_tracked_file_is_gitignored(self):
        out = subprocess.run(["git", "ls-files", "-ci", "--exclude-standard"], cwd=ROOT,
                             capture_output=True, text=True, check=True).stdout.split()
        assert out == []

    @_GIT_CHECKOUT
    def test_new_file_under_scripts_is_not_ignored(self):
        # check-ignore exits 1 when the path is not ignored; the file need not exist
        r = subprocess.run(["git", "check-ignore", "-q", "scripts/new_tool.sh"], cwd=ROOT)
        assert r.returncode == 1


class TestPersonalPaths:
    @_GIT_CHECKOUT
    def test_no_tracked_file_names_a_windows_user_profile(self):
        # a placeholder such as C:/Users/<you>/ is fine; a real profile name is a personal detail in history
        r = subprocess.run(["git", "grep", "-n", "-I", "-i", "-E", r"[a-z]:[/\\]+users[/\\]+[a-z0-9._-]+[/\\]"],
                           cwd=ROOT, capture_output=True, text=True)
        assert r.returncode in (0, 1), r.stderr
        assert r.stdout == ""


def _spans(tree: ast.AST) -> list[tuple[int, int, tuple[str, ...]]]:
    """(first line, last line, qualified name) of every function and class; a span starts at its earliest decorator."""
    found: list[tuple[int, int, tuple[str, ...]]] = []

    def visit(node: ast.AST, path: tuple[str, ...]) -> None:
        for child in ast.iter_child_nodes(node):
            if isinstance(child, _DEFS):
                inner = (*path, child.name)
                first = min([child.lineno, *(d.lineno for d in child.decorator_list)])
                found.append((first, child.end_lineno, inner))
                visit(child, inner)
            else:
                visit(child, path)

    visit(tree, ())
    return found


def _flag_violations(rel: str, text: str) -> list[str]:
    """One line per match of the deprecated flag that is not inside a ``DEPRECATION_TESTS`` entry.

    A .py file maps each match to its innermost enclosing function or class (a function's span starts at its earliest
    decorator); the match is allowed when that qualified name, or one of its enclosing classes or functions, is a
    ``DEPRECATION_TESTS`` key. A module-level match fails, and any match in another kind of file fails outright.
    """
    lines = [(number, line) for number, line in enumerate(text.splitlines(), 1) if _FLAG_PATTERN.search(line)]
    if not lines:
        return []
    if not rel.endswith(".py"):
        return [f"{rel}:{number}: not a .py file, so no test can be allowed to name the deprecated flag"
                for number, _ in lines]
    try:
        spans = _spans(ast.parse(text))
    except SyntaxError:
        return [f"{rel}:{number}: unparsable, so the match cannot be mapped to a test" for number, _ in lines]
    problems = []
    for number, _ in lines:
        path = max((p for first, last, p in spans if first <= number <= last), key=len, default=())
        keys = ["::".join((rel, *path[:i])) for i in range(1, len(path) + 1)]
        if not path:
            problems.append(f"{rel}:{number}: module-level match")
        elif not any(key in DEPRECATION_TESTS for key in keys):
            problems.append(f"{rel}:{number}: in {keys[-1]}, which is not in DEPRECATION_TESTS")
    return problems


def _tracked_test_paths() -> list[str]:
    """The files git tracks under ``tests/``, as POSIX paths relative to ``tests/`` (read-only: ``git ls-files``).

    A file that is not yet staged is not listed, so a new test file is checked once it is ``git add``-ed (CI sees it
    once committed). Inherited ``GIT_DIR``, ``GIT_INDEX_FILE`` and ``GIT_WORK_TREE`` (a hook exports them) are dropped,
    so the call reads this checkout and not another repository. The output is decoded as UTF-8, not the locale.
    """
    env = {k: v for k, v in os.environ.items() if k not in ("GIT_DIR", "GIT_INDEX_FILE", "GIT_WORK_TREE")}
    out = subprocess.run(["git", "ls-files", "-z", "--", "tests"], cwd=ROOT, env=env,
                         capture_output=True, check=True).stdout
    entries = [e for e in out.decode("utf-8").split("\0") if e]
    return [e.removeprefix("tests/") for e in entries]


def _scan_tests(root: Path, rels: list[str]) -> list[str]:
    """Violations over the listed files under ``root`` (paths relative to ``root``).

    Skips a path that is not a regular file, one under ``__pycache__`` and one with a NUL (binary).
    """
    problems = []
    for rel in sorted(rels):
        path = root / rel
        if "__pycache__" in Path(rel).parts or not path.is_file():
            continue
        data = path.read_bytes()
        if b"\0" in data:
            continue
        problems += _flag_violations(Path(rel).as_posix(), data.decode("utf-8", errors="replace"))
    return problems


class TestDeprecatedFlag:
    @_GIT_CHECKOUT
    def test_no_tracked_file_under_tests_names_the_deprecated_flag_outside_the_deprecation_tests(self):
        assert _scan_tests(TESTS, _tracked_test_paths()) == []

    def test_every_deprecation_test_still_names_the_flag(self):
        """A stale allowlist entry (renamed or cleaned test) is an exemption for nothing."""
        for key in sorted(DEPRECATION_TESTS):
            rel, *path = key.split("::")
            text = (TESTS / rel).read_text(encoding="utf-8")
            spans = {p: (first, last) for first, last, p in _spans(ast.parse(text))}
            assert tuple(path) in spans, key
            first, last = spans[tuple(path)]
            body = text.splitlines()[first - 1:last]
            assert any(_FLAG_PATTERN.search(line) for line in body), key

    def test_the_flag_pattern_matches_the_three_spellings_and_nothing_else(self):
        # the three spellings: CLI option, keyword argument, dict key (literals built from pieces: the scan reads this file)
        key = "include_" + "lookup"
        assert _FLAG_PATTERN.search("main(['" + _FLAG + "'])")
        assert _FLAG_PATTERN.search("canonical_build_flags(" + key + "=True)")
        assert _FLAG_PATTERN.search("canonical_build_flags(" + key + " = True)")
        assert _FLAG_PATTERN.search("{\"" + key + "\": True}")
        assert _FLAG_PATTERN.search("{'" + key + "': True}")
        assert not _FLAG_PATTERN.search("canonical_build_flags(" + key + "=False)")
        assert not _FLAG_PATTERN.search("{\"" + key + "\": False}")
        assert not _FLAG_PATTERN.search("a build flag named " + key + ", and no_" + key)

    def test_the_flag_pattern_does_not_match_a_longer_name_or_value(self):
        """Whole words only (#268): a longer name or value and an unquoted name before ``:`` are not the flag."""
        key = "include_" + "lookup"
        assert _FLAG_PATTERN.search("args." + key + " = True")  # an attribute assignment is still the flag
        assert _FLAG_PATTERN.search("dict(" + key + "=True, clean=True)")
        assert not _FLAG_PATTERN.search("canonical_build_flags(" + key + "=True" + "ly)")
        assert not _FLAG_PATTERN.search("canonical_build_flags(no_" + key + "=True)")
        assert not _FLAG_PATTERN.search("{\"no_" + key + "\": True}")
        assert not _FLAG_PATTERN.search(key + ": True")
        assert not _FLAG_PATTERN.search(key + " == True")

    def test_a_listed_function_may_name_the_flag(self):
        src = "class TestMainIntegration:\n    def test_include_lookup_is_a_deprecated_no_op(self):\n" \
              f"        run('{_FLAG}')\n"
        assert _flag_violations("test_cli.py", src) == []

    def test_an_unlisted_function_in_a_listed_file_fails(self):
        src = "class TestMainIntegration:\n    def test_something_else(self):\n" \
              f"        run('{_FLAG}')\n"
        (problem,) = _flag_violations("test_cli.py", src)
        assert problem.startswith("test_cli.py:3:") and "test_cli.py::TestMainIntegration::test_something_else" in problem

    def test_the_same_function_name_in_another_file_fails(self):
        src = "class TestMainIntegration:\n    def test_include_lookup_is_a_deprecated_no_op(self):\n" \
              f"        run('{_FLAG}')\n"
        assert len(_flag_violations("test_other.py", src)) == 1

    def test_a_listed_class_covers_its_tests_and_its_docstring(self):
        src = f'class TestIncludeLookupIsDeprecated:\n    """{_FLAG} is a no-op."""\n\n' \
              f"    def test_a(self):\n        run('{_FLAG}')\n"
        assert _flag_violations("test_migration_cli.py", src) == []

    def test_a_module_level_match_fails(self):
        problems = _flag_violations("test_cli.py", f"FLAGS = ['{_FLAG}']\n")
        assert problems == ["test_cli.py:1: module-level match"]

    def test_a_match_in_a_class_body_outside_a_listed_class_fails(self):
        assert len(_flag_violations("test_cli.py", f"class TestX:\n    FLAGS = ['{_FLAG}']\n")) == 1

    def test_a_function_span_starts_at_its_earliest_decorator(self):
        src = (f"class TestMainIntegration:\n    @decorator('{_FLAG}')\n    @other\n"
               "    def test_include_lookup_is_a_deprecated_no_op(self):\n        pass\n")
        assert _flag_violations("test_cli.py", src) == []
        unlisted = src.replace("test_include_lookup_is_a_deprecated_no_op", "test_other")
        (problem,) = _flag_violations("test_cli.py", unlisted)
        assert problem.startswith("test_cli.py:2:")

    def test_a_nested_function_is_covered_by_its_listed_enclosing_test(self):
        src = ("class TestMainIntegration:\n    def test_include_lookup_is_a_deprecated_no_op(self):\n"
               f"        def inner():\n            return '{_FLAG}'\n")
        assert _flag_violations("test_cli.py", src) == []

    def test_a_match_in_a_file_that_is_not_python_fails_outright(self):
        (problem,) = _flag_violations("fixtures/ddl/README.md", f"run it with `{_FLAG}`\n")
        assert problem.startswith("fixtures/ddl/README.md:1:") and "not a .py file" in problem
        assert len(_flag_violations("test_cli.py.txt", f"{_FLAG}\n")) == 1

    def test_an_unparsable_python_file_with_a_match_fails(self):
        (problem,) = _flag_violations("test_x.py", f"def broken(:\n    '{_FLAG}'\n")
        assert "unparsable" in problem

    def test_a_python_file_without_a_match_is_not_parsed(self):
        assert _flag_violations("test_x.py", "def broken(:\n") == []

    def test_the_scan_reads_listed_text_files_and_skips_pycache_and_binary_files(self, tmp_path):
        (tmp_path / "sub").mkdir()
        (tmp_path / "__pycache__").mkdir()
        (tmp_path / "__pycache__" / "a.py").write_text(_FLAG, encoding="utf-8")
        (tmp_path / "sub" / "blob.bin").write_bytes(b"\0" + _FLAG.encode())
        (tmp_path / "sub" / "notes.md").write_text(f"use {_FLAG}\n", encoding="utf-8")
        (tmp_path / "sub" / "latin.txt").write_bytes(b"\xe9 " + _FLAG.encode())
        rels = ["__pycache__/a.py", "sub/blob.bin", "sub/notes.md", "sub/latin.txt"]
        problems = _scan_tests(tmp_path, rels)
        assert sorted(p.split(":")[0] for p in problems) == ["sub/latin.txt", "sub/notes.md"]

    def test_the_scan_reads_only_the_listed_paths(self, tmp_path):
        (tmp_path / "listed.md").write_text(f"use {_FLAG}\n", encoding="utf-8")
        (tmp_path / "scratch.md").write_text(f"use {_FLAG}\n", encoding="utf-8")
        assert [p.split(":")[0] for p in _scan_tests(tmp_path, ["listed.md"])] == ["listed.md"]
        assert _scan_tests(tmp_path, []) == []

    def test_a_listed_path_that_is_missing_or_not_a_regular_file_is_skipped(self, tmp_path):
        (tmp_path / "a_dir").mkdir()
        assert _scan_tests(tmp_path, ["gone.md", "a_dir"]) == []


class TestTrackedTestPaths:
    @_GIT_CHECKOUT
    def test_the_paths_are_tests_relative_posix_paths(self):
        paths = _tracked_test_paths()
        assert "test_repo_hygiene.py" in paths and "aria_load/test_maps.py" in paths
        assert all(p and not p.startswith("tests/") for p in paths)

    @_GIT_CHECKOUT
    def test_inherited_git_variables_do_not_redirect_the_call(self, tmp_path, monkeypatch):
        # a hook exports GIT_DIR, GIT_INDEX_FILE and GIT_WORK_TREE; the call must not follow them to another (here:
        # no) repository
        monkeypatch.setenv("GIT_DIR", str(tmp_path / "no_such_git_dir"))
        monkeypatch.setenv("GIT_INDEX_FILE", str(tmp_path / "no_such_index"))
        monkeypatch.setenv("GIT_WORK_TREE", str(tmp_path / "no_such_work_tree"))
        assert "test_repo_hygiene.py" in _tracked_test_paths()
