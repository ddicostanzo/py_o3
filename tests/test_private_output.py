"""Tests for dicom_ingest.private_output (owner-only PHI output files)."""
import contextlib
import os

import pytest

from dicom_ingest import private_output
from dicom_ingest.private_output import PrivateOutputError, open_private
from tests.owner_only import assert_not_owner_only, assert_owned_by_current_user, assert_owner_only


def _loosen(path):
    path.chmod(0o644)


class TestOpenPrivate:
    def test_new_file_is_owner_only_and_text(self, tmp_path):
        p = tmp_path / "SYNTHETIC_new.csv"
        with open_private(p) as fh:
            fh.write("a,b\nc\n")
        assert_owner_only(p)
        assert p.read_bytes() == b"a,b\nc\n"  # utf-8, newline="" (no CRLF translation)

    def test_existing_file_is_restricted_then_truncated(self, tmp_path):
        p = tmp_path / "SYNTHETIC_old.csv"
        p.write_text("old content that is longer than the new one")
        _loosen(p)
        assert_not_owner_only(p)
        with open_private(p) as fh:
            fh.write("new")
        assert_owner_only(p)
        assert p.read_text(encoding="utf-8") == "new"

    def test_without_truncate_the_content_stays_until_written(self, tmp_path):
        p = tmp_path / "r.csv"
        p.write_text("old content")
        _loosen(p)
        fh = open_private(p, truncate=False)
        assert_owner_only(p)
        assert p.read_text() == "old content"
        with fh:
            fh.truncate(0)
            fh.write("new")
        assert p.read_text() == "new"

    def test_non_ascii_text_is_utf8(self, tmp_path):
        p = tmp_path / "u.txt"
        with open_private(str(p)) as fh:
            fh.write("SYNTHETIC_é")
        assert p.read_bytes() == "SYNTHETIC_é".encode()

    @pytest.mark.skipif(os.name != "nt", reason="simulates Windows Python < 3.13, where os.fchmod is absent")
    def test_windows_never_needs_fchmod(self, tmp_path, monkeypatch):
        monkeypatch.delattr(os, "fchmod", raising=False)
        p = tmp_path / "r.csv"
        p.write_text("old")
        with open_private(p) as fh:
            fh.write("x")
        assert_owner_only(p)


class TestRefusal:
    def _deny(self, monkeypatch):
        def denied(*_):
            raise OSError(f"SYNTHETIC access denied {os.getcwd()}")

        monkeypatch.setattr(private_output, "_restrict", denied)

    def test_cannot_restrict_existing_file_leaves_it_untouched(self, tmp_path, monkeypatch):
        p = tmp_path / "r.csv"
        p.write_text("old")
        self._deny(monkeypatch)
        with pytest.raises(PrivateOutputError) as exc:
            open_private(p)
        assert p.read_text() == "old"
        msg = str(exc.value)
        assert "owner" in msg and str(tmp_path) not in msg and "SYNTHETIC" not in msg
        assert exc.value.__cause__ is None and exc.value.__suppress_context__

    def test_cannot_restrict_new_file_removes_it(self, tmp_path, monkeypatch):
        p = tmp_path / "new.csv"
        self._deny(monkeypatch)
        with pytest.raises(PrivateOutputError):
            open_private(p)
        assert not p.exists()

    def test_restriction_that_does_not_hold_is_refused(self, tmp_path, monkeypatch):
        p = tmp_path / "r.csv"
        p.write_text("old")
        _loosen(p)
        monkeypatch.setattr(private_output, "_restrict", lambda *_: None)  # silently ignored by the filesystem
        with pytest.raises(PrivateOutputError):
            open_private(p)
        assert p.read_text() == "old"

    def test_verify_rejects_a_loose_file(self, tmp_path):
        p = tmp_path / "r.csv"
        p.write_text("old")
        _loosen(p)
        fd = os.open(p, os.O_RDWR)
        try:
            with pytest.raises(PrivateOutputError):
                private_output._verify(str(p), fd)
            private_output._restrict(str(p), fd)
            private_output._verify(str(p), fd)
        finally:
            os.close(fd)

    def test_other_exceptions_close_and_remove_a_created_file(self, tmp_path, monkeypatch):
        p = tmp_path / "new.csv"

        def bug(*_):
            raise KeyError("SYNTHETIC")

        monkeypatch.setattr(private_output, "_restrict", bug)
        with pytest.raises(KeyError):
            open_private(p)
        assert not p.exists()  # on Windows this also proves the fd was closed

    def test_missing_directory_is_an_ordinary_os_error(self, tmp_path):
        with pytest.raises(FileNotFoundError):
            open_private(tmp_path / "missing" / "r.csv")


_USERS_SID = "S-1-5-32-545"  # BUILTIN\Users: a SID that is in every token but never the file's owner here


@contextlib.contextmanager
def _sid_from_string(sid_string):
    ctypes, w, _advapi, kernel = private_output._win()
    advapi = ctypes.WinDLL("advapi32", use_last_error=True)
    advapi.ConvertStringSidToSidW.argtypes = [w.LPCWSTR, ctypes.POINTER(ctypes.c_void_p)]
    advapi.ConvertStringSidToSidW.restype = w.BOOL
    psid = ctypes.c_void_p()
    ok = advapi.ConvertStringSidToSidW(sid_string, ctypes.byref(psid))
    assert ok
    try:
        yield psid.value
    finally:
        kernel.LocalFree(psid)


@pytest.mark.skipif(os.name != "nt", reason="Windows file owner check")
class TestWindowsOwner:
    def test_new_file_is_owned_by_the_running_user(self, tmp_path):
        p = tmp_path / "SYNTHETIC_new.csv"
        with open_private(p) as fh:
            fh.write("x")
        assert_owned_by_current_user(p)  # also on an elevated runner, where the default owner is Administrators

    def test_existing_file_is_owned_by_the_running_user(self, tmp_path):
        p = tmp_path / "SYNTHETIC_old.csv"
        p.write_text("old")
        with open_private(p) as fh:
            fh.write("new")
        assert_owned_by_current_user(p)
        assert_owner_only(p)

    def test_refuses_when_the_owner_cannot_be_set(self, tmp_path, monkeypatch):
        p = tmp_path / "SYNTHETIC_report.txt"
        p.write_text("SYNTHETIC")
        monkeypatch.setattr(private_output, "_win_token_user_sid", lambda: _sid_from_string(_USERS_SID))
        with pytest.raises(PrivateOutputError):
            open_private(p).close()
        assert p.read_text() == "SYNTHETIC"

    def test_verify_refuses_a_file_owned_by_someone_else(self, tmp_path, monkeypatch):
        # the DACL holds one protected ACE for the (faked) token user, so only the owner check can refuse it
        p = tmp_path / "SYNTHETIC_report.txt"
        p.write_text("SYNTHETIC")
        monkeypatch.setattr(private_output, "_win_token_user_sid", lambda: _sid_from_string(_USERS_SID))
        monkeypatch.setattr(private_output, "_win_set_owner_to_token_user", lambda _path: None)
        with pytest.raises(PrivateOutputError):
            open_private(p).close()
        assert p.read_text() == "SYNTHETIC"
