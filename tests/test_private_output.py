"""Tests for dicom_ingest.private_output (owner-only PHI output files)."""
import contextlib
import os
import subprocess

import pytest

from dicom_ingest import private_output
from dicom_ingest.private_output import PrivateOutputError, is_owner_only, open_private
from tests.owner_only import assert_not_owner_only, assert_owned_by_current_user, assert_owner_only
from tests.owner_only_commands import acl_report, owner_only_argvs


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


class TestIsOwnerOnly:
    """The public check shared by the output verification and the ``load-aria`` override file reader."""

    def _plain(self, tmp_path):
        """A file made the ordinary way: mode 644 from the umask, or the folder's inherited ACL on Windows."""
        p = tmp_path / "SYNTHETIC_plain.txt"
        p.write_text("SYNTHETIC")
        if os.name != "nt":
            p.chmod(0o644)
        return p

    def _fd(self, path):
        return os.open(path, os.O_RDONLY | getattr(os, "O_BINARY", 0))

    def test_open_private_file_passes_by_fd_and_by_path(self, tmp_path):
        p = tmp_path / "SYNTHETIC_private.txt"
        open_private(p).close()
        fd = self._fd(p)
        try:
            assert is_owner_only(fd) is True
        finally:
            os.close(fd)
        assert is_owner_only(p) is True
        assert is_owner_only(str(p)) is True

    def test_a_normally_created_file_fails(self, tmp_path):
        p = self._plain(tmp_path)
        fd = self._fd(p)
        try:
            assert is_owner_only(fd) is False
        finally:
            os.close(fd)
        assert is_owner_only(p) is False

    def test_missing_path_is_an_os_error(self, tmp_path):
        with pytest.raises(OSError):
            is_owner_only(tmp_path / "missing.txt")

    def test_verify_uses_the_public_check(self, tmp_path, monkeypatch):
        p = tmp_path / "r.csv"
        p.write_text("x")
        fd = self._fd(p)
        try:
            monkeypatch.setattr(private_output, "is_owner_only", lambda _fd: False)
            with pytest.raises(PrivateOutputError):
                private_output._verify(str(p), fd)
            monkeypatch.setattr(private_output, "is_owner_only", lambda _fd: True)
            private_output._verify(str(p), fd)
        finally:
            os.close(fd)

    def test_the_shared_command_sequence_makes_a_plain_file_pass(self, tmp_path):
        # tmp_path is on local disk or a share, whichever pytest is given; a plain file fails first, then passes
        p = self._plain(tmp_path)
        assert is_owner_only(p) is False
        for argv in owner_only_argvs(p):
            subprocess.run(argv, capture_output=True, check=True)
        assert is_owner_only(p) is True, acl_report(p)

    @pytest.mark.skipif(os.name == "nt", reason="POSIX mode bits")
    @pytest.mark.parametrize("mode", [0o640, 0o604, 0o660, 0o606, 0o644, 0o777])
    def test_posix_group_or_other_bits_fail(self, tmp_path, mode):
        p = tmp_path / "SYNTHETIC_mode.txt"
        p.write_text("x")
        p.chmod(mode)
        assert is_owner_only(p) is False

    @pytest.mark.skipif(os.name == "nt", reason="POSIX mode bits")
    @pytest.mark.parametrize("mode", [0o600, 0o400, 0o700])
    def test_posix_owner_only_modes_pass(self, tmp_path, mode):
        p = tmp_path / "SYNTHETIC_mode.txt"
        p.write_text("x")
        p.chmod(mode)
        assert is_owner_only(p) is True

    @pytest.mark.skipif(os.name == "nt", reason="POSIX owner check")
    def test_posix_file_owned_by_another_uid_fails(self, tmp_path, monkeypatch):
        p = tmp_path / "SYNTHETIC_owner.txt"
        p.write_text("x")
        p.chmod(0o600)
        monkeypatch.setattr(os, "geteuid", lambda: os.stat(p).st_uid + 1)
        assert is_owner_only(p) is False

    @pytest.mark.skipif(os.name != "nt", reason="Windows DACL rule")
    def test_windows_inherited_acl_and_extra_aces_fail(self, tmp_path):
        p = self._plain(tmp_path)
        assert is_owner_only(p) is False  # inherited, unprotected DACL
        for argv in owner_only_argvs(p):
            subprocess.run(argv, capture_output=True, check=True)
        assert is_owner_only(p) is True, acl_report(p)
        # a second explicit ACE (read for Users) breaks the one-ACE rule; the commands remove it again
        subprocess.run(["icacls", str(p), "/grant", "*S-1-5-32-545:R"], capture_output=True, check=True)
        assert is_owner_only(p) is False
        for argv in owner_only_argvs(p):
            subprocess.run(argv, capture_output=True, check=True)
        assert is_owner_only(p) is True, acl_report(p)

    @pytest.mark.skipif(os.name != "nt", reason="Windows DACL rule")
    def test_windows_commands_also_clear_explicit_aces(self, tmp_path):
        # the CI runner's temp files carry explicit SYSTEM and Administrators ACEs, which /inheritance:r keeps
        p = self._plain(tmp_path)
        subprocess.run(["icacls", str(p), "/inheritance:d"], capture_output=True, check=True)  # inherited -> explicit
        for argv in owner_only_argvs(p):
            subprocess.run(argv, capture_output=True, check=True)
        assert is_owner_only(p) is True, acl_report(p)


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
