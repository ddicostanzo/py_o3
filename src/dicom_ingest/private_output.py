"""Open PHI-bearing output files so that only their owner can read them, on POSIX and on Windows.

POSIX uses mode 0600. Windows has no permission bits: access is decided by the file's DACL, which a new file
inherits from its folder and an existing file keeps, so the file gets a protected DACL with one full-control
entry for the running user, and that user is made the file's owner (an owner can always read the DACL and
rewrite it, and an elevated token may otherwise leave a new file owned by Administrators). Both use stdlib
``ctypes``, no pywin32. The result (owner and DACL) is read back and checked before any byte is written; if it does not hold (FAT/exFAT, a share without ACL support, no permission to change the
ACL) the open is refused and the content of an existing file is left as it was (its permissions may already
have been tightened).
"""
from __future__ import annotations

import contextlib
import os
from typing import TextIO

_REFUSAL = "cannot make the output file readable by its owner only; nothing was written to it"


class PrivateOutputError(Exception):
    """The output file could not be made owner-only. The message is fixed and never holds the path."""

    def __init__(self) -> None:
        super().__init__(_REFUSAL)


def open_private(path: str | os.PathLike, *, truncate: bool = True) -> TextIO:
    """Open ``path`` for UTF-8 text writing, readable and writable by its owner only.

    The file is opened without truncation, restricted, verified, and only then truncated, so a refusal
    never empties an existing file and no content is ever written into a file others can read.

    Parameters
    ----------
    path : str or os.PathLike
        The output file. Its folder must exist.
    truncate : bool, default True
        Empty the file once it is verified. Pass False to claim several outputs up front and empty each one
        only when it is written (``handle.truncate(0)``), so a later refusal or failure keeps old contents.

    Returns
    -------
    TextIO
        A text handle (``encoding="utf-8"``, ``newline=""``) positioned at the start of the file, which is
        empty unless ``truncate`` is False.

    Raises
    ------
    PrivateOutputError
        The file could not be made owner-only, or the restriction did not hold. A file this call created is
        removed; the content of an existing one is unchanged.
    OSError
        The file could not be opened at all (missing folder, no write permission).
    """
    path = os.path.abspath(os.fspath(path))
    flags = os.O_WRONLY | getattr(os, "O_BINARY", 0)  # binary: no CRT newline translation on Windows
    try:
        fd = os.open(path, flags | os.O_CREAT | os.O_EXCL, 0o600)
        created = True
    except FileExistsError:
        fd = os.open(path, flags)
        created = False
    try:
        _restrict(path, fd)
        _verify(path, fd)
        if truncate:
            os.ftruncate(fd, 0)
        return os.fdopen(fd, "w", encoding="utf-8", newline="")
    except BaseException as exc:  # close and clean up on anything, then refuse with the fixed message
        os.close(fd)
        if created:
            with contextlib.suppress(OSError):
                os.unlink(path)
        if isinstance(exc, (OSError, PrivateOutputError)):
            raise PrivateOutputError() from None
        raise


def _restrict(path: str, fd: int) -> None:
    """Make the open file owner-only (raises ``OSError`` when the platform refuses)."""
    if os.name == "nt":
        _win_set_owner_only_dacl(path)
        _win_set_owner_to_token_user(path)  # after the DACL: its full-control ACE grants WRITE_OWNER
    else:
        os.fchmod(fd, 0o600)  # os.open's mode applies only on create; an existing file keeps its old mode


def _verify(path: str, fd: int) -> None:
    """Raise ``PrivateOutputError`` unless the file behind ``fd`` is owner-only."""
    if not is_owner_only(fd):
        raise PrivateOutputError()


def is_owner_only(file: int | str | os.PathLike) -> bool:
    """Whether a file can be read and rewritten by its owner only, and the owner is the running user.

    One rule for the PHI outputs (checked before the first byte is written) and for local input files that must
    not be readable by others (the ``load-aria`` override file).

    POSIX: no group or other mode bits (``st_mode & 0o077 == 0``, which also catches CIFS or ``noperm`` mounts where
    ``chmod`` is a silent no-op) and the file is owned by the current uid. Windows: the DACL is protected and holds
    exactly one allow ACE, for the owner, and the owner is the running token's user.

    Parameters
    ----------
    file : int or str or os.PathLike
        An open file descriptor (preferred: the check then covers the file that is read or written), or a path,
        which is opened read-only for the check and closed again.

    Returns
    -------
    bool
        True when the file passes the rule for the platform.

    Raises
    ------
    OSError
        A path could not be opened, or the platform could not report the file's security information.
    """
    if isinstance(file, int):
        return _is_owner_only_fd(file)
    fd = os.open(os.fspath(file), os.O_RDONLY | getattr(os, "O_BINARY", 0))
    try:
        return _is_owner_only_fd(fd)
    finally:
        os.close(fd)


def _is_owner_only_fd(fd: int) -> bool:
    if os.name == "nt":
        return _win_is_owner_only(fd)
    st = os.fstat(fd)
    return st.st_mode & 0o077 == 0 and st.st_uid == os.geteuid()


# --- Windows (ctypes) --------------------------------------------------------------------------------------------

_SE_FILE_OBJECT = 1
_OWNER_SECURITY_INFORMATION = 0x1
_DACL_SECURITY_INFORMATION = 0x4
_PROTECTED_DACL_SECURITY_INFORMATION = 0x80000000
_SE_DACL_PROTECTED = 0x1000
_SDDL_REVISION_1 = 1
_TOKEN_QUERY = 0x8
_TOKEN_USER = 1
_ACCESS_ALLOWED_ACE_TYPE = 0
_ERROR_INSUFFICIENT_BUFFER = 122

_win_api = None


def _win():
    """Load advapi32/kernel32 once, declaring argtypes and restype for every call used."""
    global _win_api
    if _win_api is not None:
        return _win_api
    import ctypes
    from ctypes import wintypes as w

    advapi = ctypes.WinDLL("advapi32", use_last_error=True)
    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    vp, pvp = ctypes.c_void_p, ctypes.POINTER(ctypes.c_void_p)

    # without restype=HANDLE the pseudo-handle (-1) is truncated and OpenProcessToken fails
    kernel.GetCurrentProcess.argtypes, kernel.GetCurrentProcess.restype = [], w.HANDLE
    kernel.CloseHandle.argtypes, kernel.CloseHandle.restype = [w.HANDLE], w.BOOL
    kernel.LocalFree.argtypes, kernel.LocalFree.restype = [vp], vp
    advapi.OpenProcessToken.argtypes = [w.HANDLE, w.DWORD, ctypes.POINTER(w.HANDLE)]
    advapi.OpenProcessToken.restype = w.BOOL
    advapi.GetTokenInformation.argtypes = [w.HANDLE, ctypes.c_int, vp, w.DWORD, ctypes.POINTER(w.DWORD)]
    advapi.GetTokenInformation.restype = w.BOOL
    advapi.ConvertSidToStringSidW.argtypes = [vp, ctypes.POINTER(w.LPWSTR)]
    advapi.ConvertSidToStringSidW.restype = w.BOOL
    advapi.ConvertStringSecurityDescriptorToSecurityDescriptorW.argtypes = [w.LPCWSTR, w.DWORD, pvp, vp]
    advapi.ConvertStringSecurityDescriptorToSecurityDescriptorW.restype = w.BOOL
    advapi.GetSecurityDescriptorDacl.argtypes = [vp, ctypes.POINTER(w.BOOL), pvp, ctypes.POINTER(w.BOOL)]
    advapi.GetSecurityDescriptorDacl.restype = w.BOOL
    advapi.GetSecurityDescriptorControl.argtypes = [vp, ctypes.POINTER(w.WORD), ctypes.POINTER(w.DWORD)]
    advapi.GetSecurityDescriptorControl.restype = w.BOOL
    advapi.SetNamedSecurityInfoW.argtypes = [w.LPWSTR, ctypes.c_int, w.DWORD, vp, vp, vp, vp]
    advapi.SetNamedSecurityInfoW.restype = w.DWORD
    advapi.GetSecurityInfo.argtypes = [w.HANDLE, ctypes.c_int, w.DWORD, pvp, pvp, pvp, pvp, pvp]
    advapi.GetSecurityInfo.restype = w.DWORD
    advapi.GetAce.argtypes = [vp, w.DWORD, pvp]
    advapi.GetAce.restype = w.BOOL
    advapi.EqualSid.argtypes = [vp, vp]
    advapi.EqualSid.restype = w.BOOL
    advapi.IsValidSid.argtypes = [vp]
    advapi.IsValidSid.restype = w.BOOL

    _win_api = (ctypes, w, advapi, kernel)
    return _win_api


def _win_check(ok) -> None:
    ctypes = _win()[0]
    if not ok:
        raise ctypes.WinError(ctypes.get_last_error())


@contextlib.contextmanager
def _win_token_user_sid():
    """Yield a pointer to the running token's user SID (valid inside the block only)."""
    ctypes, w, advapi, kernel = _win()
    token = w.HANDLE()
    _win_check(advapi.OpenProcessToken(kernel.GetCurrentProcess(), _TOKEN_QUERY, ctypes.byref(token)))
    try:
        size = w.DWORD()
        if not advapi.GetTokenInformation(token, _TOKEN_USER, None, 0, ctypes.byref(size)):
            err = ctypes.get_last_error()
            if err != _ERROR_INSUFFICIENT_BUFFER:
                raise ctypes.WinError(err)
        buf = ctypes.create_string_buffer(size.value)
        _win_check(advapi.GetTokenInformation(token, _TOKEN_USER, buf, size, ctypes.byref(size)))
        # TOKEN_USER starts with SID_AND_ATTRIBUTES, whose first field is the SID pointer (into buf)
        yield ctypes.cast(buf, ctypes.POINTER(ctypes.c_void_p))[0]
    finally:
        kernel.CloseHandle(token)


def _win_set_owner_only_dacl(path: str) -> None:
    """Replace the file's DACL with a protected one holding a single full-control ACE for the token user."""
    ctypes, w, advapi, kernel = _win()
    with _win_token_user_sid() as sid:
        sid_str = w.LPWSTR()
        _win_check(advapi.ConvertSidToStringSidW(sid, ctypes.byref(sid_str)))
        try:
            sddl = f"D:P(A;;FA;;;{sid_str.value})"
        finally:
            kernel.LocalFree(ctypes.cast(sid_str, ctypes.c_void_p))
    psd = ctypes.c_void_p()
    _win_check(advapi.ConvertStringSecurityDescriptorToSecurityDescriptorW(sddl, _SDDL_REVISION_1,
                                                                           ctypes.byref(psd), None))
    try:
        present, defaulted, dacl = w.BOOL(), w.BOOL(), ctypes.c_void_p()
        _win_check(advapi.GetSecurityDescriptorDacl(psd, ctypes.byref(present), ctypes.byref(dacl),
                                                    ctypes.byref(defaulted)))
        if not present or not dacl:
            raise OSError("owner-only DACL was not built")
        rc = advapi.SetNamedSecurityInfoW(path, _SE_FILE_OBJECT,
                                          _DACL_SECURITY_INFORMATION | _PROTECTED_DACL_SECURITY_INFORMATION,
                                          None, None, dacl, None)
        if rc:
            raise ctypes.WinError(rc)
    finally:
        kernel.LocalFree(psd)


def _win_set_owner_to_token_user(path: str) -> None:
    """Make the token user the file's owner. Needs WRITE_OWNER, which the full-control ACE just set grants; the
    user SID is always a valid owner, elevated or not."""
    ctypes, _w, advapi, _kernel = _win()
    with _win_token_user_sid() as sid:
        rc = advapi.SetNamedSecurityInfoW(path, _SE_FILE_OBJECT, _OWNER_SECURITY_INFORMATION, sid, None, None, None)
    if rc:
        raise ctypes.WinError(rc)


def _win_is_owner_only(fd: int) -> bool:
    """Check the file behind ``fd`` is owned by the token user and its DACL is protected with one allow ACE for
    that user.

    The open handle (not the path) is queried, so the check covers the file that will be written. Windows
    rewrites the flags (``D:PAI``), so the ACEs are parsed rather than the SDDL string compared.
    """
    import msvcrt

    ctypes, w, advapi, kernel = _win()
    handle = msvcrt.get_osfhandle(fd)
    psd, owner, dacl = ctypes.c_void_p(), ctypes.c_void_p(), ctypes.c_void_p()
    rc = advapi.GetSecurityInfo(handle, _SE_FILE_OBJECT, _OWNER_SECURITY_INFORMATION | _DACL_SECURITY_INFORMATION,
                                ctypes.byref(owner), None, ctypes.byref(dacl), None, ctypes.byref(psd))
    if rc:
        raise ctypes.WinError(rc)
    try:
        control, revision = w.WORD(), w.DWORD()
        _win_check(advapi.GetSecurityDescriptorControl(psd, ctypes.byref(control), ctypes.byref(revision)))
        if not control.value & _SE_DACL_PROTECTED or not dacl.value:  # a NULL DACL grants everyone everything
            return False
        # ACL header: AclRevision (BYTE), Sbz1 (BYTE), AclSize (WORD), AceCount (WORD), Sbz2 (WORD)
        ace_count = ctypes.cast(dacl, ctypes.POINTER(ctypes.c_uint16))[2]
        if ace_count != 1:
            return False
        ace = ctypes.c_void_p()
        _win_check(advapi.GetAce(dacl, 0, ctypes.byref(ace)))
        # ACE_HEADER: AceType (BYTE), AceFlags (BYTE), AceSize (WORD); then Mask (DWORD), then the SID
        if ctypes.cast(ace, ctypes.POINTER(ctypes.c_ubyte))[0] != _ACCESS_ALLOWED_ACE_TYPE:
            return False
        ace_sid = ctypes.c_void_p(ace.value + 8)
        with _win_token_user_sid() as sid:
            if not owner.value or not advapi.IsValidSid(owner) or not advapi.EqualSid(owner, sid):
                return False  # another owner keeps implicit READ_CONTROL and WRITE_DAC whatever the DACL says
            return bool(advapi.IsValidSid(ace_sid)) and bool(advapi.EqualSid(ace_sid, sid))
    finally:
        kernel.LocalFree(psd)


if __name__ == "__main__":
    pass
