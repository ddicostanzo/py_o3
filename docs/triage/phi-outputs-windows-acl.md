# Triage: #52 ingest-dicom PHI outputs are not owner-only on Windows

Branch `fix/52-phi-outputs-windows-acl`. Related: #11 (open PHI outputs before DB writes).

## Pass 0: feedback loop

```
UV_PROJECT_ENVIRONMENT=<local venv> uv run --extra dev pytest -q tests/test_dicom_ingest_cli.py
-> 1 failed, 18 passed
FAILED TestAbort::test_phi_outputs_are_owner_only_even_when_overwriting
   assert (438, 438) == (384, 384)     # 0o666 vs 0o600
```

uv picks **CPython 3.13.4** for this project (no `.python-version`; `requires-python >=3.10`). On 3.13 `os.fchmod`
exists on Windows but only toggles the read-only attribute, so the test fails on the mode assertion, not with an
AttributeError.

Cross-version probe (scratch script, same opener as `_open_private`, pre-existing file containing "old"):

```
(3, 10) AttributeError content after: ''
(3, 11) AttributeError content after: ''
(3, 12) AttributeError content after: ''
(3, 13) ok mode 0o666
```

So there are two distinct Windows failure modes:

- **3.10 to 3.12**: `os.open` truncates the file, then `os.fchmod` raises `AttributeError` inside the opener. The fd is
  leaked, the old file is emptied, and `main()` maps the exception to exit 2 "ingest failed (AttributeError)". In real
  mode this happens **after all DB commits** (outputs are written at the end of `_run`), so the data is in the DB, the
  report is lost, and the exit code says "nothing was ingested" (this is the #11 scenario, triggered on every Windows
  run that passes `--report`/`--json-out`).
- **3.13+**: silent. The file keeps the directory's inherited DACL (on the test machine that includes SYSTEM,
  Administrators and the user; on the DFS share several domain groups). Mode reads 0o666. The privacy promise silently fails.

## Vault

- [[atomic-replace-drops-destination-permissions]]: same gap deferred in DICOM_Transport (#87 there). If a later change
  makes these writes atomic (temp + `os.replace`), the ACL has to be applied to the temp file before any content.
- [[windows-shared-account-sandbox-owner-rights-and-default-dacl]]: the owner always keeps implicit READ_CONTROL +
  WRITE_DAC. That is fine here (owner == the running user, as with 0600) and means the owner can always undo it.

## Prototype: stdlib ctypes owner-only DACL (scratch only, not in src/)

`SetNamedSecurityInfoW(path, SE_FILE_OBJECT, DACL | PROTECTED_DACL, dacl)` with DACL from SDDL
`D:P(A;;FA;;;<token user SID>)`, user SID from `OpenProcessToken`/`GetTokenInformation(TokenUser)`/`ConvertSidToStringSidW`.

| Target | Python | Result DACL read back | Survives `open(p,"w")` overwrite |
|---|---|---|---|
| local NTFS (%TEMP%) | 3.10, 3.13 | `D:PAI(A;;FA;;;<user SID>)` | yes |
| DFS SMB share (U:) | 3.13 | `D:PAI(A;;FA;;;<user SID>)` | yes |

Traps found:
- `kernel32.GetCurrentProcess` needs `restype = HANDLE`; without it the pseudo-handle (-1) is truncated and
  `OpenProcessToken` fails with WinError 6. Declare argtypes/restype for every call.
- Windows normalises the flags to `D:PAI`, so verification must parse ACEs (protected, exactly one ACE, allow, FA or a
  subset, user SID), not compare SDDL strings.
- `SetSecurityInfo` on the `os.open` handle would avoid a path round trip but that handle lacks WRITE_DAC; use the
  path-based call right after `os.open`, before any byte is written.

## Explore agent: spec, history, CI

(appended below)

Hypothesis: `_open_private` is the only owner-only writer, its POSIX-only implementation is the whole bug, and no CI
runs Windows. Confidence: HIGH.

- Contract: `README.md` "PHI output files": "they are created readable by the owner only". The spec
  (`docs/specs/2026-12-02-dicom-dvh-ingest.md` lines 32-33, 182-183) only says the user picks the location and treats
  it as PHI; it is silent on modes, Windows and shares. `docs/plans/dicom-dvh-ingest/findings.md` records the fchmod
  as the fix for a BLOCKING PHI review finding ("kept a pre-existing mode").
- History: one squash commit (a091914, #6) introduced `_open_private` and the test; no other rationale.
- No other chmod/ACL code anywhere in src/, tools/, scripts/. pywin32 is not in uv.lock. No CI (no .github/).
- Callers: `_write_report` and the `--json-out` block, both after every plan (after DB commits in real mode) -> #11.
- Behaviour to keep: text handle, `encoding="utf-8"`, `newline=""` (CSV tests read back), context-manager use.
- Indirect dependents: CLI tests that pass `--report`/`--json-out` (would all fail with AttributeError on Windows
  3.10-3.12), and `tests/test_o3_writer_mssql.py` (`--json-out`, container-gated).

## Pass 2 / validation

Re-read `src/dicom_ingest/cli.py` `_open_private`, `_run`, `main`. Root cause confirmed by the feedback loop and the
cross-version probe; no conflicting hypotheses. Not caught because the test suite has only ever run on the 3.13
dev box where the test was already failing, and there is no CI.

## Design decision

- **Set an owner-only DACL on Windows (stdlib ctypes), then verify, fail closed.** Rejected alternatives:
  - pywin32: new heavy native dependency for ~4 API calls; ctypes prototype already works on 3.10 and 3.13, NTFS and SMB.
  - `icacls` subprocess: localized account names, `%USERNAME%` vs token SID mismatch, parse of output for verify,
    extra process; fine as a *test oracle*, not as the mechanism.
  - Refuse unless the target directory is already restricted: needs the same DACL parsing, is user-hostile (clinical
    shares are group-readable by design), and still does not stop a pre-existing looser file ACL. Instead, the
    verify step gives the refusal for free when the filesystem cannot hold the ACL (FAT/exFAT, a NAS/Samba share
    without ACL support, no WRITE_DAC).
- Order inside `open_private`: `os.open` **without** `O_TRUNC` -> restrict -> verify -> `os.ftruncate(fd, 0)` ->
  `os.fdopen(fd, "w", encoding="utf-8", newline="")`. A refusal then leaves any existing file byte-for-byte unchanged
  and never writes PHI into a looser file. The same order on POSIX (fchmod 0600, verify `st_mode & 0o077 == 0` via
  fstat, which also catches CIFS/`noperm` mounts where chmod silently no-ops).
- Module: `src/dicom_ingest/private_output.py` with `open_private(path)` and `PrivateOutputError`. The error message
  is fixed and has no path. `_run` catches it and prints `Error: cannot make the --report/--json-out file readable by
  its owner only; nothing was written to it` and returns EXIT_ABORT.

## Coordination with #11

#11 moves the two opens before `MSSQLConnection.create_connection`. Split:
- #52 owns the primitive (`open_private`, `PrivateOutputError`, fixed-message handling in `_run`) and does **not**
  move the call sites.
- #11 then hoists both opens above the connection; its acceptance gains "a `PrivateOutputError` aborts with exit 2
  and `MSSQLConnection` is never constructed".
- Until #11 lands, a Windows refusal in real mode still happens after DB commits (as any unwritable path does today),
  so land #11 immediately after #52 or in the same PR. No textual conflict beyond the two call sites.

## advisor

No advisor tool in this session; skipped.
