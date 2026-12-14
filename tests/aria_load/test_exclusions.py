"""Tests for aria_load.exclusions (spec 2026-12-11-aria-load-test-patients.md, decision 13). SYNTHETIC_ MRNs only."""
from __future__ import annotations

import json
import os
import subprocess

import pytest

from aria_load import exclusions
from aria_load.exclusions import (
    MSG_MALFORMED,
    MSG_NOT_OWNER_ONLY,
    MSG_OVERLAP,
    MSG_UNREADABLE,
    Exclusions,
    ExclusionsError,
    read_exclusions,
)
from dicom_ingest.private_output import is_owner_only, open_private
from tests.owner_only_commands import acl_report, owner_only_argvs


def _write(tmp_path, content, name="aria_exclusions.json"):
    """An owner-only file, made by ``open_private`` as the real outputs are."""
    p = tmp_path / name
    data = content if isinstance(content, str) else json.dumps(content)
    with open_private(p) as fh:
        fh.write(data)
    return p


def _refused(path, message):
    with pytest.raises(ExclusionsError) as exc:
        read_exclusions(path)
    assert str(exc.value) == message
    assert str(path) not in str(exc.value)
    return exc.value


class TestRead:
    def test_both_lists_are_normalized_and_case_folded(self, tmp_path):
        p = _write(tmp_path, {"exclude": [" SYNTHETIC_A1 ", "synthetic_a1", "", "SYNTHETIC_B2"],
                              "include": ["SYNTHETIC_C3"]})
        assert read_exclusions(p) == Exclusions(exclude=frozenset({"synthetic_a1", "synthetic_b2"}),
                                                include=frozenset({"synthetic_c3"}))

    def test_entries_are_nfc_normalized(self, tmp_path):
        p = _write(tmp_path, {"exclude": ["SYNTHETIC_E\u0301_1"], "include": ["SYNTHETIC_\u00c9_2"]})
        assert read_exclusions(p) == Exclusions(exclude=frozenset({"synthetic_\u00e9_1"}),
                                                include=frozenset({"synthetic_\u00e9_2"}))

    def test_both_keys_are_optional(self, tmp_path):
        assert read_exclusions(_write(tmp_path, {})) == Exclusions(frozenset(), frozenset())
        only_inc = read_exclusions(_write(tmp_path, {"include": ["SYNTHETIC_I"]}, "i.json"))
        assert only_inc.exclude == frozenset() and only_inc.include == frozenset({"synthetic_i"})
        only_exc = read_exclusions(_write(tmp_path, {"exclude": ["SYNTHETIC_E"]}, "e.json"))
        assert only_exc.exclude == frozenset({"synthetic_e"}) and only_exc.include == frozenset()

    def test_empty_lists(self, tmp_path):
        assert read_exclusions(_write(tmp_path, {"exclude": [], "include": []})) == Exclusions()

    def test_result_is_frozen(self, tmp_path):
        result = read_exclusions(_write(tmp_path, {}))
        with pytest.raises(AttributeError):
            result.exclude = frozenset({"x"})

    def test_accepts_a_path_string_and_a_utf8_bom(self, tmp_path):
        p = tmp_path / "bom.json"
        with open_private(p) as fh:
            fh.write('﻿{"exclude": ["SYNTHETIC_É"]}')
        assert read_exclusions(str(p)).exclude == frozenset({"synthetic_é"})


class TestUnreadable:
    def test_missing_file(self, tmp_path):
        _refused(tmp_path / "SYNTHETIC_missing.json", MSG_UNREADABLE)

    def test_directory_is_refused_as_not_a_regular_file(self, tmp_path):
        _refused(tmp_path, MSG_UNREADABLE)

    @pytest.mark.skipif(not hasattr(os, "mkfifo"), reason="needs a FIFO")
    def test_fifo_is_refused_without_blocking(self, tmp_path):
        fifo = tmp_path / "fifo.json"
        os.mkfifo(fifo)
        _refused(fifo, MSG_UNREADABLE)

    def test_embedded_nul_in_the_path(self):
        _refused("SYNTHETIC\0.json", MSG_UNREADABLE)

    def test_read_error_after_the_check(self, tmp_path, monkeypatch):
        p = _write(tmp_path, {})

        def boom(_fd):
            raise OSError("SYNTHETIC read failure")

        monkeypatch.setattr(exclusions.os, "dup", boom)
        _refused(p, MSG_UNREADABLE)


class TestMalformed:
    @pytest.mark.parametrize("content", [
        "",                                   # empty
        "{not json",                          # invalid JSON
        "[]",                                 # non-object
        "null",
        '"SYNTHETIC_A"',
        '{"exclude": ["SYNTHETIC_A"], "other": []}',   # unknown key
        '{"Exclude": ["SYNTHETIC_A"]}',                # keys are case-sensitive
        '{"exclude": "SYNTHETIC_A"}',                  # non-list
        '{"include": null}',
        '{"exclude": {"a": 1}}',
        '{"exclude": ["SYNTHETIC_A", 7]}',             # non-string entry
        '{"include": [null]}',
        '{"exclude": [true]}',
        '{"exclude": [["SYNTHETIC_A"]]}',
        '{"exclude": ["SYNTHETIC_A"], "exclude": []}',  # repeated key: the last would silently win
    ])
    def test_malformed(self, tmp_path, content):
        _refused(_write(tmp_path, content), MSG_MALFORMED)

    def test_nesting_too_deep_for_the_parser(self, tmp_path):
        _refused(_write(tmp_path, "[" * 100000), MSG_MALFORMED)

    def test_not_utf8(self, tmp_path):
        p = tmp_path / "latin.json"
        with open_private(p):
            pass
        p.write_bytes(b'{"exclude": ["SYNTHETIC_\xe9"]}')
        # write_bytes keeps the owner-only DACL/mode of the file open_private made
        _refused(p, MSG_MALFORMED)

    def test_message_never_quotes_the_content(self, tmp_path):
        err = _refused(_write(tmp_path, '{"exclude": ["SYNTHETIC_SECRET_MRN"], "x": 1}'), MSG_MALFORMED)
        assert "SYNTHETIC_SECRET_MRN" not in str(err) and err.__cause__ is None
        # a parser error is replaced, not chained: its message can quote the offending text
        err = _refused(_write(tmp_path, '{"exclude": ["SYNTHETIC_SECRET_MRN" "x"]}', "bad.json"), MSG_MALFORMED)
        assert err.__cause__ is None and err.__suppress_context__


class TestOverlap:
    def test_same_mrn_in_both_lists_even_with_different_case_and_blanks(self, tmp_path):
        p = _write(tmp_path, {"exclude": ["SYNTHETIC_X1", "SYNTHETIC_Y"], "include": [" synthetic_x1 "]})
        err = _refused(p, MSG_OVERLAP)
        assert "SYNTHETIC_X1" not in str(err)

    def test_same_mrn_in_both_lists_in_different_normalization_forms(self, tmp_path):
        _refused(_write(tmp_path, {"exclude": ["SYNTHETIC_E\u0301"], "include": ["SYNTHETIC_\u00c9"]}), MSG_OVERLAP)

    def test_distinct_mrns_are_fine(self, tmp_path):
        assert read_exclusions(_write(tmp_path, {"exclude": ["SYNTHETIC_1"], "include": ["SYNTHETIC_2"]}))


class TestMessages:
    def test_messages_are_distinct_and_the_owner_one_points_to_the_readme(self):
        msgs = [MSG_UNREADABLE, MSG_MALFORMED, MSG_OVERLAP, MSG_NOT_OWNER_ONLY]
        assert len(set(msgs)) == 4
        assert "README" in MSG_NOT_OWNER_ONLY


class TestOwnerOnly:
    def _loose(self, tmp_path, content='{"exclude": ["SYNTHETIC_A"]}'):
        p = tmp_path / "loose.json"
        p.write_text(content, encoding="utf-8")
        if os.name != "nt":
            p.chmod(0o644)
        return p

    def test_a_normally_created_file_is_refused_before_it_is_parsed(self, tmp_path):
        if os.name == "nt":
            # a file in a temp folder normally inherits the folder's ACL (several ACEs), which fails the rule
            p = self._loose(tmp_path)
        else:
            p = self._loose(tmp_path, content="{not json")  # not owner-only wins over malformed: never parsed
        _refused(p, MSG_NOT_OWNER_ONLY)

    def test_the_documented_commands_make_it_pass(self, tmp_path):
        p = self._loose(tmp_path)
        _refused(p, MSG_NOT_OWNER_ONLY)
        for argv in owner_only_argvs(p):
            subprocess.run(argv, capture_output=True, check=True)
        assert is_owner_only(p), acl_report(p)
        assert read_exclusions(p).exclude == frozenset({"synthetic_a"})

    def test_a_check_that_cannot_run_counts_as_not_owner_only(self, tmp_path, monkeypatch):
        p = _write(tmp_path, {})

        def broken(_fd):
            raise OSError("SYNTHETIC")

        monkeypatch.setattr(exclusions, "is_owner_only", broken)
        _refused(p, MSG_NOT_OWNER_ONLY)

    def test_check_and_read_use_the_one_handle(self, tmp_path, monkeypatch):
        p = _write(tmp_path, {"exclude": ["SYNTHETIC_A"]})
        opened, checked = [], []
        real_open, real_check = os.open, exclusions.is_owner_only
        monkeypatch.setattr(exclusions.os, "open", lambda *a, **k: opened.append(real_open(*a, **k)) or opened[-1])
        monkeypatch.setattr(exclusions, "is_owner_only", lambda fd: checked.append(fd) or real_check(fd))
        assert read_exclusions(p).exclude == frozenset({"synthetic_a"})
        assert len(opened) == 1 and checked == opened

    def test_the_fd_is_closed(self, tmp_path, monkeypatch):
        p = _write(tmp_path, {})
        opened = []
        real_open = os.open
        monkeypatch.setattr(exclusions.os, "open", lambda *a, **k: opened.append(real_open(*a, **k)) or opened[-1])
        read_exclusions(p)
        with pytest.raises(OSError):
            os.fstat(opened[0])
