"""Tests for scripts/site_keyword_counts.py on synthetic name lists: the counts it reports and what it never prints."""

import codecs
import importlib.util
import json
import subprocess
import sys
from pathlib import Path

import pytest

from aria_load.maps import MAPS_DIR, TargetSiteKeywords, load_target_site_keywords

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts" / "site_keyword_counts.py"

_spec = importlib.util.spec_from_file_location("site_keyword_counts", SCRIPT)
counts = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(counts)

# Seven distinct names (one repeated, with blank lines around); the expected rows were checked by hand against the
# shipped map: brain {name 4, 7}, spine {name 1}, unknown {2, 3, 5, 6}.
NAMES = [
    "SYNTHETIC_QZX PTV T12",
    "Breast_L1 SYNTHETIC_QZY",
    "",
    "PTV_Breast_L1 FAKE_QZW",
    "GTV_mets FAKE_QZW",
    "SYNTHETIC_QZV T1+C PTV",
    "  Spine_avoid SYNTHETIC_QZU  ",
    "GTV_brain_C1 FAKE_QZT",
    "SYNTHETIC_QZX PTV T12",
    "   ",
]
MARKERS = ("QZX", "QZY", "QZW", "QZV", "QZU", "QZT", "SYNTHETIC", "FAKE")


def _run(*args):
    return subprocess.run([sys.executable, str(SCRIPT), *map(str, args)], capture_output=True, text=True)


def _write(path: Path, names, encoding="utf-8", newline="\n", bom=b""):
    path.write_bytes(bom + newline.join(names).encode(encoding) + newline.encode(encoding))
    return path


def _rpt_text(names):
    return ["Name", "------------"] + list(names) + ["", "(7 rows affected)", "", "Completion time: 2026-12-08T10:00:00"]


def _rows(stdout: str) -> dict:
    """``group kind entry`` -> (triggered, vetoed), from the 5-field data rows."""
    out = {}
    for line in stdout.splitlines():
        fields = line.split(" ")
        if len(fields) == 5 and fields[3].isdigit() and fields[4].isdigit():
            out[tuple(fields[:3])] = (int(fields[3]), int(fields[4]))
    return out


def _headline(stdout: str, label: str) -> int:
    (line,) = [ln for ln in stdout.splitlines() if ln.startswith(f"{label}: ")]
    return int(line.split(": ")[1])


def _no_leak(text: str, *extra: str):
    for marker in MARKERS:
        assert marker not in text, marker
    for value in extra:
        assert value not in text, value


# --- counts ------------------------------------------------------------------------------------------------------

def test_plain_file_counts_lines_distinct_names_and_groups(tmp_path):
    path = _write(tmp_path / "SYNTHETIC_names.txt", NAMES)
    r = _run(path)
    assert r.returncode == 0, r.stderr
    assert _headline(r.stdout, "lines read") == 8  # ten lines less two blanks, before de-duplication
    assert _headline(r.stdout, "distinct names") == 7
    assert (_headline(r.stdout, "brain"), _headline(r.stdout, "spine"), _headline(r.stdout, "unknown")) == (2, 1, 4)
    _no_leak(r.stdout + r.stderr, str(path), path.name, str(tmp_path))


# One name list that hits each of the four groups and the unknown row (spec 2026-12-08 section 5); the expected counts
# were checked by hand against the shipped map.
GROUP_NAMES = [
    "SYNTHETIC_QZX PTV_Frontal",  # brain
    "AVM FAKE_QZW",  # brain
    "PTV_frontal_skull",  # brain: the order brain > bone
    "PTV_S3 SYNTHETIC_QZY",  # spine
    "PTV_T12_rib",  # spine: the order spine > bone
    "R hip FAKE_QZT",  # bone
    "PTV_rib_6",  # bone
    "PTV_Femur_L",  # bone
    "PTV_rib_post",  # bone
    "PTV_RUL SYNTHETIC_QZV",  # lung
    "PTV_rib_LUL",  # lung: a lobe vetoes bone
    "frontal_ring",  # unknown: ring vetoes brain
    "S3 FAKE_QZU",  # unknown: a sacral level needs a context token
    "PTV_Rib6",  # unknown: trailing digits on a trigger token are not stripped
]


def test_headline_counts_each_of_the_four_groups_and_unknown(tmp_path):
    path = _write(tmp_path / "SYNTHETIC_groups.txt", GROUP_NAMES + ["PTV_RUL SYNTHETIC_QZV", ""])
    r = _run(path)
    assert r.returncode == 0, r.stderr
    assert _headline(r.stdout, "distinct names") == len(GROUP_NAMES)
    assert [_headline(r.stdout, g) for g in ("brain", "spine", "bone", "lung", "unknown")] == [3, 2, 4, 2, 3]
    rows = _rows(r.stdout)
    assert rows[("bone", "tokens", "hip")] == (1, 0)
    # PTV_rib_LUL is vetoed by the lobe; PTV_T12_rib counts although spine won it
    assert rows[("bone", "tokens", "rib")] == (3, 0)
    assert rows[("bone", "exclude_tokens", "lul")] == (0, 1)
    assert rows[("lung", "tokens", "rul")] == (1, 0)
    assert rows[("lung", "tokens", "lul")] == (1, 0)
    _no_leak(r.stdout + r.stderr, str(path), path.name)


def test_group_counts_equal_classify_over_distinct_names(tmp_path):
    keywords = load_target_site_keywords()
    distinct = set(n.strip() for n in NAMES if n.strip())
    expected = {g: 0 for g in keywords.groups}
    expected["unknown"] = 0
    for name in distinct:
        expected[keywords.classify(name) or "unknown"] += 1
    r = _run(_write(tmp_path / "names.txt", NAMES))
    assert {g: _headline(r.stdout, g) for g in expected} == expected


def test_entry_rows_hand_checked(tmp_path):
    rows = _rows(_run(_write(tmp_path / "names.txt", NAMES)).stdout)
    assert rows[("brain", "tokens", "brain")] == (1, 0)
    assert rows[("brain", "tokens", "cav")] == (0, 0)
    assert rows[("brain", "token_sequences", "gtv+mets")] == (1, 0)
    assert rows[("spine", "tokens", "spine")] == (0, 0)  # fired for "Spine_avoid" but the group is vetoed: not triggered
    assert rows[("spine", "qualified_tokens", "T12")] == (1, 0)
    assert rows[("spine", "qualified_tokens", "C1")] == (1, 0)  # brain won that name; the spine entry still counts
    assert rows[("spine", "qualified_tokens", "L1")] == (0, 0)  # vetoed by "breast"
    assert rows[("spine", "qualified_tokens", "T1")] == (0, 0)  # vetoed by the sequence t1+c
    assert rows[("spine", "exclude_tokens", "breast")] == (0, 1)  # name 3 only: name 2 has no trigger
    assert rows[("spine", "exclude_tokens", "avoid")] == (0, 1)
    assert rows[("spine", "exclude_tokens", "ring")] == (0, 0)
    assert rows[("spine", "exclude_sequences", "t1+c")] == (0, 1)
    assert not any(kind == "context_tokens" for _, kind, _ in rows)


def test_rows_follow_file_order_per_group(tmp_path):
    keywords = load_target_site_keywords()
    expected = []
    for group, lists in keywords.groups.items():
        for kind in ("tokens", "token_sequences", "qualified_tokens", "exclude_tokens", "exclude_sequences"):
            for entry in lists.get(kind, ()):
                expected.append((group, kind, entry if isinstance(entry, str) else "+".join(entry)))
    out = _run(_write(tmp_path / "names.txt", NAMES)).stdout
    shown = [tuple(ln.split(" ")[:3]) for ln in out.splitlines() if ln.count(" ") == 4 and ln.split(" ")[3].isdigit()]
    assert shown == expected


def test_every_printed_row_token_comes_from_the_map(tmp_path):
    keywords = load_target_site_keywords()
    allowed = {"+".join(e) if not isinstance(e, str) else e for lists in keywords.groups.values()
               for key, entries in lists.items() if key != "context_tokens" for e in entries}
    rows = _rows(_run(_write(tmp_path / "names.txt", NAMES)).stdout)
    assert {entry for _, _, entry in rows} <= allowed


# --- input formats -----------------------------------------------------------------------------------------------

@pytest.mark.parametrize("encoding, bom", [
    ("utf-8", b""),
    ("utf-8", codecs.BOM_UTF8),
    ("utf-16-le", codecs.BOM_UTF16_LE),
    ("utf-16-be", codecs.BOM_UTF16_BE),
])
@pytest.mark.parametrize("newline", ["\n", "\r\n"])
def test_encodings_and_line_endings_give_the_same_counts(tmp_path, encoding, bom, newline):
    base = _run(_write(tmp_path / "base.txt", NAMES)).stdout
    r = _run(_write(tmp_path / "other.txt", NAMES, encoding, newline, bom))
    assert r.returncode == 0, r.stderr
    assert r.stdout == base


@pytest.mark.parametrize("encoding, bom", [
    ("utf-8", b""), ("utf-8", codecs.BOM_UTF8), ("utf-16-le", codecs.BOM_UTF16_LE)])
def test_rpt_skips_header_rule_and_footers(tmp_path, encoding, bom):
    base = _run(_write(tmp_path / "base.txt", NAMES)).stdout
    path = tmp_path / "SYNTHETIC_out.RPT"
    _write(path, _rpt_text(NAMES), encoding, "\r\n", bom)
    r = _run(path)
    assert r.returncode == 0, r.stderr
    assert r.stdout == base
    _no_leak(r.stdout + r.stderr, str(path), path.name)


def test_rpt_drops_row_affected_singular_and_keeps_other_lines(tmp_path):
    path = _write(tmp_path / "a.rpt", ["Name", "---- --", "Spine", "(1 row affected)", "Completion time: x", "(x rows affected)"])
    out = _run(path).stdout
    assert _headline(out, "lines read") == 2  # "(x rows affected)" is not a footer: it is a name
    assert _headline(out, "distinct names") == 2


def test_rpt_drops_the_older_row_s_affected_footer(tmp_path):
    path = _write(tmp_path / "a.rpt", ["Name", "----", "Spine", "", "(1 row(s) affected)", "(12 row(s) affected)"])
    out = _run(path).stdout
    assert _headline(out, "lines read") == 1


def test_rpt_drops_null_lines_only_when_exactly_null(tmp_path):
    path = _write(tmp_path / "a.rpt", ["Name", "----", "Spine", "NULL", "  NULL  ", "null", "NULL_PTV"])
    out = _run(path).stdout
    assert _headline(out, "lines read") == 3  # Spine, null, NULL_PTV
    assert _headline(out, "distinct names") == 3


def test_plain_file_keeps_dash_footer_and_null_lines_as_names(tmp_path):
    lines = ["Name", "-----", "(1 row affected)", "(1 row(s) affected)", "NULL"]
    out = _run(_write(tmp_path / "a.txt", lines)).stdout
    assert _headline(out, "lines read") == 5


def test_a_trigger_row_and_an_exclude_row_of_one_entry_count_separately():
    keywords = TargetSiteKeywords({"spine": {
        "tokens": ("spine", "x"), "token_sequences": (("a", "b"),), "exclude_tokens": ("ring",),
        "exclude_sequences": (("a", "b"),)}})
    report = counts.count_names(["spine a b", "x"], keywords)
    rows = _rows("\n".join(report))
    assert rows[("spine", "token_sequences", "a+b")] == (0, 0)  # fired only in a vetoed name
    assert rows[("spine", "exclude_sequences", "a+b")] == (0, 1)
    assert rows[("spine", "tokens", "x")] == (1, 0)


def test_empty_plain_file_prints_zero_counts(tmp_path):
    path = tmp_path / "empty.txt"
    path.write_bytes(b"")
    r = _run(path)
    assert r.returncode == 0 and r.stderr == ""
    assert (_headline(r.stdout, "lines read"), _headline(r.stdout, "distinct names")) == (0, 0)
    assert (_headline(r.stdout, "brain"), _headline(r.stdout, "spine"), _headline(r.stdout, "unknown")) == (0, 0, 0)
    assert all(v == (0, 0) for v in _rows(r.stdout).values())


def test_names_differing_in_case_are_distinct(tmp_path):
    out = _run(_write(tmp_path / "a.txt", ["Spine", "spine", "Spine"])).stdout
    assert _headline(out, "lines read") == 3 and _headline(out, "distinct names") == 2


# --- --maps ------------------------------------------------------------------------------------------------------

def _map_copy(tmp_path: Path, edit) -> Path:
    directory = tmp_path / "maps"
    directory.mkdir()
    data = json.loads((Path(MAPS_DIR) / "target_site_keywords.json").read_text(encoding="utf-8"))
    edit(data)
    (directory / "target_site_keywords.json").write_text(json.dumps(data, indent=2) + "\n", encoding="utf-8", newline="\n")
    return directory


def test_maps_dir_changes_counts_and_reads_only_the_keyword_file(tmp_path):
    def drop_spine(data):
        data["groups"]["spine"]["tokens"].remove("spine")

    directory = _map_copy(tmp_path, drop_spine)
    names = _write(tmp_path / "names.txt", ["Spine", "Brain"])
    default = _run(names)
    r = _run(names, "--maps", directory)
    assert r.returncode == 0, r.stderr  # no other map file is in the directory
    assert (_headline(default.stdout, "spine"), _headline(r.stdout, "spine")) == (1, 0)
    assert ("spine", "tokens", "spine") in _rows(default.stdout)
    assert ("spine", "tokens", "spine") not in _rows(r.stdout)
    assert [p.name for p in directory.iterdir()] == ["target_site_keywords.json"]


def test_maps_dir_with_malformed_json_exits_2_with_fixed_text(tmp_path):
    directory = tmp_path / "maps"
    directory.mkdir()
    (directory / "target_site_keywords.json").write_text("{ SYNTHETIC_QZX not json", encoding="utf-8")
    r = _run(_write(tmp_path / "names.txt", NAMES), "--maps", directory)
    assert r.returncode == 2 and not r.stdout
    assert r.stderr.strip() == "Error: cannot load the keyword map (MapError)"
    _no_leak(r.stderr, str(directory), str(tmp_path))


def test_maps_dir_without_the_file_exits_2(tmp_path):
    (tmp_path / "maps").mkdir()
    r = _run(_write(tmp_path / "names.txt", NAMES), "--maps", tmp_path / "maps")
    assert r.returncode == 2 and r.stderr.strip() == "Error: cannot load the keyword map (MapError)"


def test_maps_dir_whose_file_breaks_a_rule_exits_2(tmp_path):
    directory = _map_copy(tmp_path, lambda data: data["groups"]["spine"]["tokens"].append("breast"))
    r = _run(_write(tmp_path / "names.txt", NAMES), "--maps", directory)
    assert r.returncode == 2 and r.stderr.strip() == "Error: cannot load the keyword map (MapError)"


# --- errors ------------------------------------------------------------------------------------------------------

def test_missing_file_exits_2_without_the_path(tmp_path):
    path = tmp_path / "SYNTHETIC_missing.txt"
    r = _run(path)
    assert r.returncode == 2 and not r.stdout
    assert r.stderr.strip() == "Error: cannot read the names file (FileNotFoundError)"
    _no_leak(r.stderr, str(path), path.name, str(tmp_path))


def test_directory_instead_of_file_exits_2(tmp_path):
    r = _run(tmp_path)
    assert r.returncode == 2 and r.stderr.startswith("Error: cannot read the names file (")
    _no_leak(r.stderr, str(tmp_path))


def test_invalid_utf8_exits_2_without_the_bytes(tmp_path):
    path = tmp_path / "SYNTHETIC_bad.txt"
    path.write_bytes(b"SYNTHETIC_QZX ok\n\xff\xfe\xfdFAKE_QZW\n")
    r = _run(path)
    assert r.returncode == 2 and not r.stdout
    assert r.stderr.strip() == "Error: cannot decode the names file (UnicodeDecodeError)"
    _no_leak(r.stderr, str(path), path.name)


@pytest.mark.parametrize("extra", [
    ["SYNTHETIC_QZX_EXTRA"], ["--mapz=SYNTHETIC_QZX_DIR"], ["--maps"],
])
def test_bad_arguments_exit_2_without_echoing_them(tmp_path, extra):
    path = tmp_path / "SYNTHETIC_args.txt"
    _write(path, ["PTV_T12"])
    r = _run(path, *extra)
    assert r.returncode == 2 and not r.stdout
    assert r.stderr.strip() == "Error: bad arguments (see --help)"
    _no_leak(r.stderr, str(path), path.name, "QZX")


@pytest.mark.parametrize("encoding", ["utf-16-le", "utf-16-be", "utf-32"])
def test_text_with_nul_after_decoding_exits_2(tmp_path, encoding):
    path = tmp_path / "nobom.txt"
    path.write_bytes("SYNTHETIC_QZX PTV T12\n".encode(encoding))
    r = _run(path)
    assert r.returncode == 2 and r.stderr.strip() == "Error: cannot decode the names file (UnicodeDecodeError)"
    _no_leak(r.stderr, "QZX")


def test_utf16_with_a_truncated_code_unit_exits_2(tmp_path):
    path = tmp_path / "bad16.txt"
    path.write_bytes(codecs.BOM_UTF16_LE + "Spine".encode("utf-16-le") + b"\x00")
    r = _run(path)
    assert r.returncode == 2 and r.stderr.strip() == "Error: cannot decode the names file (UnicodeDecodeError)"


@pytest.mark.parametrize("lines", [
    [],
    ["Name"],
    ["Name", "SYNTHETIC_QZX PTV T12"],
    ["Name", "abc---"],
    ["Name", ""],
    ["Name", "   "],
    ["", "-----", "Spine"],
    ["   ", "-----", "Spine"],
])
def test_rpt_with_a_bad_header_exits_2_with_fixed_text(tmp_path, lines):
    path = tmp_path / "SYNTHETIC_bad.rpt"
    path.write_bytes("\n".join(lines).encode("utf-8"))
    r = _run(path)
    assert r.returncode == 2 and not r.stdout
    assert r.stderr.strip() == "Error: bad .rpt header (the file needs a header line, then a line of dashes)"
    _no_leak(r.stderr, str(path), path.name)


def test_rpt_with_a_single_line_and_a_trailing_newline_is_a_bad_header(tmp_path):
    path = tmp_path / "one.rpt"
    path.write_bytes(b"Name\r\n")
    assert _run(path).returncode == 2


def test_rpt_with_only_a_header_and_a_rule_prints_zero_counts(tmp_path):
    path = _write(tmp_path / "hdr.rpt", ["Name", "-----", "", "(0 rows affected)"])
    r = _run(path)
    assert r.returncode == 0, r.stderr
    assert _headline(r.stdout, "lines read") == 0


def test_main_returns_the_exit_code_in_process(tmp_path, capsys):
    assert counts.main([str(_write(tmp_path / "names.txt", ["Spine"]))]) == 0
    assert "lines read: 1" in capsys.readouterr().out
    assert counts.main([str(tmp_path / "missing.txt")]) == 2
    assert capsys.readouterr().err.startswith("Error: cannot read the names file (")


def test_unexpected_errors_name_only_the_class(tmp_path, monkeypatch, capsys):
    def boom(*args, **kwargs):
        raise RuntimeError("SYNTHETIC_QZX secret")

    monkeypatch.setattr(counts, "load_target_site_keywords", boom)
    assert counts.main([str(_write(tmp_path / "names.txt", ["Spine"]))]) == 2
    captured = capsys.readouterr()
    assert captured.err.strip() == "Error: counting failed (RuntimeError)"
    _no_leak(captured.out + captured.err)


def test_script_text_is_ascii():
    assert SCRIPT.read_bytes().isascii()
