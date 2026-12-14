"""Patient class rules of ``load-aria``: term matching and the person-style name test
(spec 2026-12-11-aria-load-test-patients.md, decisions 3-5, 7 and 8; issue #162).

This module holds the classifier ``classify`` (rules R0-R15, decision 8) and the pure building blocks it is made of:
the rules file loader, text normalization, the tokenizer, whole-token term matching, the valid-MRN shape, the
person-style test S1-S7 and a few list lookups (R2b names, R8 prefixes, interface accounts). It reads no database and
writes nothing.

Names and IDs are PHI. They are read from the arguments, compared in memory and never stored, logged or put in an
exception message by this module.

Text (decision 3)
-----------------
Every value is NFC-normalized and trimmed; ``None`` is the empty string. A letter is any Unicode letter
(``str.isalpha``); a combining mark (category ``M*``) that NFC cannot compose counts with the letter it follows
(S1, tokens). A digit is an ASCII digit ``0``-``9`` only. Comparisons are case-insensitive (``casefold``)
unless a rule says otherwise (the ``z`` + uppercase prefix).

Terms (decision 4)
------------------
A value is split into tokens on every character that is neither a letter nor an ASCII digit; tokens never split on
case. A term is tokenized the same way and matches a run of consecutive tokens. The last token of the term may be
followed by digits (``TEST3``) and, for distinctive and strong terms only, by one ``s`` before the digits
(``PHANTOMS2``); a multi-word term takes both on its last token. Compound, weak and do-not-use terms take digits
but no ``s``. Prefix forms are raw
string checks: ``ZZ`` (last name, ID), ``QA_`` (ID), lowercase ``z`` + uppercase letter (last name, first name, ID).

Classifier (decisions 2 and 8)
------------------------------
``classify(record, rules)`` takes a ``PatientRecord`` and returns a ``Classification(group, rule)``. The rules run in
the order R0, R1, R2a, R2b, R2c, R3, R4, ..., R15 and the first one that matches decides; the order is part of the
contract. Only ``real`` (R4, R11) is loaded. ``unsure`` is kept as a group and rule label but no record reaches it:
after R4 and R10 every remaining record has a non-MRN ID and a person-style name, which R15 takes. ``classify`` never
prints, logs or puts a name or an ID in an exception message, and ``PatientRecord`` keeps names and IDs out of its
``repr`` for the same reason.

Public API
----------
``classify``, ``PatientRecord``, ``Classification``, the ``GROUP_*`` / ``RULE_*`` constants, ``RULE_LABELS``,
``EXCLUDING_RULE_LABELS``, ``load_patient_class_rules``, ``PatientClassRules``, ``DEFAULT_RULES_PATH``, ``normalize_text``, ``tokenize``,
``clean_first_name``, ``is_valid_mrn``, ``term_matches`` / ``find_qa_term``, ``name_term_matches``,
``id_term_matches``, ``person_style_failed_step`` (R3 passes ``through="S6"``), ``last_name_failed_step`` (R7),
``has_r8_prefix``, ``is_interface_account``, ``is_r2b_last_name`` and the ``KIND_*`` / ``FIELD_*`` constants.
"""
from __future__ import annotations

import json
import re
import unicodedata
from collections.abc import Iterable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from aria_load.maps import MAPS_DIR, MapError

DEFAULT_RULES_PATH = MAPS_DIR / "patient_class_rules.json"

# Term kinds (``TermMatch.kind``).
KIND_STRONG = "strong"
KIND_COMPOUND = "compound"
KIND_MULTIWORD = "multiword"
KIND_DISTINCTIVE = "distinctive"
KIND_WEAK = "weak"
KIND_DO_NOT_USE = "do_not_use"
KIND_PREFIX = "prefix"
QA_KINDS = (KIND_STRONG, KIND_COMPOUND, KIND_MULTIWORD, KIND_DISTINCTIVE, KIND_WEAK, KIND_PREFIX)
ALL_KINDS = (*QA_KINDS, KIND_DO_NOT_USE)
# Kinds whose terms also match with one trailing ``s`` (decision 4; a multi-word term on its last token only).
_PLURAL_KINDS = frozenset({KIND_STRONG, KIND_DISTINCTIVE, KIND_MULTIWORD})

# Fields a value can come from: they decide which prefix forms apply.
FIELD_ID = "id"
FIELD_LAST = "last"
FIELD_FIRST = "first"
_FIELDS = (FIELD_ID, FIELD_LAST, FIELD_FIRST)

PREFIX_ZZ = "ZZ"
PREFIX_QA = "QA_"
PREFIX_Z_UPPER = "z+Upper"

PERSON_STYLE_STEPS = ("S1", "S2", "S3", "S4", "S5", "S6", "S7")

_ASCII_DIGITS = "0123456789"
_S1_PUNCTUATION = frozenset("'\u2019\u2018-.,()\"*`")
_VALID_MRN = re.compile(r"9[0-8][0-9]{7}")
_X_RUN = re.compile(r"x+")

# Groups and rule labels of ``classify`` (decisions 1, 2, 8, 9).
GROUP_REAL = "real"
GROUP_QA = "qa"
GROUP_ARCHIVED = "archived"
GROUP_UNSURE = "unsure"
GROUPS = (GROUP_REAL, GROUP_QA, GROUP_ARCHIVED, GROUP_UNSURE)

RULE_R0 = "R0"
RULE_R1 = "R1"
RULE_R2A = "R2a"
RULE_R2B = "R2b"
RULE_R2C = "R2c"
RULE_R3 = "R3"
RULE_R4 = "R4"
RULE_R5 = "R5"
RULE_R6 = "R6"
RULE_R7 = "R7"
RULE_R8 = "R8"
RULE_R9 = "R9"
RULE_R10 = "R10"
RULE_R11 = "R11"
RULE_R12 = "R12"
RULE_R13 = "R13"
RULE_R14 = "R14"
RULE_R15 = "R15"
RULE_UNSURE = "unsure"
# In rule order (the order is part of the contract).
RULE_LABELS = (
    RULE_R0, RULE_R1, RULE_R2A, RULE_R2B, RULE_R2C, RULE_R3, RULE_R4, RULE_R5, RULE_R6, RULE_R7, RULE_R8, RULE_R9,
    RULE_R10, RULE_R11, RULE_R12, RULE_R13, RULE_R14, RULE_R15, RULE_UNSURE,
)
# The rules that can exclude a patient: every rule but the two that load one (R4, R11).
EXCLUDING_RULE_LABELS = tuple(label for label in RULE_LABELS if label not in (RULE_R4, RULE_R11))

_DELETED_PATIENT = "deletedpatient"
_NOT_AVAILABLE = "na"
_TWENTY_DIGITS = re.compile(r"[0-9]{20}")
_NINE_DIGITS = re.compile(r"[0-9]{9}")
_ONE_TO_EIGHT_DIGITS = re.compile(r"[0-9]{1,8}")
_DIGIT_RUN_OF_SIX = re.compile(r"[0-9]{6}")
# A valid-MRN-shaped run of exactly 9 digits: no digit directly before or after it (R7).
_EMBEDDED_MRN = re.compile(r"(?<![0-9])9[0-8][0-9]{7}(?![0-9])")
# Dates inside an ID (R9): month-day-year, and year-month-day with a 4-digit year. One separator kind per date.
_DATE_MDY = re.compile(r"(?<![0-9])([0-9]{1,2})([_\-/.])([0-9]{1,2})\2([0-9]{4}|[0-9]{2})(?![0-9])")
_DATE_YMD = re.compile(r"(?<![0-9])([0-9]{4})([_\-/.])([0-9]{1,2})\2([0-9]{1,2})(?![0-9])")
# Date IDs (R13): MMDDYYYY, YYYYMMDD and 00YYYYMMDD, each optionally followed by 1-3 letters or digits.
_DATE_ID_FORMS = (
    (re.compile(r"([0-9]{2})([0-9]{2})([0-9]{4})"), (0, 1, 2)),      # month, day, year
    (re.compile(r"([0-9]{4})([0-9]{2})([0-9]{2})"), (1, 2, 0)),
    (re.compile(r"00([0-9]{4})([0-9]{2})([0-9]{2})"), (1, 2, 0)),
)
_MAX_DATE_SUFFIX = 3

_REQUIRED_LISTS = (
    "distinctive_terms", "weak_terms", "strong_terms", "compound_terms", "multiword_terms", "do_not_use_terms",
    "s2_organization_names", "s2_organization_tokens", "s4_last_names", "s4_first_names",
    "s5_body_part_last_names", "r2b_last_names", "r8_prefixes", "interface_accounts",
)
_TERM_LISTS = (
    "distinctive_terms", "weak_terms", "strong_terms", "compound_terms", "multiword_terms", "do_not_use_terms",
    "s2_organization_tokens",
)


def normalize_text(value: str | None) -> str:
    """NFC-normalize and trim a value; ``None`` is the empty string (decision 3).

    Parameters
    ----------
    value:
        A name, an ID or any text from the DWH.

    Returns
    -------
    str
        The normalized text.
    """
    if value is None:
        return ""
    return unicodedata.normalize("NFC", str(value)).strip()


def _is_word_char(char: str) -> bool:
    return char.isalpha() or char in _ASCII_DIGITS


def _is_mark(char: str) -> bool:
    """A Unicode combining mark (category ``M*``). NFC leaves one standing when no precomposed letter exists."""
    return unicodedata.category(char).startswith("M")


def tokenize(text: str | None) -> list[str]:
    """Split a value into case-folded tokens of letters and ASCII digits (decision 4).

    Parameters
    ----------
    text:
        Any value; it is normalized first. Every character that is not a Unicode letter or an ASCII digit
        separates tokens (``_``, ``-``, ``'``, whitespace, non-ASCII digits), except a combining mark after a letter,
        which stays in that letter's token. Case changes do not.

    Returns
    -------
    list[str]
        The tokens, case-folded, in order.
    """
    tokens: list[str] = []
    current: list[str] = []
    for char in normalize_text(text):
        if _is_word_char(char) or (_is_mark(char) and current and current[-1] not in _ASCII_DIGITS):
            current.append(char)  # a mark after a letter stays in the letter's token
        elif current:
            tokens.append("".join(current).casefold())
            current = []
    if current:
        tokens.append("".join(current).casefold())
    return tokens


def clean_first_name(value: str | None) -> str:
    """The first name used by S1-S7: ASCII digits and periods removed, then trimmed (decision 7).

    Parameters
    ----------
    value:
        The raw first name.

    Returns
    -------
    str
        The cleaned first name, possibly empty.
    """
    text = normalize_text(value)
    return text.translate({ord(char): None for char in _ASCII_DIGITS + "."}).strip()


def is_valid_mrn(value: str | None) -> bool:
    """True for exactly 9 ASCII digits, the first ``9``, the second ``0``-``8`` (decision 8).

    Parameters
    ----------
    value:
        A ``PatientId``; it is normalized (trimmed) first.

    Returns
    -------
    bool
        Whether the ID has the valid-MRN shape.
    """
    return _VALID_MRN.fullmatch(normalize_text(value)) is not None


def _fold_list(values: Iterable[str]) -> frozenset[str]:
    return frozenset(normalize_text(value).casefold() for value in values)


def _collapse(value: str) -> str:
    return " ".join(value.split()).casefold()


@dataclass(frozen=True)
class _Term:
    """A listed term, tokenized: ``tokens`` all but the last must match exactly (case-folded)."""

    spelling: str
    tokens: tuple[str, ...]
    kind: str

    def matches(self, tokens: list[str]) -> bool:
        size = len(self.tokens)
        head = list(self.tokens[:-1])
        last = self.tokens[-1]
        plural = self.kind in _PLURAL_KINDS
        for start in range(len(tokens) - size + 1):
            if tokens[start:start + size - 1] != head:
                continue
            token = tokens[start + size - 1]
            base = token.rstrip(_ASCII_DIGITS)
            if token == last or base == last or (plural and base == last + "s"):
                return True
        return False


@dataclass(frozen=True)
class PatientClassRules:
    """The committed term and name lists of the patient classifier (``patient_class_rules.json``).

    Every list is a tuple of strings as spelled in the file. ``term_matches`` and the person-style test use
    case-folded, tokenized forms that are built once when the object is created.

    Attributes
    ----------
    rules_version:
        Version of the site's rule document the lists follow (``v5``).
    distinctive_terms, weak_terms, strong_terms, compound_terms, multiword_terms, do_not_use_terms:
        Term lists (decision 5). Weak terms are ignored for a valid MRN. Strong terms are R3 terms. Do-not-use
        terms are the R2c terms and are not QA terms.
    s2_organization_names, s2_organization_tokens:
        S2: a first name equal to a name, or with a token equal to a token.
    s4_last_names, s4_first_names:
        S4 placeholders (an empty name and a run of ``X`` are placeholders too).
    s5_body_part_last_names:
        S5 last names that are body parts.
    r2b_last_names:
        R2b last names (``PUBLIC``, ``ZZPUBLIC``).
    r8_prefixes:
        R8 ID prefixes.
    interface_accounts:
        ``HstryUserName`` values of interface accounts (R12).
    """

    rules_version: str
    distinctive_terms: tuple[str, ...]
    weak_terms: tuple[str, ...]
    strong_terms: tuple[str, ...]
    compound_terms: tuple[str, ...]
    multiword_terms: tuple[str, ...]
    do_not_use_terms: tuple[str, ...]
    s2_organization_names: tuple[str, ...]
    s2_organization_tokens: tuple[str, ...]
    s4_last_names: tuple[str, ...]
    s4_first_names: tuple[str, ...]
    s5_body_part_last_names: tuple[str, ...]
    r2b_last_names: tuple[str, ...]
    r8_prefixes: tuple[str, ...]
    interface_accounts: tuple[str, ...]
    _terms: dict[str, tuple[_Term, ...]] = field(init=False, repr=False, compare=False, hash=False)
    _folded: dict[str, frozenset[str]] = field(init=False, repr=False, compare=False, hash=False)

    def __post_init__(self) -> None:
        by_kind = {
            KIND_STRONG: self.strong_terms, KIND_COMPOUND: self.compound_terms,
            KIND_MULTIWORD: self.multiword_terms, KIND_DISTINCTIVE: self.distinctive_terms,
            KIND_WEAK: self.weak_terms, KIND_DO_NOT_USE: self.do_not_use_terms,
        }
        terms = {
            kind: tuple(_Term(spelling, tuple(tokenize(spelling)), kind) for spelling in spellings)
            for kind, spellings in by_kind.items()
        }
        folded = {
            "s2_names": _fold_list(self.s2_organization_names),
            "s2_tokens": _fold_list(self.s2_organization_tokens),
            "s4_last": _fold_list(self.s4_last_names),
            "s4_first": _fold_list(self.s4_first_names),
            "s5": frozenset(_collapse(name) for name in self.s5_body_part_last_names),
            "r2b": _fold_list(self.r2b_last_names),
            "r8": frozenset(normalize_text(prefix).casefold() for prefix in self.r8_prefixes),
            "accounts": _fold_list(self.interface_accounts),
        }
        object.__setattr__(self, "_terms", terms)
        object.__setattr__(self, "_folded", folded)


def _read_failure(name: str, problem: str) -> MapError:
    """The file name and a fixed problem text (the preflight message already says "patient class rules file")."""
    return MapError(f"{name} {problem}")


def load_patient_class_rules(path: Path | str = DEFAULT_RULES_PATH) -> PatientClassRules:
    """Read and validate the rules file.

    Parameters
    ----------
    path:
        The JSON file; defaults to the packaged ``patient_class_rules.json``.

    Returns
    -------
    PatientClassRules
        The validated lists.

    Raises
    ------
    MapError
        The file is missing, is not valid JSON, is not an object, lacks a key, holds a non-list, or a list holds a
        non-string or blank entry (a term with no letters or digits counts as blank). The message names the file
        (and, for a list problem, the fixed key name), never a value from it.
    """
    path = Path(path)
    name = path.name
    try:
        data: Any = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise _read_failure(name, f"is missing or is not valid JSON ({type(exc).__name__})") from None
    if not isinstance(data, dict):
        raise _read_failure(name, "must be a JSON object")
    version = data.get("rules_version")
    if not isinstance(version, str) or not version.strip():
        raise _read_failure(name, "needs a non-empty string rules_version")
    lists: dict[str, tuple[str, ...]] = {}
    for key in _REQUIRED_LISTS:
        if key not in data:
            raise _read_failure(name, f"is malformed: key {key} is missing")
        values = data[key]
        if not isinstance(values, list):
            raise _read_failure(name, f"is malformed: key {key} must be a list")
        for value in values:
            if not isinstance(value, str):
                raise _read_failure(name, f"is malformed: key {key} must hold strings only")
            if not value.strip() or (key in _TERM_LISTS and not tokenize(value)):
                raise _read_failure(name, f"is malformed: key {key} holds a blank entry")
        lists[key] = tuple(values)
    return PatientClassRules(rules_version=version, **lists)


@dataclass(frozen=True)
class TermMatch:
    """A term that matched: ``kind`` (a ``KIND_*`` constant) and ``term`` as spelled in the rules file.

    For a prefix form ``term`` is ``ZZ``, ``QA_`` or ``z+Upper``.
    """

    kind: str
    term: str


def _prefix_matches(text: str, field_name: str) -> list[TermMatch]:
    found: list[TermMatch] = []
    if field_name in (FIELD_ID, FIELD_LAST) and text.casefold().startswith("zz"):
        found.append(TermMatch(KIND_PREFIX, PREFIX_ZZ))
    if field_name == FIELD_ID and text.casefold().startswith("qa_"):
        found.append(TermMatch(KIND_PREFIX, PREFIX_QA))
    if len(text) >= 2 and text[0] == "z" and text[1].isupper():
        found.append(TermMatch(KIND_PREFIX, PREFIX_Z_UPPER))
    return found


def term_matches(
    rules: PatientClassRules,
    text: str | None,
    *,
    field: str,
    kinds: Iterable[str] = QA_KINDS,
    valid_mrn: bool = False,
) -> tuple[TermMatch, ...]:
    """Every term of the given kinds that matches ``text`` (decision 4).

    Parameters
    ----------
    rules:
        The loaded rules.
    text:
        A last name, a cleaned first name or an ID. ``None`` matches nothing.
    field:
        ``FIELD_ID``, ``FIELD_LAST`` or ``FIELD_FIRST``; it selects the prefix forms that apply.
    kinds:
        The ``KIND_*`` values to look for. Defaults to every QA term kind (everything but do-not-use terms).
    valid_mrn:
        True when the record's ID is a valid MRN; weak terms are then ignored (decision 5). Strong terms and
        do-not-use terms never are.

    Returns
    -------
    tuple[TermMatch, ...]
        The matches, in the order of ``ALL_KINDS``. A term in two lists (``Study`` is weak and strong) is reported
        once per list.
    """
    if field not in _FIELDS:
        raise ValueError("unknown field")
    wanted = set(kinds)
    unknown = wanted - set(ALL_KINDS)
    if unknown:
        raise ValueError(f"unknown term kinds {sorted(unknown)!r}")
    value = normalize_text(text)
    if not value:
        return ()
    tokens = tokenize(value)
    found: list[TermMatch] = []
    for kind in ALL_KINDS:
        if kind not in wanted:
            continue
        if kind == KIND_PREFIX:
            found.extend(_prefix_matches(value, field))
        elif kind == KIND_WEAK and valid_mrn:
            continue
        else:
            found.extend(TermMatch(kind, term.spelling) for term in rules._terms[kind] if term.matches(tokens))
    return tuple(found)


def find_qa_term(
    rules: PatientClassRules, text: str | None, *, field: str, valid_mrn: bool = False,
) -> TermMatch | None:
    """The first QA term (any kind but do-not-use) that matches ``text``, or None.

    Parameters
    ----------
    rules, text, field, valid_mrn:
        As for ``term_matches``.

    Returns
    -------
    TermMatch | None
        The first match in ``term_matches`` order, or None.
    """
    found = term_matches(rules, text, field=field, valid_mrn=valid_mrn)
    return found[0] if found else None


def name_term_matches(
    rules: PatientClassRules,
    last_name: str | None,
    first_name: str | None,
    *,
    kinds: Iterable[str] = QA_KINDS,
    valid_mrn: bool = False,
) -> tuple[TermMatch, ...]:
    """Term matches in the name: the last name, then the cleaned first name (decision 8, "Name").

    Parameters
    ----------
    rules:
        The loaded rules.
    last_name, first_name:
        The raw names; the first name is cleaned before matching.
    kinds, valid_mrn:
        As for ``term_matches``.

    Returns
    -------
    tuple[TermMatch, ...]
        The last-name matches followed by the first-name matches.
    """
    kinds = tuple(kinds)
    return (
        *term_matches(rules, last_name, field=FIELD_LAST, kinds=kinds, valid_mrn=valid_mrn),
        *term_matches(rules, clean_first_name(first_name), field=FIELD_FIRST, kinds=kinds, valid_mrn=valid_mrn),
    )


def id_term_matches(
    rules: PatientClassRules,
    patient_id: str | None,
    *,
    kinds: Iterable[str] = QA_KINDS,
    valid_mrn: bool = False,
) -> tuple[TermMatch, ...]:
    """Term matches in the ID (``PatientId``).

    Parameters
    ----------
    rules:
        The loaded rules.
    patient_id:
        The raw ``PatientId``.
    kinds, valid_mrn:
        As for ``term_matches``.

    Returns
    -------
    tuple[TermMatch, ...]
        The matches in the ID.
    """
    return term_matches(rules, patient_id, field=FIELD_ID, kinds=kinds, valid_mrn=valid_mrn)


# -- person-style test (decision 7) ------------------------------------------------------------------------------

def _s1_ok(text: str) -> bool:
    previous = ""
    for char in text:
        if _is_mark(char):
            if not (previous.isalpha() or (previous and _is_mark(previous))):  # a mark is allowed after a letter
                return False
        elif not (char.isalpha() or char.isspace() or char in _S1_PUNCTUATION):
            return False
        previous = char
    return True


def _s2_ok(rules: PatientClassRules, first: str) -> bool:
    folded = rules._folded
    return first.casefold() not in folded["s2_names"] and not (set(tokenize(first)) & folded["s2_tokens"])


def _s3_ok(last: str, first: str) -> bool:
    return not (len("".join(last.split())) <= 2 and len("".join(first.split())) <= 2)


def _last_placeholder(rules: PatientClassRules, last: str) -> bool:
    folded = last.casefold()
    return not folded or folded in rules._folded["s4_last"] or _X_RUN.fullmatch(folded) is not None


def _first_placeholder(rules: PatientClassRules, first: str) -> bool:
    folded = first.casefold()
    return not folded or folded in rules._folded["s4_first"]


def _s5_ok(rules: PatientClassRules, last: str) -> bool:
    return _collapse(last) not in rules._folded["s5"]


def _s6_ok(last: str, first: str) -> bool:
    a = "".join(char for char in last if char.isalpha()).casefold()
    b = "".join(char for char in first if char.isalpha()).casefold()
    if a == b:
        return False
    return not (len(a) >= 4 and len(b) >= 4 and (a.startswith(b[:4]) or b.startswith(a[:4])))


def person_style_failed_step(
    rules: PatientClassRules,
    last_name: str | None,
    first_name: str | None,
    *,
    valid_mrn: bool,
    through: str = "S7",
) -> str | None:
    """Run the person-style test S1-S7 and return the first step that fails, or None when the name passes.

    Parameters
    ----------
    rules:
        The loaded rules.
    last_name, first_name:
        The raw names; they are normalized here and the first name is cleaned (digits and periods removed).
    valid_mrn:
        True when the ID is a valid MRN: S3 and S6 are skipped and weak terms are ignored in S7 (decisions 5, 7).
    through:
        ``"S7"`` for the full test; ``"S6"`` for the R3 variant, which skips the QA-term step.

    Returns
    -------
    str | None
        ``"S1"`` to ``"S7"``, the step that rejected the name, or None.
    """
    if through not in ("S6", "S7"):
        raise ValueError("through must be 'S6' or 'S7'")
    last = normalize_text(last_name)
    first = clean_first_name(first_name)
    if not (_s1_ok(last) and _s1_ok(first)):
        return "S1"
    if not _s2_ok(rules, first):
        return "S2"
    if not valid_mrn and not _s3_ok(last, first):
        return "S3"
    if _last_placeholder(rules, last) or _first_placeholder(rules, first):
        return "S4"
    if not _s5_ok(rules, last):
        return "S5"
    if not valid_mrn and not _s6_ok(last, first):
        return "S6"
    if through == "S6":
        return None
    if name_term_matches(rules, last, first, valid_mrn=valid_mrn):
        return "S7"
    return None


def last_name_failed_step(rules: PatientClassRules, last_name: str | None, *, valid_mrn: bool = False) -> str | None:
    """The R7 test, "the last name is person-style": S1, the last-name half of S4, S5 and S7 on the last name.

    Returns the first failing step (``"S1"``, ``"S4"``, ``"S5"`` or ``"S7"``) or None.
    """
    last = normalize_text(last_name)
    if not _s1_ok(last):
        return "S1"
    if _last_placeholder(rules, last):
        return "S4"
    if not _s5_ok(rules, last):
        return "S5"
    if term_matches(rules, last, field=FIELD_LAST, valid_mrn=valid_mrn):
        return "S7"
    return None


# -- small list lookups ------------------------------------------------------------------------------------------

def has_r8_prefix(rules: PatientClassRules, patient_id: str | None) -> bool:
    """True when the ID starts with an R8 prefix.

    Parameters
    ----------
    rules:
        The loaded rules.
    patient_id:
        The raw ``PatientId``.

    Returns
    -------
    bool
        Whether the normalized ID starts with one of ``r8_prefixes``.
    """
    value = normalize_text(patient_id).casefold()
    return any(value.startswith(prefix) for prefix in rules._folded["r8"])


def is_interface_account(rules: PatientClassRules, user_name: str | None) -> bool:
    """True when ``HstryUserName`` is an interface account (case-insensitive, trimmed).

    Parameters
    ----------
    rules:
        The loaded rules.
    user_name:
        The raw ``HstryUserName``.

    Returns
    -------
    bool
        Whether it equals one of ``interface_accounts``; blank is False.
    """
    value = normalize_text(user_name).casefold()
    return bool(value) and value in rules._folded["accounts"]


def is_r2b_last_name(rules: PatientClassRules, last_name: str | None) -> bool:
    """True when the last name equals an R2b name (``PUBLIC``, ``ZZPUBLIC``), case-insensitively.

    Parameters
    ----------
    rules:
        The loaded rules.
    last_name:
        The raw last name.

    Returns
    -------
    bool
        Whether it equals one of ``r2b_last_names``; blank is False.
    """
    value = normalize_text(last_name).casefold()
    return bool(value) and value in rules._folded["r2b"]


# -- classify (decision 8) ---------------------------------------------------------------------------------------

@dataclass(frozen=True)
class PatientRecord:
    """The ``DimPatient`` columns the classifier reads.

    Names, the ID and the modifier name are PHI, so they are left out of ``repr`` (a traceback or a test diff
    must not print them).

    Attributes
    ----------
    dim_patient_id:
        ``DimPatientID``.
    patient_id:
        ``PatientId`` (the MRN or a legacy ID); ``None`` is the empty string.
    last_name, first_name:
        ``PatientLastName`` and ``PatientFirstName``; ``None`` is the empty string.
    patient_type:
        ``PatientType`` (``DeletedPatient`` is R2a).
    hstry_user_name:
        ``HstryUserName``, the DWH's last modifier (R12 interface accounts).
    """

    dim_patient_id: int
    patient_id: str | None = field(repr=False)
    last_name: str | None = field(repr=False)
    first_name: str | None = field(repr=False)
    patient_type: str | None
    hstry_user_name: str | None = field(repr=False)


@dataclass(frozen=True)
class Classification:
    """The outcome of ``classify``: ``group`` (a ``GROUP_*`` constant) and the ``rule`` that decided it.

    Attributes
    ----------
    group:
        ``real``, ``qa``, ``archived`` or ``unsure``. Only ``real`` is loaded.
    rule:
        One of ``RULE_LABELS``.
    """

    group: str
    rule: str


def _month_day_ok(month: int, day: int) -> bool:
    return 1 <= month <= 12 and 1 <= day <= 31


def _year_ok(year: int) -> bool:
    return 1900 <= year <= 2099


def _has_embedded_date(text: str) -> bool:
    """R9: a month-day-year or year-month-day date with no digit directly before or after it.

    Every start offset is tried, because a candidate that fails the range check must not hide a later valid one.
    """
    for start in range(len(text)):
        found = _DATE_MDY.match(text, start)
        if found:
            month, day, year = int(found.group(1)), int(found.group(3)), found.group(4)
            if _month_day_ok(month, day) and (len(year) == 2 or _year_ok(int(year))):
                return True
        found = _DATE_YMD.match(text, start)
        if found and _year_ok(int(found.group(1))) and _month_day_ok(int(found.group(3)), int(found.group(4))):
            return True
    return False


def _is_date_id(text: str) -> bool:
    """R13: the ID is a date (MMDDYYYY, YYYYMMDD or 00YYYYMMDD) with at most 3 letters or digits after it."""
    for pattern, (month_at, day_at, year_at) in _DATE_ID_FORMS:
        found = pattern.match(text)
        if not found:
            continue
        rest = text[found.end():]
        if len(rest) > _MAX_DATE_SUFFIX or not all(_is_word_char(char) for char in rest):
            continue
        groups = [int(group) for group in found.groups()]
        if _month_day_ok(groups[month_at], groups[day_at]) and _year_ok(groups[year_at]):
            return True
    return False


def classify(record: PatientRecord, rules: PatientClassRules) -> Classification:
    """Sort a ``DimPatient`` row into real, qa, archived or unsure by rules R0-R15 (decision 8).

    The rules run in order and the first one that matches decides. "Name" is the last name and the cleaned first
    name. The function is pure: it reads nothing but its arguments, prints and logs nothing, and no exception
    message holds a name or an ID.

    Parameters
    ----------
    record:
        The row's ``DimPatientID``, ``PatientId``, names, ``PatientType`` and ``HstryUserName``.
    rules:
        The loaded rules (``load_patient_class_rules``).

    Returns
    -------
    Classification
        The group and the rule that decided it. ``real`` comes only from R4 and R11; ``unsure`` is returned only if
        no rule matches, which cannot happen today (decision 2).
    """
    patient_id = normalize_text(record.patient_id)
    last = normalize_text(record.last_name)
    first = clean_first_name(record.first_name)
    valid = is_valid_mrn(patient_id)

    def has_qa_term(*, kinds: Iterable[str] = QA_KINDS, in_id: bool = True) -> bool:
        kinds = tuple(kinds)
        return bool(
            (in_id and id_term_matches(rules, patient_id, kinds=kinds, valid_mrn=valid))
            or name_term_matches(rules, last, first, kinds=kinds, valid_mrn=valid)
        )

    if record.dim_patient_id == 0 or patient_id.casefold() == _NOT_AVAILABLE:                       # R0
        return Classification(GROUP_QA, RULE_R0)
    if _TWENTY_DIGITS.fullmatch(patient_id):                                                         # R1
        return Classification(GROUP_QA if has_qa_term(in_id=False) else GROUP_ARCHIVED, RULE_R1)

    style_failed = person_style_failed_step(rules, last, first, valid_mrn=valid)
    if normalize_text(record.patient_type).casefold() == _DELETED_PATIENT:                          # R2a
        person_style = style_failed is None
        id_has_qa_term = bool(id_term_matches(rules, patient_id, valid_mrn=valid))
        return Classification(GROUP_ARCHIVED if person_style and not id_has_qa_term else GROUP_QA, RULE_R2A)
    if is_r2b_last_name(rules, last):                                                                # R2b
        return Classification(GROUP_QA, RULE_R2B)
    if has_qa_term(kinds=(KIND_DO_NOT_USE,)):                                                        # R2c
        strong = has_qa_term(kinds=(KIND_STRONG,))
        return Classification(GROUP_QA if strong else GROUP_ARCHIVED, RULE_R2C)
    if (
        valid                                                                                        # R3
        and name_term_matches(rules, last, first, kinds=(KIND_STRONG,), valid_mrn=True)
        and person_style_failed_step(rules, last, first, valid_mrn=True, through="S6") is None
    ):
        return Classification(GROUP_QA, RULE_R3)
    if valid and style_failed is None:                                                               # R4
        return Classification(GROUP_REAL, RULE_R4)
    if has_qa_term():                                                                                # R5
        return Classification(GROUP_QA, RULE_R5)
    if valid and style_failed == "S1":                                                               # R6
        return Classification(GROUP_ARCHIVED, RULE_R6)
    if (
        not valid                                                                                    # R7
        and _EMBEDDED_MRN.search(patient_id)
        and last_name_failed_step(rules, last, valid_mrn=False) is None
    ):
        return Classification(GROUP_ARCHIVED, RULE_R7)
    if has_r8_prefix(rules, patient_id):                                                             # R8
        return Classification(GROUP_QA, RULE_R8)
    if _has_embedded_date(patient_id):                                                               # R9
        return Classification(GROUP_QA, RULE_R9)
    if style_failed is not None:                                                                     # R10
        return Classification(GROUP_QA, RULE_R10)
    if _NINE_DIGITS.fullmatch(patient_id) and not valid and patient_id[0] != "0" and len(set(patient_id)) > 1:
        return Classification(GROUP_REAL, RULE_R11)                                                  # R11
    if is_interface_account(rules, record.hstry_user_name) and (
        "@" in patient_id or _ONE_TO_EIGHT_DIGITS.fullmatch(patient_id)
    ):
        return Classification(GROUP_ARCHIVED, RULE_R12)                                              # R12
    if _is_date_id(patient_id) or patient_id[:1] in ("z", "Z"):                                      # R13
        return Classification(GROUP_QA, RULE_R13)
    if any(char.isalpha() for char in patient_id) and not _DIGIT_RUN_OF_SIX.search(patient_id):     # R14
        return Classification(GROUP_QA, RULE_R14)
    if not valid and style_failed is None:                                                           # R15
        return Classification(GROUP_ARCHIVED, RULE_R15)
    return Classification(GROUP_UNSURE, RULE_UNSURE)


if __name__ == "__main__":
    pass
