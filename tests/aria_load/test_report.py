"""The ``load-aria`` run report: the ``exclusions`` object, the summary lines and the private report rows
(spec 2026-12-11-aria-load-test-patients.md decisions 12 and 14, AC12-AC14). SYNTHETIC_ values only."""
from __future__ import annotations

import csv
import io
import json

import pytest

from aria_load import patient_class
from aria_load import report as report_mod
from aria_load.dwh_reader import LOADED_KEYS, OVERRIDE_KEYS, OVERRIDE_RULE, ExcludedPatient, ExclusionSummary
from aria_load.report import (
    PRIVATE_REPORT_HEADER,
    REPORT_SCHEMA_VERSION,
    LoadReport,
    RefusedPatient,
    SkippedEntity,
    write_private_report,
)
from aria_load.rows import WRITTEN_TABLES


def summary() -> ExclusionSummary:
    """A summary with distinct non-zero counts so a swapped key shows."""
    base = ExclusionSummary.empty(rules_version="2026-12-11", override_file=True)
    base.by_group.update({"qa": 5, "archived": 3, "unsure": 1})
    base.by_rule.update({"R10": 4, "R2a": 3, "R5": 2})
    base.excluded_valid_mrn.update({"R10": 1, "R5": 2})
    base.overrides.update({"exclude": 2, "include": 3, "include_unneeded": 4, "not_in_cohort": 5})
    base.loaded_by_rule.update({"R4": 6, "R11": 7, "include": 3})
    return base


def make(**kw) -> LoadReport:
    report = LoadReport(mode="write", full_run=True, cohort_size=3)
    report.exclusions = summary()
    for key, value in kw.items():
        setattr(report, key, value)
    return report


def excluded(n: int, group: str, rule: str, valid: bool) -> ExcludedPatient:
    return ExcludedPatient(f"SYNTHETIC_MRN_{n}", str(5000 + n), group, rule, valid)


class TestToDict:
    def test_exclusions_object_has_exactly_the_documented_keys(self):
        d = make().to_dict()["exclusions"]
        assert set(d) == {"by_group", "by_rule", "excluded_valid_mrn", "overrides", "loaded_by_rule", "rules_version",
                          "override_file", "already_in_o3"}
        assert d["loaded_by_rule"] == {"R4": 6, "R11": 7, "include": 3}
        assert list(d["loaded_by_rule"]) == list(LOADED_KEYS)
        assert d["by_group"] == {"qa": 5, "archived": 3, "unsure": 1}
        assert d["by_rule"]["R10"] == 4 and d["by_rule"]["R2a"] == 3 and d["by_rule"]["R5"] == 2
        assert set(d["by_rule"]) == set(patient_class.EXCLUDING_RULE_LABELS)
        assert d["excluded_valid_mrn"]["R5"] == 2 and d["excluded_valid_mrn"]["R10"] == 1
        assert set(d["excluded_valid_mrn"]) == set(patient_class.EXCLUDING_RULE_LABELS)
        assert d["overrides"] == {"exclude": 2, "include": 3, "include_unneeded": 4, "not_in_cohort": 5}
        assert set(d["overrides"]) == set(OVERRIDE_KEYS)
        assert d["rules_version"] == "2026-12-11"

    def test_override_file_is_a_bool_never_a_path(self):
        assert make().to_dict()["exclusions"]["override_file"] is True
        off = make(exclusions=ExclusionSummary.empty(override_file=False)).to_dict()["exclusions"]
        assert off["override_file"] is False

    def test_a_default_report_has_a_zero_exclusions_object_and_a_null_already_in_o3(self):
        d = LoadReport(mode="write", full_run=True, cohort_size=0).to_dict()["exclusions"]
        assert d["already_in_o3"] is None
        assert d["by_group"] == {"qa": 0, "archived": 0, "unsure": 0}
        assert set(d["overrides"].values()) == {0}

    def test_already_in_o3_is_patients_and_rows_for_every_written_table(self):
        rows = dict.fromkeys(WRITTEN_TABLES, 0)
        rows["RTCourse"] = 4
        d = make(already_in_o3={"patients": 2, "rows": rows}).to_dict()["exclusions"]["already_in_o3"]
        assert d == {"patients": 2, "rows": rows}
        assert set(d["rows"]) == set(WRITTEN_TABLES)

    def test_the_schema_version_stays_1_and_the_other_keys_are_unchanged(self):
        d = make().to_dict()
        assert REPORT_SCHEMA_VERSION == 1 and d["schema_version"] == 1
        assert {"mode", "full_run", "cohort_size", "unknown_mrns", "patients", "tables", "refusals", "skips",
                "unmapped", "orphans", "aborted"} <= set(d)

    def test_it_is_json_and_carries_no_value(self):
        assert "SYNTHETIC" not in json.dumps(make().to_dict())

    def test_the_dict_is_rebuilt_on_every_call(self):
        report = make()
        report.to_dict()["exclusions"]["by_group"]["qa"] = 99
        assert report.to_dict()["exclusions"]["by_group"]["qa"] == 5


class TestSummaryLines:
    def test_one_group_line_and_one_override_line(self):
        lines = make().summary_lines()
        groups = [x for x in lines if x.startswith("excluded patients by group")]
        overrides = [x for x in lines if x.startswith("exclusion overrides")]
        assert groups == ["excluded patients by group: archived 3, qa 5, unsure 1"]
        assert overrides == ["exclusion overrides: exclude 2, include 3, include_unneeded 4, not_in_cohort 5"]
        assert [x for x in lines if x.startswith("loaded patients by rule")] == [
            "loaded patients by rule: R4 6, R11 7, include 3"]

    def test_zero_counts_are_still_shown(self):
        lines = LoadReport(mode="write", full_run=True, cohort_size=0).summary_lines()
        assert "excluded patients by group: archived 0, qa 0, unsure 0" in lines
        assert "exclusion overrides: exclude 0, include 0, include_unneeded 0, not_in_cohort 0" in lines
        assert "loaded patients by rule: R4 0, R11 0, include 0" in lines

    def test_no_mrn_in_the_lines(self):
        assert "SYNTHETIC" not in "\n".join(make().summary_lines())

    def test_no_other_line_mentions_exclusions(self):
        lines = make().summary_lines()
        assert len([x for x in lines if "exclu" in x]) == 2


class TestPrivateReport:
    def write(self, *args, **kw) -> list[list[str]]:
        handle = io.StringIO()
        write_private_report(handle, *args, **kw)
        return list(csv.reader(handle.getvalue().splitlines()))

    def write_text(self, *args, **kw) -> str:
        handle = io.StringIO()
        write_private_report(handle, *args, **kw)
        return handle.getvalue()

    def test_old_content_is_removed(self):
        handle = io.StringIO("old,stale,row\n" * 50)
        write_private_report(handle, [])
        assert "stale" not in handle.getvalue()

    def test_the_header_gains_a_trailing_valid_mrn_column(self):
        assert PRIVATE_REPORT_HEADER == ("mrn", "reason", "table", "source_table", "source_key", "valid_mrn")
        assert self.write([]) == [list(PRIVATE_REPORT_HEADER)]

    def test_existing_row_kinds_have_an_empty_valid_mrn(self):
        skip = SkippedEntity("SYNTHETIC_MRN_2", "details type conflict", "RTTreatedPlanDetailsXRT", "DimPlan", "7001")
        gone = SkippedEntity("SYNTHETIC_MRN_3", "prescription no longer approved", "RTPrescription",
                             "DimPrescription", "8001")
        rows = self.write([RefusedPatient("SYNTHETIC_MRN_1", "plan belongs to another patient")], [skip], [gone])
        assert rows[1:] == [
            ["SYNTHETIC_MRN_1", "plan belongs to another patient", "", "", "", ""],
            ["SYNTHETIC_MRN_2", "details type conflict", "RTTreatedPlanDetailsXRT", "DimPlan", "7001", ""],
            ["SYNTHETIC_MRN_3", "prescription no longer approved", "RTPrescription", "DimPrescription", "8001", ""]]

    def test_one_row_per_excluded_patient_with_group_rule_and_valid_mrn(self):
        rows = self.write([], excluded=[excluded(1, "qa", "R10", False), excluded(2, "archived", "R2a", True)])
        assert rows[1:] == [["SYNTHETIC_MRN_1", "excluded: qa (R10)", "", "", "", "no"],
                            ["SYNTHETIC_MRN_2", "excluded: archived (R2a)", "", "", "", "yes"]]

    def test_an_override_file_exclusion_gets_its_own_reason_whatever_the_group(self):
        rows = self.write([], excluded=[excluded(3, "real", OVERRIDE_RULE, True),
                                        excluded(4, "qa", OVERRIDE_RULE, False)])
        assert rows[1:] == [["SYNTHETIC_MRN_3", "excluded: override file", "", "", "", "yes"],
                            ["SYNTHETIC_MRN_4", "excluded: override file", "", "", "", "no"]]

    def test_an_excluded_patient_already_in_o3_gets_one_more_row(self):
        both = excluded(5, "unsure", "unsure", False)
        rows = self.write([], excluded=[both], already_in_o3=[both])
        assert rows[1:] == [["SYNTHETIC_MRN_5", "excluded: unsure (unsure)", "", "", "", "no"],
                            ["SYNTHETIC_MRN_5", "excluded patient already in O3", "", "", "", "no"]]

    def test_a_file_exclusion_of_a_rule_excluded_patient_keeps_the_rule(self):
        both = ExcludedPatient("SYNTHETIC_MRN_7", "5007", "qa", OVERRIDE_RULE, True, "R10")
        rows = self.write([], excluded=[both])
        assert rows[1:] == [["SYNTHETIC_MRN_7", "excluded: override file (rules: qa (R10))", "", "", "", "yes"]]

    def test_the_reason_texts_are_module_constants(self):
        assert report_mod.EXCLUDED_REASON == "excluded: {group} ({rule})"
        assert report_mod.EXCLUDED_OVERRIDE_REASON == "excluded: override file"
        assert report_mod.EXCLUDED_OVERRIDE_AND_RULE_REASON == "excluded: override file (rules: {group} ({rule}))"
        assert report_mod.EXCLUDED_IN_O3_REASON == "excluded patient already in O3"

    @pytest.mark.parametrize("lead", ["=", "+", "-", "@", "\t", "\r"])
    def test_a_cell_that_would_start_a_formula_gets_a_leading_apostrophe(self, lead):
        value = f"{lead}SYNTHETIC_MRN_8"
        skip = SkippedEntity(value, "details type conflict", "RTTreatedPlanDetailsXRT", "DimPlan", f"{lead}7")
        text = self.write_text([RefusedPatient(value, "refused")], [skip], [],
                               excluded=[ExcludedPatient(value, "5008", "qa", "R10", False)])
        # checked on the text: before Python 3.12 csv.writer leaves a field holding \r unquoted, which csv.reader
        # refuses; the escape is what matters here
        lines = text.split("\n")[1:4]
        assert [line.lstrip('"').startswith("'" + value) for line in lines] == [True, True, True]
        assert f"'{lead}7" in lines[1]
        assert "refused" in lines[0] and "excluded: qa (R10)" in lines[2]

    def test_ordinary_cells_are_unchanged(self):
        rows = self.write([RefusedPatient("SYNTHETIC_MRN_9", "refused")])
        assert rows[1] == ["SYNTHETIC_MRN_9", "refused", "", "", "", ""]

    def test_row_order_is_refused_skipped_no_longer_approved_excluded_already_in_o3(self):
        skip = SkippedEntity("SYNTHETIC_MRN_2", "details type conflict", "RTTreatedPlanDetailsXRT", "DimPlan", "7")
        patient = excluded(6, "qa", "R10", False)
        rows = self.write([RefusedPatient("SYNTHETIC_MRN_1", "refused")], [skip], [], excluded=[patient],
                          already_in_o3=[patient])
        assert [r[0] for r in rows[1:]] == ["SYNTHETIC_MRN_1", "SYNTHETIC_MRN_2", "SYNTHETIC_MRN_6",
                                            "SYNTHETIC_MRN_6"]
        assert [r[1] for r in rows[-2:]] == ["excluded: qa (R10)", "excluded patient already in O3"]
