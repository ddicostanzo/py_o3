"""ingest-dicom writes the XRT Delivery Device as a value set (#270 D5, D8, D9; AC11, AC13, AC14).

The writer runs against a scripted fake connection that keeps the stored sets, so the statement order and the set
after the write are both checked. Every test that needs the value-table path takes the ``multi_value_storage``
fixture and builds its facts, writer and connection inside the test. All data is synthetic.
"""
import logging
import re

import pytest

from base import o3_standard_value
from dicom_ingest import coded_values
from dicom_ingest.coded_values import HISTORY_USER
from dicom_ingest.models import PlanFacts, PlanStatus
from dicom_ingest.o3_writer import O3Writer
from sql.data_model_to_sql.attribute_to_column import column_name_for
from sql.data_model_to_sql.foreign_keys import value_table_name

# The O3 codes of Delivery Device values, written out so the test does not rely on the resolver it checks.
LINAC = "O3_0220030_00001"
RING_LINAC = "O3_0220030_00002"
MR_LINAC = "O3_0220030_00003"
VALUE_TABLE = "RTTreatedPlanDetailsXRT_DeliveryDevice"
XRT_TABLE = "RTTreatedPlanDetailsXRT"
MRN = "FAKE_MRN_0001"
PLAN_UID = "FAKE_PLAN_UID"
PLAN_ID = 11
PATIENT_ID = 7


class ValueSetCursor:
    """Answers the plan lookups and the XRT statements from ``conn.xrt_ids`` and ``conn.sets``; applies the
    value-table writes to ``conn.sets`` so a later read sees them."""

    def __init__(self, conn):
        self.conn = conn
        self._rows = []
        self.rowcount = 1

    def execute(self, sql, *params):
        conn = self.conn
        conn.events.append(("execute", sql, params))
        for key, exc in conn.raise_on:
            if key in sql:
                raise exc
        self._rows = []
        head = " ".join(sql.split())
        if head.startswith("SELECT PatientId FROM Patient"):
            self._rows = [(PATIENT_ID,)]
        elif head.startswith("SELECT p.RTTreatedPlanId"):
            self._rows = [(PLAN_ID, PATIENT_ID)]
        elif head.startswith(f"SELECT {XRT_TABLE}Id FROM {XRT_TABLE} WITH (UPDLOCK, HOLDLOCK)"):
            self._rows = [(params[0],)] if params[0] in conn.xrt_ids else []
        elif head.startswith(f"SELECT {XRT_TABLE}Id FROM {XRT_TABLE} "):
            self._rows = [(i,) for i in conn.xrt_ids]
        elif head.startswith(f"SELECT DeliveryDeviceId FROM {VALUE_TABLE} "):
            self._rows = [(c,) for c in sorted(conn.sets.get(params[0], ()))]
        elif head.startswith(f"INSERT INTO {VALUE_TABLE} "):
            conn.sets.setdefault(params[0], set()).add(params[1])
        elif head.startswith(f"DELETE FROM {VALUE_TABLE} "):
            conn.sets[params[0]].discard(params[1])

    def fetchall(self):
        return list(self._rows)

    def fetchone(self):
        return self._rows[0] if self._rows else None


class ValueSetConnection:
    def __init__(self, xrt_ids=(31,), sets=None, raise_on=()):
        self.xrt_ids = list(xrt_ids)
        self.sets = {k: set(v) for k, v in (sets or {}).items()}
        self.raise_on = list(raise_on)
        self.events = []

    def cursor(self):
        return ValueSetCursor(self)

    def commit(self):
        self.events.append(("commit",))

    def rollback(self):
        self.events.append(("rollback",))

    def close(self):
        self.events.append(("close",))

    @property
    def statements(self):
        return [e for e in self.events if e[0] == "execute"]

    def kinds(self):
        return [e[0] for e in self.events if e[0] != "execute"]


def _facts(**kw):
    base = dict(plan_ordinal=1, patient_id=MRN, rtplan_uid=PLAN_UID, rtdose_uid=None, dose_pixel_spacing=None,
                patient_position=None, machine_name="FAKE_MACHINE", structure_set=None, dvh_status="skipped")
    base.update(kw)
    return PlanFacts(**base)


def _run(conn, machine_map=None, facts=None):
    """One ``write_plan`` on ``conn``; the machine ``FAKE_MACHINE`` maps to Linac unless ``machine_map`` says so."""
    writer = O3Writer(lambda: conn, "FAKE_TEMPLATE",
                      {"FAKE_MACHINE": "Linac"} if machine_map is None else machine_map)
    return writer.write_plan(facts or _facts(), [])


def _xrt_statements(conn):
    """The statements that touch the XRT table or its value table, in order, as (verb, text, params)."""
    return [(" ".join(e[1].split()).split()[0], " ".join(e[1].split()), e[2]) for e in conn.statements
            if XRT_TABLE in e[1]]


def _verbs(conn):
    return [v for v, _, _ in _xrt_statements(conn)]


def _is_lock(text):
    return text.startswith(f"SELECT {XRT_TABLE}Id FROM {XRT_TABLE} WITH (UPDLOCK, HOLDLOCK)")


def _is_set_read(text):
    return text.startswith(f"SELECT DeliveryDeviceId FROM {VALUE_TABLE} ")


def _value_writes(conn):
    return [(v, t, p) for v, t, p in _xrt_statements(conn) if v != "SELECT"]


class TestNames:
    def test_value_table_and_column_come_from_the_ddl_rules(self):
        column = column_name_for(coded_values.DELIVERY_DEVICE_ATTRIBUTE, True)
        assert column == "DeliveryDeviceId"
        assert column == coded_values.DELIVERY_DEVICE_COLUMN
        assert coded_values.DELIVERY_DEVICE_VALUE_TABLE == value_table_name(XRT_TABLE, column) == VALUE_TABLE


class TestReplaceSet:
    def test_empty_set_gets_the_code_inserted(self, multi_value_storage):
        conn = ValueSetConnection(sets={})
        outcome = _run(conn)
        assert outcome.status is PlanStatus.PARTIAL  # no structure set, nothing else
        assert conn.sets == {31: {LINAC}}
        assert _verbs(conn) == ["SELECT", "SELECT", "SELECT", "INSERT"]
        _, _, params = _value_writes(conn)[0]
        assert params == (31, LINAC, HISTORY_USER)
        assert conn.kinds() == ["commit", "close"]

    def test_equal_set_is_untouched(self, multi_value_storage):
        conn = ValueSetConnection(sets={31: {LINAC}})
        _run(conn)
        assert _value_writes(conn) == []  # no statement writes the set
        assert _verbs(conn) == ["SELECT", "SELECT", "SELECT"]
        assert conn.sets == {31: {LINAC}}

    def test_other_code_is_replaced_insert_then_stamp_then_delete(self, multi_value_storage):
        conn = ValueSetConnection(sets={31: {RING_LINAC}})
        _run(conn)
        assert conn.sets == {31: {LINAC}}
        assert _verbs(conn) == ["SELECT", "SELECT", "SELECT", "INSERT", "UPDATE", "DELETE"]
        writes = _value_writes(conn)
        assert writes[0][2] == (31, LINAC, HISTORY_USER)
        stamp, delete = writes[1], writes[2]
        assert stamp[1].startswith(f"UPDATE {VALUE_TABLE} SET HistoryUser = ?")
        assert stamp[2] == (HISTORY_USER, 31, RING_LINAC)
        assert delete[2] == (31, RING_LINAC)

    def test_set_holding_the_code_and_another_only_removes_the_other(self, multi_value_storage):
        conn = ValueSetConnection(sets={31: {LINAC, RING_LINAC}})
        _run(conn)
        assert conn.sets == {31: {LINAC}}
        assert _verbs(conn) == ["SELECT", "SELECT", "SELECT", "UPDATE", "DELETE"]

    def test_each_removed_code_is_stamped_right_before_its_delete(self, multi_value_storage):
        conn = ValueSetConnection(sets={31: {RING_LINAC, MR_LINAC}})
        _run(conn)
        assert conn.sets == {31: {LINAC}}
        assert _verbs(conn) == ["SELECT", "SELECT", "SELECT", "INSERT", "UPDATE", "DELETE", "UPDATE", "DELETE"]
        writes = _value_writes(conn)
        for stamp, delete in ((writes[1], writes[2]), (writes[3], writes[4])):
            assert stamp[2][1:] == delete[2]  # the same (xrt id, code)
        assert {writes[2][2][1], writes[4][2][1]} == {RING_LINAC, MR_LINAC}

    def test_every_xrt_row_of_the_plan_is_replaced(self, multi_value_storage):
        conn = ValueSetConnection(xrt_ids=(31, 32), sets={31: {RING_LINAC}, 32: {LINAC}})
        _run(conn)
        assert conn.sets == {31: {LINAC}, 32: {LINAC}}
        # row 32 was equal: untouched (the stamp binds the user first, then the row id)
        assert [(v, p[1] if v == "UPDATE" else p[0]) for v, _, p in _value_writes(conn)] == [
            ("INSERT", 31), ("UPDATE", 31), ("DELETE", 31)]

    def test_two_rows_each_get_their_own_set_read(self, multi_value_storage):
        conn = ValueSetConnection(xrt_ids=(31, 32), sets={})
        _run(conn)
        reads = [p for _, t, p in _xrt_statements(conn) if _is_set_read(t)]
        assert reads == [(31,), (32,)]
        assert conn.sets == {31: {LINAC}, 32: {LINAC}}

    def test_old_update_is_not_used(self, multi_value_storage):
        conn = ValueSetConnection(sets={31: {RING_LINAC}})
        _run(conn)
        assert not [t for _, t, _ in _xrt_statements(conn) if re.search(rf"UPDATE\s+{XRT_TABLE}\b", t)]
        assert not [t for _, t, _ in _xrt_statements(conn) if re.search(rf"UPDATE\s+{XRT_TABLE}\b.*DeliveryDeviceId", t)]


class TestLockAndTransaction:
    @pytest.mark.parametrize("sets,xrt_ids", [({}, (31,)), ({31: {LINAC}}, (31,)), ({31: {RING_LINAC}}, (31, 32))])
    def test_a_lock_select_precedes_every_set_read(self, multi_value_storage, sets, xrt_ids):
        conn = ValueSetConnection(xrt_ids=xrt_ids, sets=sets)
        _run(conn)
        statements = [t for _, t, _ in _xrt_statements(conn)]
        locks = [i for i, t in enumerate(statements) if _is_lock(t)]
        reads = [i for i, t in enumerate(statements) if _is_set_read(t)]
        assert len(reads) == len(xrt_ids) == len(locks)
        # each row is locked by its identity just before its own set is read
        for lock, read in zip(locks, reads, strict=True):
            assert lock == read - 1
            assert statements[lock].endswith(f"WHERE {XRT_TABLE}Id = ?")
        params = [p for _, t, p in _xrt_statements(conn)]
        assert [params[i] for i in locks] == [params[i] for i in reads] == [(i,) for i in xrt_ids]

    def test_no_range_lock_is_taken_on_the_plan_column(self, multi_value_storage):
        conn = ValueSetConnection(xrt_ids=(31, 32), sets={})
        _run(conn)
        for _, text, _ in _xrt_statements(conn):
            if "HOLDLOCK" in text:
                assert "RTTreatedPlanId" not in text

    def test_lock_and_writes_run_in_the_plans_transaction(self, multi_value_storage):
        conn = ValueSetConnection(sets={31: {RING_LINAC}})
        _run(conn)
        assert conn.events[-2:] == [("commit",), ("close",)]
        assert [e[0] for e in conn.events].count("commit") == 1
        assert ("rollback",) not in conn.events

    def test_a_failed_write_rolls_the_plan_back_and_refuses_by_class_name(self, multi_value_storage, caplog):
        caplog.set_level(logging.DEBUG)
        boom = RuntimeError("FAKE_SECRET_EXCEPTION_TEXT")
        conn = ValueSetConnection(sets={31: {RING_LINAC}}, raise_on=[(f"DELETE FROM {VALUE_TABLE}", boom)])
        outcome = _run(conn)
        assert outcome.status is PlanStatus.REFUSED
        assert outcome.reasons == ["RuntimeError"]
        assert conn.kinds() == ["rollback", "close"]
        assert "FAKE_SECRET_EXCEPTION_TEXT" not in caplog.text

    def test_statements_bind_the_codes_as_parameters(self, multi_value_storage):
        conn = ValueSetConnection(sets={31: {RING_LINAC}})
        _run(conn)
        for _, text, _ in _xrt_statements(conn):
            assert LINAC not in text and RING_LINAC not in text and HISTORY_USER not in text


class TestSkips:
    def test_no_xrt_row_warns_and_writes_nothing(self, multi_value_storage, caplog):
        caplog.set_level(logging.DEBUG)
        conn = ValueSetConnection(xrt_ids=(), sets={})
        outcome = _run(conn)
        assert outcome.status is PlanStatus.PARTIAL
        assert any("no EBRT row for plan, skipped" in r.getMessage() for r in caplog.records)
        assert _verbs(conn) == ["SELECT"] and _xrt_statements(conn)[0][1].endswith("WHERE RTTreatedPlanId = ?")
        assert conn.kinds() == ["commit", "close"]

    def test_machine_not_in_map_warns_and_touches_neither_table(self, multi_value_storage, caplog):
        caplog.set_level(logging.DEBUG)
        conn = ValueSetConnection(sets={31: {RING_LINAC}})
        _run(conn, machine_map={"OTHER_MACHINE": "Linac"})
        assert any("machine not in delivery device map, EBRT row skipped" in r.getMessage() for r in caplog.records)
        assert _xrt_statements(conn) == []
        assert conn.sets == {31: {RING_LINAC}}

    def test_unknown_machine_name_none_skips_too(self, multi_value_storage):
        conn = ValueSetConnection(sets={})
        _run(conn, facts=_facts(machine_name=None))
        assert _xrt_statements(conn) == []

    def test_log_lines_carry_no_code_or_identifier(self, multi_value_storage, caplog):
        caplog.set_level(logging.DEBUG)
        conn = ValueSetConnection(xrt_ids=(), sets={})
        _run(conn)
        _run(ValueSetConnection(sets={31: {RING_LINAC}}), machine_map={})
        for needle in (LINAC, RING_LINAC, MRN, PLAN_UID):
            assert needle not in caplog.text


class TestSwitch:
    def test_switch_off_keeps_the_single_update(self):
        assert o3_standard_value._MULTI_VALUE_STORAGE is False
        conn = ValueSetConnection(sets={})
        _run(conn)
        texts = [t for _, t, _ in _xrt_statements(conn)]
        assert texts == [f"UPDATE {XRT_TABLE} SET DeliveryDeviceId = ?, HistoryUser = ? WHERE RTTreatedPlanId = ?"]
        assert _xrt_statements(conn)[0][2] == (LINAC, HISTORY_USER, PLAN_ID)

    def test_the_switch_is_read_per_write_not_cached(self, multi_value_storage, monkeypatch):
        on = ValueSetConnection(sets={})
        _run(on)
        assert [v for v, _, _ in _xrt_statements(on)] == ["SELECT", "SELECT", "SELECT", "INSERT"]
        monkeypatch.setattr(o3_standard_value, "_MULTI_VALUE_STORAGE", False)
        off = ValueSetConnection(sets={})
        _run(off)
        assert [v for v, _, _ in _xrt_statements(off)] == ["UPDATE"]
        monkeypatch.setattr(o3_standard_value, "_MULTI_VALUE_STORAGE", True)
        again = ValueSetConnection(sets={})
        _run(again)
        assert [v for v, _, _ in _xrt_statements(again)] == ["SELECT", "SELECT", "SELECT", "INSERT"]

    def test_the_delivery_device_attribute_is_multi_coded_with_the_switch_on(self, multi_value_storage):
        assert coded_values.delivery_device_is_multi() is True

    def test_the_delivery_device_attribute_is_not_multi_coded_with_the_switch_off(self):
        assert coded_values.delivery_device_is_multi() is False
