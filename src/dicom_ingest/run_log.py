"""PHI-safe run logging and pydicom configuration for the DICOM ingest.

Logs and stdout carry only a per-run plan ordinal, counts, template group names, slot indexes, ROI numbers
and fixed reasons. Never pass an MRN, name, UID, path, ROI name or exception message to these helpers, and
never log with ``exc_info`` / ``logger.exception`` (the traceback quotes the message).
"""
from __future__ import annotations

import logging
import warnings
from enum import Enum

from pydicom import config as pydicom_config

from dicom_ingest.models import PlanStatus


def configure_pydicom() -> None:
    """Silence pydicom for the whole run.

    pydicom validates a tag's value on first access, long after ``dcmread`` returns, and its warning
    and log record quote the offending value. Call once at startup (vault note
    python/pydicom-validates-lazily-on-first-tag-access); it is process-global and never undone.
    """
    pydicom_config.settings.reading_validation_mode = pydicom_config.IGNORE
    # Above CRITICAL so child loggers cannot emit either.
    logging.getLogger("pydicom").setLevel(logging.CRITICAL + 1)
    warnings.filterwarnings("ignore", module="pydicom")


def exception_reason(exc: BaseException) -> str:
    """Reduce an exception to its class name; the message may hold PHI.

    Args:
        exc: The exception to describe.

    Returns:
        The exception's class name.
    """
    return type(exc).__name__


def format_plan_message(ordinal: int, outcome: str | Enum, reason: str) -> str:
    """Format ``plan #<n>: <outcome> (<reason>)``.

    Args:
        ordinal: Per-run plan ordinal.
        outcome: Outcome text or a ``PlanStatus``.
        reason: Fixed reason string; never a DICOM value or exception message.

    Returns:
        The formatted message.
    """
    outcome = outcome.value if isinstance(outcome, Enum) else outcome
    return f"plan #{ordinal}: {outcome} ({reason})"


def log_plan(logger: logging.Logger, ordinal: int, outcome: str | Enum, reason: str, level: int = logging.INFO) -> None:
    """Log one plan message at ``level``.

    Args:
        logger: Logger to write to.
        ordinal: Per-run plan ordinal.
        outcome: Outcome text or a ``PlanStatus``.
        reason: Fixed reason string; never a DICOM value or exception message.
        level: Logging level.
    """
    logger.log(level, "%s", format_plan_message(ordinal, outcome, reason))


def log_plan_exception(logger: logging.Logger, ordinal: int, exc: BaseException) -> None:
    """Log a refused plan whose reason is only the exception class name (no traceback).

    Args:
        logger: Logger to write to.
        ordinal: Per-run plan ordinal.
        exc: The exception that refused the plan.
    """
    log_plan(logger, ordinal, PlanStatus.REFUSED, exception_reason(exc), level=logging.ERROR)


def slot_ref(slot_index: int, roi_number: int | None = None) -> str:
    """Identify a structure slot by index and ROI number only (slot names can be ROI names).

    Args:
        slot_index: Index of the slot within the plan.
        roi_number: ROI number, when known.

    Returns:
        ``slot #<i>`` or ``slot #<i> (ROI <n>)``.
    """
    return f"slot #{slot_index}" if roi_number is None else f"slot #{slot_index} (ROI {roi_number})"


if __name__ == "__main__":
    pass
