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
    """Reduce an exception to its class name; the message may hold PHI."""
    return type(exc).__name__


def format_plan_message(ordinal: int, outcome: str | Enum, reason: str) -> str:
    """Format ``plan #<n>: <outcome> (<reason>)``."""
    outcome = outcome.value if isinstance(outcome, Enum) else outcome
    return f"plan #{ordinal}: {outcome} ({reason})"


def log_plan(logger: logging.Logger, ordinal: int, outcome: str | Enum, reason: str, level: int = logging.INFO) -> None:
    """Log one plan message at ``level``."""
    logger.log(level, "%s", format_plan_message(ordinal, outcome, reason))


def log_plan_exception(logger: logging.Logger, ordinal: int, exc: BaseException) -> None:
    """Log a refused plan whose reason is only the exception class name (no traceback)."""
    log_plan(logger, ordinal, "refused", exception_reason(exc), level=logging.ERROR)


def slot_ref(slot_index: int, roi_number: int | None = None) -> str:
    """Identify a structure slot by index and ROI number only (slot names can be ROI names)."""
    return f"slot #{slot_index}" if roi_number is None else f"slot #{slot_index} (ROI {roi_number})"


if __name__ == "__main__":
    pass
