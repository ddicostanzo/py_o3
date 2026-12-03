"""DVH core: RTDOSE grid reader, RTSTRUCT contour reader, DVH computation, dose histogram and metrics.

Depends only on the standard library, numpy and pydicom. It never logs, writes files or opens a connection; its
error and warning text is fixed and carries no ROI name, UID or patient value. This package is the planned
public API of the standalone ``rtdvh`` library (#55); ``__all__`` is pinned by a test.
"""
from dvh_core.accumulator import DoseAccumulator
from dvh_core.compute import DVHResult, DVHSkip, DVHWarning, SkipReason, WarningCode, compute_dvh
from dvh_core.constants import MAX_DOSE_CGY
from dvh_core.contours import ContourSet, read_contours
from dvh_core.dose_grid import DoseGrid, DoseGridResult, DosePolicy, read_dose_grid
from dvh_core.eclipse import EclipseStructure, ExportError, accumulator_from_curve, parse_eclipse_export
from dvh_core.metrics import Metric, MetricParseError, evaluate_metrics, parse_metric

__all__ = [
    "MAX_DOSE_CGY",
    "ContourSet",
    "DVHResult",
    "DVHSkip",
    "DVHWarning",
    "DoseAccumulator",
    "DoseGrid",
    "DoseGridResult",
    "DosePolicy",
    "EclipseStructure",
    "ExportError",
    "Metric",
    "MetricParseError",
    "SkipReason",
    "WarningCode",
    "accumulator_from_curve",
    "compute_dvh",
    "evaluate_metrics",
    "parse_eclipse_export",
    "parse_metric",
    "read_contours",
    "read_dose_grid",
]
