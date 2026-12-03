"""O3 ``CumulativeDVH`` curve string, rendered from a ``DoseAccumulator``.

This is the O3 storage format, so it lives on the py_o3 side of the DVH core boundary and uses only the public
accumulator API (``empty`` and ``volume_at_dose_pct``).
"""
from __future__ import annotations

from dvh_core.accumulator import DoseAccumulator


def cumulative_dvh_string(acc: DoseAccumulator) -> str:
    """O3 cumulative DVH: ``dose,volume%`` pairs joined by ``;`` at 1 cGy steps from 0.

    Parameters
    ----------
    acc : DoseAccumulator
        Accumulator holding at least one sample.

    Returns
    -------
    str
        Volume is the percent of the accumulated volume with dose >= that dose, to 4 decimals. The list starts at
        100 and ends at the first pair that prints as 0.0000.

    Raises
    ------
    ValueError
        When the accumulator holds no samples.
    """
    if acc.empty:
        raise ValueError("no samples accumulated")
    pairs = []
    dose = 0
    while True:
        volume = f"{acc.volume_at_dose_pct(float(dose)):.4f}"
        pairs.append(f"{dose},{volume}")
        if float(volume) == 0.0:
            return ";".join(pairs)
        dose += 1


if __name__ == "__main__":
    pass
