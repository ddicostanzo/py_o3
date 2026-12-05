"""Expected metric values of the synthetic Eclipse export fixture (tests/fixtures/SYNTHETIC_eclipse_dvh_export.txt).

Moved from the retired tests/dvh_core/test_eclipse_parser.py (#55). Hand-derived from the piecewise-linear curves in the
fixture, not from the code under test.
"""

# SYNTHETIC_PTV: 100 cm3; cGy; 100% to 4900, 50% at 5000, 0% at 5100.
PTV = {
    "D95%[cGy]": 4910.0,
    "D50%[cGy]": 5000.0,
    "D5%[cGy]": 5090.0,
    "V4950cGy[%]": 75.0,
    "V5050cGy[%]": 25.0,
    "V5000cGy[cc]": 50.0,
    "DMean[cGy]": 5000.0,
    "DMedian[cGy]": 5000.0,
    "D100%[cGy]": 4900.0,
}

# SYNTHETIC_OAR: 40 cm3; Gy columns; 100% to 1000 cGy, 60% at 1500, 10% at 3000, 0% at 4000 (asymmetric on purpose).
OAR = {
    "D95%[cGy]": 1062.5,
    "D50%[cGy]": 1800.0,
    "D5%[cGy]": 3500.0,
    "V2000cGy[%]": 130 / 3,
    "V3500cGy[%]": 5.0,
    "V2000cGy[cc]": 52 / 3,
    "D10cc[cGy]": 2550.0,
    "D50cc[cGy]": None,  # 50 cc is above the 40 cc structure
    "DMean[cGy]": 1975.0,
    "DMedian[cGy]": 1800.0,
}
