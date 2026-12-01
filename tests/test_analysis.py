import numpy as np

from mql.analysis import benjamini_hochberg, rank_sensors
from mql.sample_data import INFORMATIVE_SENSOR
from mql.transforms import SENSOR_COLS


def test_bh_monotone_and_bounded():
    q = benjamini_hochberg(np.array([0.01, 0.04, 0.03, 0.5]))
    assert np.all((q >= 0) & (q <= 1))
    assert q[0] <= q[2] <= q[1] <= q[3]


def test_rank_sensors_finds_planted_sensor(secom_pdf):
    ranking, summary = rank_sensors(secom_pdf[SENSOR_COLS], secom_pdf["pass_fail"] == 1, top_n=10,
                                    n_estimators=60, n_repeats=2)
    assert ranking.iloc[0]["sensor_id"] == f"sensor_{INFORMATIVE_SENSOR:03d}"
    assert summary["cv_roc_auc"] > 0.8
    assert "sensor_005" not in set(ranking["sensor_id"])  # constant sensor excluded
