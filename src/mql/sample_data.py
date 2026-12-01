"""Synthetic SECOM-shaped data for tests and offline demos.

Shape and formats match the real files exactly; values are random. Sensor 059 is
deliberately shifted on failing runs so tests can check that analysis finds it.
"""
from __future__ import annotations

from datetime import datetime, timedelta

import numpy as np

from mql.transforms import N_SENSORS

INFORMATIVE_SENSOR = 59
CONSTANT_SENSOR = 5


def make_secom_text(n_runs: int = 120, fail_rate: float = 0.1, seed: int = 7) -> tuple[str, str]:
    rng = np.random.default_rng(seed)
    fails = rng.random(n_runs) < fail_rate
    fails[:3] = [False, True, False]  # guarantee both classes
    values = rng.normal(100, 5, size=(n_runs, N_SENSORS))
    values[:, CONSTANT_SENSOR] = 1.0
    values[fails, INFORMATIVE_SENSOR] += 25
    mask = rng.random(values.shape) < 0.04
    values[mask] = np.nan
    data_lines = [" ".join("NaN" if np.isnan(v) else f"{v:.4f}" for v in row) for row in values]
    start = datetime(2008, 7, 19, 11, 55)
    label_lines = [
        f'{1 if f else -1} "{(start + timedelta(hours=7 * i)):%d/%m/%Y %H:%M:%S}"' for i, f in enumerate(fails)
    ]
    return "\n".join(data_lines) + "\n", "\n".join(label_lines) + "\n"
