"""Turn the raw UCI SECOM files into time-ordered landing batches.

Real plants deliver data continuously. To simulate that, the 1,567 runs are
split into weekly CSV files that are released into the landing folder a few at a
time; Auto Loader then picks them up incrementally.
"""
from __future__ import annotations

import io
import re
from pathlib import Path

import pandas as pd

from mql.transforms import SENSOR_COLS

LABEL_RE = re.compile(r'^(-?1)\s+"?([^"]+?)"?$')


def read_secom(data_text: str, labels_text: str) -> pd.DataFrame:
    """Parse secom.data (590 space-separated values, 'NaN' for missing) and secom_labels.data."""
    sensors = pd.read_csv(io.StringIO(data_text), sep=r"\s+", header=None, names=SENSOR_COLS, na_values=["NaN"])
    # Each label line looks like: -1 "19/07/2008 11:55:00"
    rows = []
    for n, line in enumerate(labels_text.strip().splitlines(), 1):
        m = LABEL_RE.match(line.strip())
        if not m:
            raise ValueError(f"Unexpected label line {n}: {line!r}")
        rows.append((int(m.group(1)), m.group(2)))
    labels = pd.DataFrame(rows, columns=["pass_fail", "timestamp"])
    if len(sensors) != len(labels):
        raise ValueError(f"Row mismatch: {len(sensors)} sensor rows vs {len(labels)} label rows")
    run_id = pd.Series(range(1, len(labels) + 1), name="run_id")
    return pd.concat([run_id, labels[["timestamp", "pass_fail"]], sensors], axis=1)  # column order = landing_schema()


def split_into_batches(df: pd.DataFrame, freq: str = "W") -> list[tuple[str, pd.DataFrame]]:
    """Split runs into time-ordered batches, one per period (default: ISO week)."""
    ts = pd.to_datetime(df["timestamp"], format="%d/%m/%Y %H:%M:%S")
    periods = ts.dt.to_period(freq)
    batches = []
    for period, part in df.groupby(periods, sort=True):
        name = f"secom_{period.start_time:%Y%m%d}.csv"
        batches.append((name, part))
    return batches


def write_batches(df: pd.DataFrame, out_dir: str | Path, freq: str = "W") -> list[str]:
    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    names = []
    for name, part in split_into_batches(df, freq):
        part.to_csv(out / name, index=False)
        names.append(name)
    return names
