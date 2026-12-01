from mql.landing import read_secom, split_into_batches, write_batches
from mql.sample_data import make_secom_text
from mql.transforms import SENSOR_COLS


def test_read_secom_shapes_and_types():
    df = read_secom(*make_secom_text(n_runs=30))
    assert list(df.columns[:3]) == ["run_id", "timestamp", "pass_fail"]
    assert df.shape == (30, 3 + len(SENSOR_COLS))
    assert set(df["pass_fail"]) <= {-1, 1}
    assert df["timestamp"].iloc[0] == "19/07/2008 11:55:00"
    assert df[SENSOR_COLS].isna().any().any()  # NaN parsed as missing


def test_batches_are_time_ordered_and_complete(tmp_path):
    df = read_secom(*make_secom_text(n_runs=60))
    batches = split_into_batches(df)
    assert sum(len(b) for _, b in batches) == 60
    names = [n for n, _ in batches]
    assert names == sorted(names)
    written = write_batches(df, tmp_path)
    assert len(list(tmp_path.glob("*.csv"))) == len(written)
