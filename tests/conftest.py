import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

SOP_DIR = ROOT / "src" / "sops"


@pytest.fixture(scope="session")
def spark():
    from pyspark.sql import SparkSession

    s = (SparkSession.builder.master("local[2]").appName("mql-tests")
         .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "4")
         .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()


@pytest.fixture(scope="session")
def secom_pdf():
    from mql.landing import read_secom
    from mql.sample_data import make_secom_text

    return read_secom(*make_secom_text(n_runs=120))


@pytest.fixture(scope="session")
def bronze(spark, secom_pdf):
    from mql.transforms import landing_schema

    rows = [tuple(None if (isinstance(v, float) and v != v) else v for v in r)
            for r in secom_pdf.itertuples(index=False)]
    return spark.createDataFrame(rows, landing_schema())
