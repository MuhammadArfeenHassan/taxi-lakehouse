import os
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(Path(__file__).resolve().parent))

# Tests use Parquet so they need no extra jars. Set LAKEHOUSE_TEST_FORMAT=delta to run
# the same tests on Delta Lake (downloads Delta's jars from Maven Central once).
TEST_FORMAT = os.environ.get("LAKEHOUSE_TEST_FORMAT", "parquet")


@pytest.fixture(scope="session")
def spark():
    os.environ.setdefault("SPARK_SHUFFLE_PARTITIONS", "4")
    os.environ.setdefault("SPARK_MASTER", "local[2]")
    from lakehouse.spark import get_spark

    s = get_spark(TEST_FORMAT, app_name="taxi-lakehouse-tests")
    yield s
    s.stop()


@pytest.fixture
def storage_factory(spark, tmp_path):
    from lakehouse.storage import Storage

    def make(name="lake"):
        return Storage(spark, str(tmp_path / name), mode="path", table_format=TEST_FORMAT)

    return make
