import logging

import pytest
from pyspark import SparkContext
from pyspark.sql import SparkSession

from COMPONENTDESIGN_NOVA_APP.common import prepare_spark_session


# Turn down spark logging to do the tests
def quiet_py4j():
    """ turn down spark logging for the test context """
    logger = logging.getLogger('py4j')
    logger.setLevel(logging.WARN)


@pytest.fixture(scope="session")
def spark() -> SparkSession:
    spark = prepare_spark_session()

    quiet_py4j()

    return spark


@pytest.fixture(scope="session")
def spark_context(spark: SparkSession) -> SparkContext:
    return spark.sparkContext