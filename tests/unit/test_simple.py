import chispa
import pandas as pd
from pyspark.sql import SparkSession
from COMPONENTDESIGN_NOVA_APP.utils.preprocessing import (
    pandas_multiply_column_by_alpha, pyspark_multiply_column_by_alpha)


def test_simple_function(spark: SparkSession) -> None:

    assert 1 == 1


def test_pyspark_multiply_column_by_alpha(
    spark: SparkSession
) -> None:
    df_input = spark.createDataFrame([
        (2, 20),
        (1, 10),
        (3, 30),
        (4, 40)
    ], ["col1", "col2"])

    df_output = pyspark_multiply_column_by_alpha(
        df=df_input,
        column_name="col1",
        alpha=2
    )

    df_expected = spark.createDataFrame([
        (4, 20),
        (2, 10),
        (6, 30),
        (8, 40)
    ], ["col1", "col2"])

    chispa.assert_df_equality(df_output, df_expected)


def test_pandas_multiply_column_by_alpha() -> None:
    df_input = pd.DataFrame([
        (2, 20),
        (1, 10),
        (3, 30),
        (4, 40)
    ], columns=["col1", "col2"])

    df_output = pandas_multiply_column_by_alpha(
        df=df_input,
        column_name="col2",
        alpha=2
    )

    df_expected = pd.DataFrame([
        (2, 40),
        (1, 20),
        (3, 60),
        (4, 80)
    ], columns=["col1", "col2"])

    pd.testing.assert_frame_equal(
        df_output,
        df_expected
    )