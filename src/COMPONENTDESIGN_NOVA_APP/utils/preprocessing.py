from typing import Union

import pandas as pd
import pyspark
from pyspark.sql import functions as F


def pyspark_multiply_column_by_alpha(
    df: pyspark.sql.DataFrame,
    column_name: str,
    alpha: Union[int, float]
) -> pyspark.sql.DataFrame:

    return (
        df
        .withColumn(
            column_name,
            F.col(column_name) * alpha
        )
    )

def pandas_multiply_column_by_alpha(
    df: pd.DataFrame,
    column_name: str,
    alpha: Union[int, float]
) -> pd.DataFrame:

    return (
        df
        .assign(**{
            column_name: lambda _df:
                _df[column_name] * alpha
        })
    )