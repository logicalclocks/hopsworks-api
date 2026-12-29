"""The same custom transformations as Python, Pandas and Arrow UDFs.

The functions of a mode end in its name.
Hopsworks stores the source of each with this module's imports, so the module imports only what they use.
"""

import math

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
from hopsworks import udf


# region On-demand: `budget` comes with the request


@udf(float, drop=["budget"], mode="python")
def budget_share_python(amount, budget):
    return amount / budget


@udf(float, drop=["budget"], mode="pandas")
def budget_share_pandas(amount, budget):
    return amount / budget


@udf(float, drop=["budget"], mode="arrow")
def budget_share_arrow(amount, budget):
    return pc.divide(amount, pc.cast(budget, pa.float64()))


# endregion

# region Arithmetic on two features


@udf(float, mode="python")
def ratio_python(amount, balance):
    return amount / (balance + 1.0)


@udf(float, mode="pandas")
def ratio_pandas(amount, balance):
    return amount / (balance + 1.0)


@udf(float, mode="arrow")
def ratio_arrow(amount, balance):
    return pc.divide(amount, pc.add(balance, 1.0))


# endregion

# region Mathematical function


@udf(float, mode="python")
def log_amount_python(amount):
    return math.log1p(amount)


@udf(float, mode="pandas")
def log_amount_pandas(amount):
    return np.log1p(amount)


@udf(float, mode="arrow")
def log_amount_arrow(amount):
    return pc.log1p(amount)


# endregion

# region Condition


@udf(str, mode="python")
def bucket_python(amount):
    return "low" if amount < 10.0 else "medium" if amount < 100.0 else "high"


@udf(str, mode="pandas")
def bucket_pandas(amount):
    return pd.Series(
        np.select([amount < 10.0, amount < 100.0], ["low", "medium"], "high"),
        index=amount.index,
    )


@udf(str, mode="arrow")
def bucket_arrow(amount):
    return pc.if_else(
        pc.less(amount, 10.0),
        "low",
        pc.if_else(pc.less(amount, 100.0), "medium", "high"),
    )


# endregion

# region String


@udf(str, mode="python")
def country_code_python(country):
    return country.strip().upper()


@udf(str, mode="pandas")
def country_code_pandas(country):
    return country.str.strip().str.upper()


@udf(str, mode="arrow")
def country_code_arrow(country):
    return pc.utf8_upper(pc.utf8_trim_whitespace(country))


# endregion

# region Timestamp


@udf(int, mode="python")
def hour_python(purchased_at):
    return purchased_at.hour


@udf(int, mode="pandas")
def hour_pandas(purchased_at):
    return purchased_at.dt.hour


@udf(int, mode="arrow")
def hour_arrow(purchased_at):
    return pc.hour(purchased_at)


# endregion

# region Step of a chain


@udf(float, mode="python")
def step_python(value):
    return value * 0.5 + 1.0


@udf(float, mode="pandas")
def step_pandas(value):
    return value * 0.5 + 1.0


@udf(float, mode="arrow")
def step_arrow(value):
    return pc.add(pc.multiply(value, 0.5), 1.0)


# endregion

ON_DEMAND = {
    "python": budget_share_python,
    "pandas": budget_share_pandas,
    "arrow": budget_share_arrow,
}


def custom_transformations(mode):
    """The model-dependent transformations of a mode, whose outputs have the same names in each."""
    return {
        "python": [
            ratio_python("amount", "balance").alias("ratio"),
            log_amount_python("amount").alias("log_amount"),
            bucket_python("amount").alias("bucket"),
            country_code_python("country").alias("country_code"),
            hour_python("purchased_at").alias("hour"),
        ],
        "pandas": [
            ratio_pandas("amount", "balance").alias("ratio"),
            log_amount_pandas("amount").alias("log_amount"),
            bucket_pandas("amount").alias("bucket"),
            country_code_pandas("country").alias("country_code"),
            hour_pandas("purchased_at").alias("hour"),
        ],
        "arrow": [
            ratio_arrow("amount", "balance").alias("ratio"),
            log_amount_arrow("amount").alias("log_amount"),
            bucket_arrow("amount").alias("bucket"),
            country_code_arrow("country").alias("country_code"),
            hour_arrow("purchased_at").alias("hour"),
        ],
    }[mode]


CHAIN_LENGTHS = (1, 3, 5)


def chain_transformations(mode, length):
    """A chain of `length` steps of a mode: the first step reads `amount`, each other step the output of the one before."""
    step = {"python": step_python, "pandas": step_pandas, "arrow": step_arrow}[mode]
    inputs = ["amount", *(f"step_{i}" for i in range(1, length))]
    return [step(name).alias(f"step_{i}") for i, name in enumerate(inputs, 1)]
