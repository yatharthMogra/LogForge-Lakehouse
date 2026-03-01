from pyspark.sql import Column
from pyspark.sql import functions as F


def country_from_ip(ip_col: Column) -> Column:
    return (
        F.when(ip_col.startswith("34."), F.lit("US"))
        .when(ip_col.startswith("18."), F.lit("US"))
        .when(ip_col.startswith("52."), F.lit("US"))
        .when(ip_col.startswith("91."), F.lit("EU"))
        .otherwise(F.lit("UNKNOWN"))
    )


def event_category(action_col: Column) -> Column:
    return (
        F.when(action_col.isin("login", "logout"), F.lit("authentication"))
        .when(action_col == "api_request", F.lit("api"))
        .otherwise(F.lit("session"))
    )


def risk_signal(action_col: Column, status_col: Column) -> Column:
    return F.when((action_col == "login") & (status_col == "failure"), F.lit("auth_failure")).otherwise(F.lit("normal"))
