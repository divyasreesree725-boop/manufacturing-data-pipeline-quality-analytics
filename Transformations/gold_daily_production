from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.window import Window

@dp.materialized_view(name="gold_daily_production")
def gold_daily_production():

    production = dp.read("silver_production")

    machines = dp.read("silver_machines")


    df = production.join(
        machines.select(
            "machine_id",
            "factory_id",
            "factory_name"
        ),
        on="machine_id",
        how="left"
    )


    result = (
        df
        .groupBy(
            "production_date",
            "factory_id",
            "factory_name",
            "product_id",
            "product_name",
            "product_category"
        )
        .agg(
            F.sum("units_produced").alias("total_units_produced"),
            F.sum("ideal_units").alias("total_ideal_units"),
            F.sum("run_minutes").alias("total_run_minutes"),
            F.sum("downtime_minutes").alias("total_downtime_minutes"),
            F.sum("planned_minutes").alias("total_planned_minutes"),
            F.count("production_id").alias("total_production_runs")
        )
        .withColumn(
            "output_vs_ideal_percentage",
            F.when(
                F.col("total_ideal_units") > 0,
                F.round(
                    F.col("total_units_produced") /
                    F.col("total_ideal_units") * 100,
                    2
                )
            ).otherwise(0)
        )
    )


    return result
