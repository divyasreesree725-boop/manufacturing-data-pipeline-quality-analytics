from pyspark import pipelines as dp


from pyspark.sql import functions as F
from pyspark.sql.window import Window


@dp.materialized_view(name="gold_machine_performance")
def gold_machine_performance():


    production = dp.read("silver_production")


    machines = dp.read("silver_machines")


    df = production.join(
        machines,
        on="machine_id",
        how="left"
    )


    result = (
        df
        .groupBy(
            "machine_id",
            "machine_name",
            "factory_name",
            "production_line",
            "machine_type"
        )
        .agg(
            F.sum("units_produced").alias("total_units_produced"),
            F.sum("ideal_units").alias("total_ideal_units"),
            F.sum("run_minutes").alias("total_run_minutes"),
            F.sum("downtime_minutes").alias("total_downtime_minutes"),
            F.count("production_id").alias("total_production_runs")
        )
        .withColumn(
            "machine_performance_percentage",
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
