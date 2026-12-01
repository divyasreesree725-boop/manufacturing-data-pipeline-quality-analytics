from pyspark import pipelines as dp


from pyspark.sql import functions as F
from pyspark.sql.window import Window


@dp.materialized_view(name="gold_downtime_analysis")
def gold_downtime_analysis():


    downtime = dp.read("silver_machine_downtime")


    machines = dp.read("silver_machines")


    df = downtime.join(
        machines.select(
            "machine_id",
            "machine_name",
            "factory_name",
            "production_line"
        ),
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
            "downtime_reason",
            "maintenance_required"
        )
        .agg(
            F.sum("downtime_minutes").alias("total_downtime_minutes"),
            F.count("downtime_id").alias("total_downtime_events")
        )
    )
    return result
