from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.window import Window

@dp.materialized_view(name="gold_quality_analysis")
def gold_quality_analysis():

    quality = dp.read("silver_quality_inspections")
    production = dp.read("silver_production")

    df = quality.join(
        production.select(
            "production_id",
            "product_id",
            "product_name",
            "product_category"
        ),
        on="production_id",
        how="left"
    )


    result = (
        df
        .groupBy(
            "product_id",
            "product_name",
            "product_category",
            "defect_type",
            "inspection_result"
        )
        .agg(
            F.sum("inspected_units").alias("total_inspected_units"),
            F.sum("defective_units").alias("total_defective_units"),
            F.sum("good_units").alias("total_good_units"),
            F.count("inspection_id").alias("total_inspections")
        )
        .withColumn(
            "defect_rate_percentage",
            F.when(
                F.col("total_inspected_units") > 0,
                F.round(
                    F.col("total_defective_units") /
                    F.col("total_inspected_units") * 100,
                    2
                )
            ).otherwise(0)
        )
    )


    return result
