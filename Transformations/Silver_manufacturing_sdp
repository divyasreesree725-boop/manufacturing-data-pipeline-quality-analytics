from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.window import Window

def clean_text(df, columns):
    for column_name in columns:
        df = df.withColumn(
            column_name,
            F.trim(F.col(column_name))
        )
    return df

def add_validation(df, rules):
    rejection_reasons = [
        F.when(
            ~condition,
            F.lit(reason)
        )
        for condition, reason in rules
    ]
    df = (
        df
        .withColumn(
            "validation_reason",
            F.concat_ws("; ", *rejection_reasons)
        )
        .withColumn(
            "record_status",
            F.when(
                F.col("validation_reason") == "",
                F.lit("VALID")
            ).otherwise(F.lit("REJECTED"))
        )
    )
    return df
def add_duplicate_rule(df, key_column):
    duplicate_window = (
        Window
        .partitionBy(key_column)
    )
    return df.withColumn(
        "duplicate_count",
        F.count("*").over(duplicate_window)
    )
def add_rejection_metadata(df):
    return (
        df
        .withColumn(
            "rejected_timestamp",
            F.current_timestamp()
        )
    )

# 7.3.1 Machines Silver

@dp.materialized_view(name="silver_machines_validated")
def silver_machines_validated():
    df = dp.read("bronze_machines")
    df = clean_text(
        df,
        [
            "machine_id",
            "machine_name",
            "factory_id",
            "factory_name",
            "production_line",
            "machine_type",
            "machine_status"
        ]
    )
    df = (
        df
        .withColumn(
            "machine_name",
            F.initcap("machine_name")
        )
        .withColumn(
            "factory_name",
            F.initcap("factory_name")
        )
        .withColumn(
            "installation_date",
            F.to_date("installation_date", "yyyy-MM-dd")
        )
        .withColumn(
            "ideal_units_per_hour",
            F.col("ideal_units_per_hour").cast("double")
        )
    )

    df = add_duplicate_rule(df, "machine_id")
    rules = [
        (
            F.col("machine_id").isNotNull() &
            (F.col("machine_id") != ""),
            "MISSING_MACHINE_ID"
        ),
        (
            F.col("machine_name").isNotNull() &
            (F.col("machine_name") != ""),
            "MISSING_MACHINE_NAME"
        ),
        (
            F.col("factory_id").isNotNull() &
            (F.col("factory_id") != ""),
            "MISSING_FACTORY_ID"
        ),
        (
            F.col("installation_date").isNotNull(),
            "INVALID_INSTALLATION_DATE"
        ),
        (
            F.col("ideal_units_per_hour").isNotNull() &
            (F.col("ideal_units_per_hour") >= 0),
            "INVALID_IDEAL_CAPACITY"
        ),
        (
            F.col("duplicate_count") == 1,
            "DUPLICATE_MACHINE_ID"
        )
    ]
    return add_validation(df, rules)

@dp.materialized_view(name="silver_machines")
def silver_machines():
    return (
        dp.read("silver_machines_validated")
        .filter(F.col("record_status") == "VALID")
        .drop(
            "record_status",
            "validation_reason",
            "duplicate_count"
        )
    )

@dp.materialized_view(name="silver_machines_rejected")
def silver_machines_rejected():
    df = (
        dp.read("silver_machines_validated")
        .filter(F.col("record_status") == "REJECTED")
    )
    return add_rejection_metadata(df)

# 7.3.2 Production Silver

@dp.materialized_view(name="silver_production_validated")
def silver_production_validated():
    df = dp.read("bronze_production")
    df = clean_text(
        df,
        [
            "production_id",
            "machine_id",
            "product_id",
            "product_name",
            "product_category",
            "shift_name",
            "operator_id"
        ]
    )
    df = (
        df
        .withColumn("product_name", F.initcap("product_name"))
        .withColumn("product_category", F.initcap("product_category"))
        .withColumn("shift_name", F.upper("shift_name"))
        .withColumn(
            "production_date",
            F.to_date("production_date", "yyyy-MM-dd")
        )
        .withColumn(
            "planned_minutes",
            F.col("planned_minutes").cast("double")
        )
        .withColumn(
            "downtime_minutes",
            F.col("downtime_minutes").cast("double")
        )
        .withColumn(
            "run_minutes",
            F.col("run_minutes").cast("double")
        )
        .withColumn(
            "ideal_units",
            F.col("ideal_units").cast("long")
        )
        .withColumn(
            "units_produced",
            F.col("units_produced").cast("long")
        )
        .withColumn(
            "production_start",
            F.to_timestamp(
                "production_start",
                "yyyy-MM-dd HH:mm:ss"
            )
        )
        .withColumn(
            "production_end",
            F.to_timestamp(
                "production_end",
                "yyyy-MM-dd HH:mm:ss"
            )
        )
    )
    df = add_duplicate_rule(df, "production_id")
    rules = [
        (
            F.col("production_id").isNotNull() &
            (F.col("production_id") != ""),
            "MISSING_PRODUCTION_ID"
        ),
        (
            F.col("machine_id").isNotNull() &
            (F.col("machine_id") != ""),
            "MISSING_MACHINE_ID"
        ),
        (
            F.col("production_date").isNotNull(),
            "INVALID_PRODUCTION_DATE"
        ),
        (
            F.col("units_produced").isNotNull() &
            (F.col("units_produced") >= 0),
            "INVALID_UNITS_PRODUCED"
        ),
        (
            F.col("ideal_units").isNotNull() &
            (F.col("ideal_units") >= 0),
            "INVALID_IDEAL_UNITS"
        ),
        (
            F.col("planned_minutes").isNotNull() &
            (F.col("planned_minutes") >= 0) &
            F.col("run_minutes").isNotNull() &
            (F.col("run_minutes") >= 0) &
            F.col("downtime_minutes").isNotNull() &
            (F.col("downtime_minutes") >= 0),
            "INVALID_PRODUCTION_MINUTES"
        ),
        (
            F.col("production_start").isNotNull() &
            F.col("production_end").isNotNull(),
            "INVALID_PRODUCTION_TIMESTAMP"
        ),
        (
            F.col("production_end") > F.col("production_start"),
            "INVALID_PRODUCTION_DURATION"
        ),
        (
            F.col("duplicate_count") == 1,
            "DUPLICATE_PRODUCTION_ID"
        )
    ]
    return add_validation(df, rules)




@dp.materialized_view(name="silver_production")
def silver_production():
    return (
        dp.read("silver_production_validated")
        .filter(F.col("record_status") == "VALID")
        .drop(
            "record_status",
            "validation_reason",
            "duplicate_count"
        )
    )

@dp.materialized_view(name="silver_production_rejected")
def silver_production_rejected():
    df = (
        dp.read("silver_production_validated")
        .filter(F.col("record_status") == "REJECTED")
    )
    return add_rejection_metadata(df)

# 7.3.3 Quality Inspection Silver

@dp.materialized_view(name="silver_quality_inspections_validated")
def silver_quality_inspections_validated():
    df = dp.read("bronze_quality_inspections")
    df = clean_text(
        df,
        [
            "inspection_id",
            "production_id",
            "defect_type",
            "inspector_id",
            "inspection_result"
        ]
    )

    df = (
        df
        .withColumn("defect_type", F.initcap("defect_type"))
        .withColumn(
            "inspection_date",
            F.to_date("inspection_date", "yyyy-MM-dd")
        )
        .withColumn(
            "inspected_units",
            F.col("inspected_units").cast("long")
        )
        .withColumn(
            "defective_units",
            F.col("defective_units").cast("long")
        )
        .withColumn(
            "good_units",
            F.col("good_units").cast("long")
        )
    )

    df = add_duplicate_rule(df, "inspection_id")
    rules = [
        (
            F.col("inspection_id").isNotNull() &
            (F.col("inspection_id") != ""),
            "MISSING_INSPECTION_ID"
        ),
        (
            F.col("production_id").isNotNull() &
            (F.col("production_id") != ""),
            "MISSING_PRODUCTION_ID"
        ),
        (
            F.col("inspection_date").isNotNull(),
            "INVALID_INSPECTION_DATE"
        ),
        (
            F.col("inspected_units").isNotNull() &
            (F.col("inspected_units") > 0),
            "INVALID_INSPECTED_UNITS"
        ),
        (
            F.col("defective_units").isNotNull() &
            (F.col("defective_units") >= 0) &
            F.col("good_units").isNotNull() &
            (F.col("good_units") >= 0),
            "INVALID_QUALITY_UNITS"
        ),
        (
            F.col("defective_units") <= F.col("inspected_units"),
            "DEFECTIVE_UNITS_EXCEED_INSPECTED"
        ),
        (
            F.col("inspected_units") ==
            (F.col("defective_units") + F.col("good_units")),
            "QUALITY_UNITS_MISMATCH"
        ),
        (
            F.col("duplicate_count") == 1,
            "DUPLICATE_INSPECTION_ID"
        )
    ]
    return add_validation(df, rules)

@dp.materialized_view(name="silver_quality_inspections")
def silver_quality_inspections():
    return (
        dp.read("silver_quality_inspections_validated")
        .filter(F.col("record_status") == "VALID")
        .drop(
            "record_status",
            "validation_reason",
            "duplicate_count"
        )
    )


@dp.materialized_view(name="silver_quality_inspections_rejected")
def silver_quality_inspections_rejected():
    df = (
        dp.read("silver_quality_inspections_validated")
        .filter(F.col("record_status") == "REJECTED")
    )
    return add_rejection_metadata(df)

# 7.3.4 Machine Downtime Silver

@dp.materialized_view(name="silver_machine_downtime_validated")
def silver_machine_downtime_validated():
    df = dp.read("bronze_machine_downtime")
    df = clean_text(
        df,
        [
            "downtime_id",
            "production_id",
            "machine_id",
            "downtime_reason",
            "maintenance_required"
        ]
    )
    df = (
        df
        .withColumn(
            "downtime_reason",
            F.initcap("downtime_reason")
        )
        .withColumn(
            "downtime_start",
            F.to_timestamp(
                "downtime_start",
                "yyyy-MM-dd HH:mm:ss"
            )
        )
        .withColumn(
            "downtime_end",
            F.to_timestamp(
                "downtime_end",
                "yyyy-MM-dd HH:mm:ss"
            )
        )
        .withColumn(
            "downtime_minutes",
            F.col("downtime_minutes").cast("double")
        )
        .withColumn(
            "maintenance_required_normalized",
            F.lower("maintenance_required")
        )
        .withColumn(
            "maintenance_required",
            F.when(
                F.col("maintenance_required_normalized")
                .isin("yes", "true", "1"),
                F.lit(True)
            )
            .when(
                F.col("maintenance_required_normalized")
                .isin("no", "false", "0"),
                F.lit(False)
            )
            .otherwise(F.lit(None).cast("boolean"))
        )
    )


    df = add_duplicate_rule(df, "downtime_id")


    rules = [
        (
            F.col("downtime_id").isNotNull() &
            (F.col("downtime_id") != ""),
            "MISSING_DOWNTIME_ID"
        ),
        (
            F.col("machine_id").isNotNull() &
            (F.col("machine_id") != ""),
            "MISSING_MACHINE_ID"
        ),
        (
            F.col("downtime_start").isNotNull() &
            F.col("downtime_end").isNotNull(),
            "INVALID_DOWNTIME_TIMESTAMP"
        ),
        (
            F.col("downtime_end") > F.col("downtime_start"),
            "INVALID_DOWNTIME_DURATION"
        ),
        (
            F.col("downtime_minutes").isNotNull() &
            (F.col("downtime_minutes") >= 0),
            "INVALID_DOWNTIME_MINUTES"
        ),
        (
            F.col("maintenance_required").isNotNull(),
            "INVALID_MAINTENANCE_FLAG"
        ),
        (
            F.col("duplicate_count") == 1,
            "DUPLICATE_DOWNTIME_ID"
        )
    ]


    return add_validation(df, rules)

@dp.materialized_view(name="silver_machine_downtime")
def silver_machine_downtime():
    return (
        dp.read("silver_machine_downtime_validated")
        .filter(F.col("record_status") == "VALID")
        .drop(
            "record_status",
            "validation_reason",
            "duplicate_count",
            "maintenance_required_normalized"
        )
    )

@dp.materialized_view(name="silver_machine_downtime_rejected")
def silver_machine_downtime_rejected():


    df = (
        dp.read("silver_machine_downtime_validated")
        .filter(F.col("record_status") == "REJECTED")
    )


    return add_rejection_metadata(df)
