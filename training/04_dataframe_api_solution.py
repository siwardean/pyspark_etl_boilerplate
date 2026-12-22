# Databricks notebook source

# COMMAND ----------

# MAGIC %md
# MAGIC # 04 — Solution: DataFrame API vs Spark SQL
# MAGIC ### Daily Booking Revenue — DreamAirlines
# MAGIC
# MAGIC **Instructor only.** Completed version of notebook `04_dataframe_api_exercise`.
# MAGIC
# MAGIC > **Pre-requisite:** Run `00_setup_data` first.

# COMMAND ----------

import sys
from datetime import date
from pathlib import Path

# Resolve the project root from the notebook's own workspace path.
_nb_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
REPO_ROOT = Path(f"/Workspace{_nb_path}").parent.parent   # training/ → project root
sys.path.insert(0, str(REPO_ROOT))

CONFIG_PATH = str(REPO_ROOT / "config" / "dev" / "training_daily_revenue.yaml")
print(open(CONFIG_PATH).read())

# COMMAND ----------

import mlflow
from pyspark.sql import functions as F

from jobs import JobBatch, JobParams, JobSettings, SparkSessionMixin

# One experiment per trainee, so everyone sees only their own runs.
_user = spark.sql("SELECT current_user()").first()[0]
EXPERIMENT_NAME = f"/Users/{_user}/dreamairlines_daily_booking_revenue"
mlflow.set_experiment(EXPERIMENT_NAME)

# COMMAND ----------

# MAGIC %md
# MAGIC ## The shared part of the job and the SQL version
# MAGIC
# MAGIC Unchanged from the exercise: `extract()` and `load()` live in the base class,
# MAGIC and `DailyBookingRevenueJobV1` is the SQL job the solution is checked against.

# COMMAND ----------

class DailyBookingRevenueBase(SparkSessionMixin, JobBatch):
    """Daily booking revenue by agency / destination / class. Subclasses add transform()."""

    class Settings(JobSettings):
        target_path: str

    class Params(JobParams):
        run_date: date        # job.run(run_date="2018-07-15") is parsed to a date

    def extract(self):
        self.dim_travel_booking = self.spark.table("dream_airlines_dw.dim_travel_booking")
        self.dim_customer       = self.spark.table("dream_airlines_dw.dim_customer")
        self.dim_date           = self.spark.table("dream_airlines_dw.dim_date")
        self.fact_travel        = self.spark.table("dream_airlines_dw.fact_travel_booking")
        self.fact_hotel         = self.spark.table("dream_airlines_dw.fact_hotel_booking")
        self.fact_car           = self.spark.table("dream_airlines_dw.fact_car_renting")
        self.fact_insurance     = self.spark.table("dream_airlines_dw.fact_insurance")

    def load(self):
        out = f"{self.settings.target_path}/run_date={self.params.run_date}"
        self.final_df.write.mode("overwrite").parquet(out)

# COMMAND ----------

class DailyBookingRevenueJobV1(DailyBookingRevenueBase):
    """SQL version."""

    def transform(self):
        run_date = self.params.run_date

        for name, df in [
            ("dim_travel_booking", self.dim_travel_booking),
            ("dim_customer",       self.dim_customer),
            ("dim_date",           self.dim_date),
            ("fact_travel",        self.fact_travel),
            ("fact_hotel",         self.fact_hotel),
            ("fact_car",           self.fact_car),
            ("fact_insurance",     self.fact_insurance),
        ]:
            df.createOrReplaceTempView(name)

        self.final_df = self.spark.sql(f"""
            WITH booking_revenue AS (
                SELECT
                    d.Date                                          AS booking_date,
                    dtb.DSC_TravelAgency                           AS travel_agency,
                    dtb.DSC_DestinyCountry                         AS destination,
                    dtb.DSC_TravelClass                            AS travel_class,
                    c.DSC_CustomerType                             AS customer_type,
                    dtb.PK_TravelBooking,
                    COALESCE(ft.AMT_Travel,             0)         AS travel_amt,
                    COALESCE(fh.AMT_Accomodation,       0)         AS hotel_amt,
                    COALESCE(fc.AMT_Rental,             0)         AS car_amt,
                    COALESCE(fi.AMT_Travel_Insurance
                           + fi.AMT_Car_Insurance,      0)         AS insurance_amt
                FROM dim_travel_booking dtb
                JOIN dim_date      d   ON  d.PK_Date        = dtb.Booking_Date
                JOIN dim_customer  c   ON  c.DSC_Customer   = dtb.DSC_Customer
                LEFT JOIN fact_travel   ft  ON ft.PK_TravelBooking = dtb.PK_TravelBooking
                LEFT JOIN fact_hotel    fh  ON fh.FK_TravelBooking = dtb.PK_TravelBooking
                LEFT JOIN fact_car      fc  ON fc.FK_TravelBooking = dtb.PK_TravelBooking
                LEFT JOIN fact_insurance fi ON fi.FK_TravelBooking = dtb.PK_TravelBooking
                WHERE d.Date = '{run_date}'
            ),
            aggregated AS (
                SELECT
                    booking_date, travel_agency, destination, travel_class, customer_type,
                    COUNT(DISTINCT PK_TravelBooking)  AS num_bookings,
                    ROUND(SUM(travel_amt),    2)       AS travel_revenue,
                    ROUND(SUM(hotel_amt),     2)       AS hotel_revenue,
                    ROUND(SUM(car_amt),       2)       AS car_revenue,
                    ROUND(SUM(insurance_amt), 2)       AS insurance_revenue,
                    ROUND(SUM(travel_amt + hotel_amt
                              + car_amt + insurance_amt), 2) AS total_revenue
                FROM booking_revenue
                GROUP BY booking_date, travel_agency, destination, travel_class, customer_type
            )
            SELECT *,
                   CASE
                       WHEN total_revenue >= 2000 THEN 'High'
                       WHEN total_revenue >= 500  THEN 'Medium'
                       ELSE                            'Low'
                   END AS revenue_tier
            FROM aggregated
            ORDER BY total_revenue DESC
        """)

# COMMAND ----------

# 2018-07-15 is the busiest day in the dataset: two bookings.
sample_date = "2018-07-15"

job_v1 = DailyBookingRevenueJobV1(CONFIG_PATH)
job_v1.run(run_date=sample_date)
display(job_v1.final_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## The job (solution)
# MAGIC
# MAGIC Design notes:
# MAGIC - **Filter early**: the `Date == run_date` filter comes right after the
# MAGIC   `dim_date` join, so the five joins that follow only carry that day's bookings.
# MAGIC - **Join on a column name when both sides share it**: `dim_travel_booking` and
# MAGIC   `fact_travel_booking` both have `PK_TravelBooking`, and both dimensions have
# MAGIC   `DSC_Customer`. `.join(other, "PK_TravelBooking", "left")` keeps a single copy
# MAGIC   of the key. With `a["x"] == b["x"]` both copies survive, and the later
# MAGIC   `countDistinct("PK_TravelBooking")` fails with *ambiguous reference*. This is
# MAGIC   the error trainees hit most often.
# MAGIC - **The other three facts use `FK_TravelBooking`**, a different name, so an
# MAGIC   explicit condition is needed and nothing collides.
# MAGIC - **`COALESCE` after the joins, before the aggregation**: a booking without a
# MAGIC   hotel, car or insurance gets `null` from the left join, and `null + 100` is
# MAGIC   `null`. For insurance the sum is wrapped as a whole, exactly like the SQL.
# MAGIC - **`total_revenue` is computed once**, from the four revenue columns, then
# MAGIC   reused by name in `revenue_tier`. That is the point of the exercise: the SQL
# MAGIC   needs an extra `SELECT` level to do the same.
# MAGIC - **Same fan-out as V1**: 68 of the 99 bookings have more than one row in
# MAGIC   `fact_insurance`. Such a booking is counted once in `num_bookings` (hence
# MAGIC   `countDistinct`), but its travel, hotel and car amounts are repeated for each
# MAGIC   insurance row, so those revenues are overstated. The exercise reproduces V1
# MAGIC   on purpose. Aggregating each fact per booking before joining is the fix, and
# MAGIC   a good discussion point once trainees have a matching result.

# COMMAND ----------

class DailyBookingRevenueJobV2(DailyBookingRevenueBase):
    """DataFrame API version."""

    def transform(self):
        run_date = self.params.run_date

        # ── TODO 1: Join dim_travel_booking with dim_date and dim_customer ────
        joined_dims = (
            self.dim_travel_booking
            .join(
                self.dim_date,
                self.dim_travel_booking["Booking_Date"] == self.dim_date["PK_Date"],
                "inner",
            )
            .filter(F.col("Date") == run_date)                     # filter early
            .join(self.dim_customer.select("DSC_Customer", "DSC_CustomerType"),
                  "DSC_Customer", "inner")
        )

        # ── TODO 2: Left-join all four fact tables and coalesce amounts ────────
        booking_id = self.dim_travel_booking["PK_TravelBooking"]
        enriched = (
            joined_dims
            .join(self.fact_travel.select("PK_TravelBooking", "AMT_Travel"),
                  "PK_TravelBooking", "left")
            .join(self.fact_hotel,     booking_id == self.fact_hotel["FK_TravelBooking"],     "left")
            .join(self.fact_car,       booking_id == self.fact_car["FK_TravelBooking"],       "left")
            .join(self.fact_insurance, booking_id == self.fact_insurance["FK_TravelBooking"], "left")
            .withColumn("travel_amt", F.coalesce(F.col("AMT_Travel"),       F.lit(0)))
            .withColumn("hotel_amt",  F.coalesce(F.col("AMT_Accomodation"), F.lit(0)))
            .withColumn("car_amt",    F.coalesce(F.col("AMT_Rental"),       F.lit(0)))
            .withColumn("insurance_amt",
                        F.coalesce(F.col("AMT_Travel_Insurance") + F.col("AMT_Car_Insurance"), F.lit(0)))
        )

        # ── TODO 3: Aggregate by booking dimensions ───────────────────────────
        aggregated = (
            enriched
            .groupBy("Date", "DSC_TravelAgency", "DSC_DestinyCountry",
                     "DSC_TravelClass", "DSC_CustomerType")
            .agg(
                F.countDistinct("PK_TravelBooking").alias("num_bookings"),
                F.round(F.sum("travel_amt"),    2).alias("travel_revenue"),
                F.round(F.sum("hotel_amt"),     2).alias("hotel_revenue"),
                F.round(F.sum("car_amt"),       2).alias("car_revenue"),
                F.round(F.sum("insurance_amt"), 2).alias("insurance_revenue"),
            )
        )

        # ── TODO 4: Add total_revenue and revenue_tier ────────────────────────
        with_tier = (
            aggregated
            .withColumn(
                "total_revenue",
                F.round(F.col("travel_revenue") + F.col("hotel_revenue")
                        + F.col("car_revenue") + F.col("insurance_revenue"), 2),
            )
            .withColumn(
                "revenue_tier",
                F.when(F.col("total_revenue") >= 2000, "High")
                 .when(F.col("total_revenue") >= 500,  "Medium")
                 .otherwise("Low"),
            )
        )

        # ── Final select and rename — do not modify ───────────────────────────
        self.final_df = (
            with_tier
            .withColumnRenamed("Date",               "booking_date")
            .withColumnRenamed("DSC_TravelAgency",   "travel_agency")
            .withColumnRenamed("DSC_DestinyCountry", "destination")
            .withColumnRenamed("DSC_TravelClass",    "travel_class")
            .withColumnRenamed("DSC_CustomerType",   "customer_type")
            .select("booking_date", "travel_agency", "destination", "travel_class",
                    "customer_type", "num_bookings", "travel_revenue", "hotel_revenue",
                    "car_revenue", "insurance_revenue", "total_revenue", "revenue_tier")
            .orderBy(F.col("total_revenue").desc())
        )

# COMMAND ----------

job_v2 = DailyBookingRevenueJobV2(CONFIG_PATH)
job_v2.run(run_date=sample_date)
display(job_v2.final_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Validation — the DataFrame API result matches V1

# COMMAND ----------

if job_v2.final_df is None:
    print("✗  V2 has not run successfully yet — complete the TODOs and run the cell above again.")
else:
    v1_rows, v2_rows = job_v1.final_df.count(), job_v2.final_df.count()
    only_in_v2 = job_v2.final_df.exceptAll(job_v1.final_df)
    only_in_v1 = job_v1.final_df.exceptAll(job_v2.final_df)

    if v1_rows > 0 and only_in_v2.count() == 0 and only_in_v1.count() == 0:
        print(f"✓  DataFrame API result matches SQL result exactly ({v2_rows} rows).")
    else:
        print(f"✗  Results differ (V1: {v1_rows} rows, V2: {v2_rows} rows) — check your TODOs and re-run.")
        display(only_in_v2)

# COMMAND ----------

# MAGIC %md
# MAGIC ## What was tracked

# COMMAND ----------

run = mlflow.get_run(job_v2.run_id)
print("params :", run.data.params)
print("metrics:", {name: round(value, 2) for name, value in run.data.metrics.items()})
print("tags   :", {name: value for name, value in run.data.tags.items() if not name.startswith("mlflow.")})

display(mlflow.search_runs(experiment_names=[EXPERIMENT_NAME])[["start_time", "status", "params.run_date"]])

# COMMAND ----------

# MAGIC %md
# MAGIC ## Answers to the questions
# MAGIC
# MAGIC 1. Once in the `aggregated` CTE (`SUM(travel_amt + hotel_amt + car_amt +
# MAGIC    insurance_amt)`), and the tier needs it again. A `SELECT` cannot refer to an
# MAGIC    alias defined in that same `SELECT`, so the query either repeats the formula
# MAGIC    or adds one more nesting level, as V1 does with its final `SELECT *, CASE`.
# MAGIC    With the DataFrame API, `total_revenue` is a column that the next
# MAGIC    `withColumn` reads by name.
# MAGIC 2. In SQL you cut the query: copy the `booking_revenue` CTE out and run it on
# MAGIC    its own. With the DataFrame API every step is a variable, so
# MAGIC    `display(enriched.limit(5))` shows the join result without touching the job.
# MAGIC 3. Against a `null` on either side. A booking with no insurance row gets `null`
# MAGIC    for both amounts from the left join, and one null amount makes the whole sum
# MAGIC    `null`; `SUM` would then skip the row, and adding it to the other streams
# MAGIC    would make the booking's total `null`. Wrapping the sum turns it into 0. The
# MAGIC    side effect: a row with only one of the two amounts filled also becomes 0.
# MAGIC    `COALESCE(a, 0) + COALESCE(b, 0)` would keep the filled one.
