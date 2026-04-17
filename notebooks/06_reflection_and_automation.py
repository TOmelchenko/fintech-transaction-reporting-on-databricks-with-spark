# Databricks notebook source
# MAGIC %md
# MAGIC # 06 — Reflection and Automation
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ## Goal
# MAGIC Reflect on workflow structure, business value, and the first level of automation.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Reflection questions
# MAGIC Answer these in markdown cells:
# MAGIC
# MAGIC 1. Why is the project split into multiple notebooks instead of one large notebook?
# MAGIC
# MAGIC Actually, I think, that combining everything into one notebook is a better choice here, for a few reasons.
# MAGIC - Variables like catalog_name, schema_name, and volume_name are defined once and reused across all sections - no repetition, no risk of typos between files.
# MAGIC - Temp views created in one section are immediately available in the next. With separate notebooks you would need to reload data or re-register views at the start of each one.
# MAGIC - For a project of this size, one notebook is easier to follow from top to bottom, easier to share, and easier to run in one go. Multiple notebooks make more sense when the project is large enough that different teams own different parts, or when individual steps need to be scheduled independently.
# MAGIC
# MAGIC *UPD*
# MAGIC I splitted my long notebook into part, that can be used for job.
# MAGIC
# MAGIC 2. Where are the heavier steps in the project?
# MAGIC
# MAGIC From perfomance perspective, the two joins on customer_id and account_id in the silver preparation section. The gold section adds more weight with multiple aggregations across the full silver dataset.
# MAGIC
# MAGIC 3. Which transformations are likely to cause wider Spark work or shuffles?
# MAGIC
# MAGIC Both joins, all groupBy aggregations in the gold section, and saveAsTable at the end of the silver section. These all require Spark to redistribute data across partitions.
# MAGIC
# MAGIC 4. Why is filtering early a useful design choice here?
# MAGIC
# MAGIC Removing invalid rows before the joins means fewer rows to shuffle and match. Less data moving across the cluster means faster execution and lower cost.
# MAGIC
# MAGIC 5. Why do raw files belong in a volume while curated outputs belong in managed tables?
# MAGIC
# MAGIC Volumes are just file storage - right for raw CSVs that are unprocessed and may change. Managed tables give you schema enforcement, SQL access, versioning, and access control. Curated data needs all of that.
# MAGIC
# MAGIC 6. Which gold report is most useful for the operations team?
# MAGIC
# MAGIC `gold_daily_summary` - one row per day showing total transactions, total amount, and failure count. It is the fastest way to spot if something went wrong.
# MAGIC
# MAGIC 7. If this project grew larger, what would you improve next?
# MAGIC
# MAGIC If the project grew larger, splitting back into multiple notebooks would make sense - separate files for ingestion, silver preparation, gold reports, and quality checks are easier to maintain and schedule independently.
# MAGIC
# MAGIC The challenge with splitting is handling shared variables and objects. Here is how to solve each:
# MAGIC
# MAGIC **Shared variables** like `catalog_name`, `schema_name`, and `volume_name` would move into a dedicated config notebook:
# MAGIC ```python
# MAGIC # 00_config.py
# MAGIC catalog_name = "fintech_dev"
# MAGIC schema_name = "reporting"
# MAGIC volume_name = "raw_data"
# MAGIC ```
# MAGIC Then every other notebook runs it first using Databricks `%run`:
# MAGIC ```python
# MAGIC %run ./00_config
# MAGIC ```
# MAGIC
# MAGIC **Temp views** do not survive across notebooks by default. The solution is to save intermediate results as managed tables instead:
# MAGIC ```python
# MAGIC prepared_df.write.mode("overwrite").saveAsTable(f"{catalog_name}.{schema_name}.silver_transactions")
# MAGIC ```
# MAGIC The next notebook reads it back:
# MAGIC ```python
# MAGIC silver_df = spark.table("fintech_dev.reporting.silver_transactions")
# MAGIC ```
# MAGIC
# MAGIC **DataFrames** cannot be passed between notebooks directly - saving as a table and reloading is the standard pattern in Databricks for multi-notebook workflows.
# MAGIC
# MAGIC This is also how production pipelines work - each notebook is a self-contained step that reads from a table and writes to a table, making it safe to rerun any single step without rerunning the whole pipeline.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Automation task
# MAGIC Document a lightweight automation plan.
# MAGIC
# MAGIC Required sequence:
# MAGIC 1. 02_ingest_raw_from_volume
# MAGIC 2. 03_prepare_silver_data
# MAGIC 3. 04_build_gold_reports
# MAGIC 4. 05_data_quality_checks
# MAGIC
# MAGIC In a markdown cell:
# MAGIC - explain the dependency order
# MAGIC - explain what output should exist after each task
# MAGIC - note where the run should stop if a task fails
# MAGIC
# MAGIC
# MAGIC **Automation Plan**
# MAGIC
# MAGIC The pipeline runs in a fixed sequence because each step depends on the output of the previous one.
# MAGIC
# MAGIC **Dependency order**
# MAGIC
# MAGIC `02_ingest` must run first - it reads the raw CSV files and registers the temp views that `03_silver` needs. Without this, the silver preparation has nothing to read.
# MAGIC
# MAGIC `03_silver` must run second - it cleans the data, joins customer and account reference data, and saves `silver_transactions` as a managed table. Without this table, the gold reports cannot be built.
# MAGIC
# MAGIC `04_gold` must run third - it reads from `silver_transactions` and builds all five gold reporting tables. Without these, the quality checks have no curated data to validate.
# MAGIC
# MAGIC `05_quality` runs last - it reads from both `raw_transactions` and `silver_transactions` to compare counts and catch issues. It is a validation step, not a transformation step.
# MAGIC
# MAGIC **Expected output after each step**
# MAGIC
# MAGIC - After `02`: temp views `raw_transactions`, `raw_customers`, `raw_accounts` are registered
# MAGIC - After `03`: managed table `fintech_dev.reporting.silver_transactions` exists
# MAGIC - After `04`: five gold tables exist - `gold_daily_summary`, `gold_failed_transactions`, `gold_high_value_transfers`, `gold_payment_channel_summary`, `gold_international_summary`
# MAGIC - After `05`: quality check results printed - row counts, null checks, duplicate checks, unknown value checks
# MAGIC
# MAGIC **Where the run should stop**
# MAGIC
# MAGIC If `02` fails - stop immediately. No source data means nothing else can run.
# MAGIC
# MAGIC If `03` fails - stop immediately. No silver table means gold reports will either fail or produce results from stale data.
# MAGIC
# MAGIC If `04` fails - stop immediately. Incomplete gold tables should not be used for reporting.
# MAGIC
# MAGIC If `05` fails - the pipeline data is still intact, but the failure should be flagged and investigated before the outputs are used by the business.

# COMMAND ----------

# MAGIC %md
# MAGIC Optional:
# MAGIC If the Jobs feature is available in your workspace, create the job in the UI and include a screenshot or short description here.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ![Job tasks](https://github.com/cloud-data-engineering/fintech-transaction-reporting-on-databricks-with-spark-TOmelchenko/blob/main/screenshots/daily_finance_reporting - job.png)
# MAGIC
# MAGIC ![Job runs](https://github.com/cloud-data-engineering/fintech-transaction-reporting-on-databricks-with-spark-TOmelchenko/blob/main/screenshots/daily_finance_reporting - job_runs.png)
# MAGIC
