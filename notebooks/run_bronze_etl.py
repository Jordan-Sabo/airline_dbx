# Databricks notebook source
# DBTITLE 1,Airline Bronze ETL — End-to-End Demo
# MAGIC %md
# MAGIC # Airline Bronze ETL Pipeline
# MAGIC
# MAGIC This notebook demonstrates the `ETLPipeline` framework end-to-end:
# MAGIC
# MAGIC 1. **Setup** — install dependencies, set catalog/schema variables
# MAGIC 2. **Upload sample data** — copy CSV files to a Unity Catalog Volume
# MAGIC 3. **Run the pipeline** — execute `airline_bronze.yml`
# MAGIC 4. **Validate results** — query the written bronze tables

# COMMAND ----------
# DBTITLE 1,0 — Install dependencies

# pyyaml ships with Databricks Runtime; this is here in case you're on a
# minimal cluster or want to pin the version explicitly.
# %pip install pyyaml

# COMMAND ----------
# DBTITLE 1,1 — Configuration: set your catalog and schema names here

# ── Update these two variables to match your workspace ──────────────────────
CATALOG = "main"          # Unity Catalog catalog name
SCHEMA  = "bronze"        # Target schema for bronze tables
VOLUME_CATALOG = "main"   # Catalog that holds the landing volume
VOLUME_SCHEMA  = "landing" # Schema that holds the landing volume
VOLUME_NAME    = "raw"    # Volume name
# ─────────────────────────────────────────────────────────────────────────────

# Derived paths
VOLUME_BASE   = f"/Volumes/{VOLUME_CATALOG}/{VOLUME_SCHEMA}/{VOLUME_NAME}"
REPO_ROOT     = "/Workspace/Repos"  # adjust if using a different repo path

print(f"Target tables  : {CATALOG}.{SCHEMA}.*")
print(f"Landing volume : {VOLUME_BASE}")

# COMMAND ----------
# DBTITLE 1,2 — Create catalog objects (run once)

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {VOLUME_CATALOG}.{VOLUME_SCHEMA}")
spark.sql(
    f"CREATE VOLUME IF NOT EXISTS "
    f"{VOLUME_CATALOG}.{VOLUME_SCHEMA}.{VOLUME_NAME}"
)
print("Catalog objects ready.")

# COMMAND ----------
# DBTITLE 1,3 — Upload sample CSV files to the landing Volume

import os
import shutil

# Directories to create inside the volume
for entity in ("airlines", "airports", "flights"):
    dbutils.fs.mkdirs(f"{VOLUME_BASE}/{entity}")

# ── Locate the repo root ─────────────────────────────────────────────────────
# When the repo is synced to Databricks Repos the workspace path looks like:
#   /Workspace/Repos/<user@email>/DBX_Airline
# Adjust REPO_ROOT above or replace sample_base with a hard-coded path.
#
# Alternatively you can upload the CSVs manually from the Catalog Explorer UI.
# ─────────────────────────────────────────────────────────────────────────────
import subprocess

# Find repo path dynamically (works in standard Repos setup)
result = subprocess.run(
    ["find", "/Workspace/Repos", "-name", "airlines.csv", "-type", "f"],
    capture_output=True, text=True
)
csv_parent = None
if result.returncode == 0 and result.stdout.strip():
    csv_parent = os.path.dirname(result.stdout.strip())
    print(f"Found sample data at: {csv_parent}")
else:
    # Fall back — set this manually if auto-detection fails
    csv_parent = f"{REPO_ROOT}/<your-username>/DBX_Airline/data/sample"
    print(f"Auto-detection failed. Set csv_parent manually: {csv_parent}")

# Copy each CSV into its own Volume sub-directory
for entity in ("airlines", "airports", "flights"):
    src  = f"{csv_parent}/{entity}.csv"
    dest = f"{VOLUME_BASE}/{entity}/{entity}.csv"
    try:
        dbutils.fs.cp(f"file:{src}", dest)
        print(f"Copied {entity}.csv → {dest}")
    except Exception as e:
        print(f"[WARN] Could not copy {entity}.csv: {e}")
        print("       Upload the file manually via the Catalog Explorer UI.")

# COMMAND ----------
# DBTITLE 1,4 — Verify files landed in the Volume

for entity in ("airlines", "airports", "flights"):
    files = dbutils.fs.ls(f"{VOLUME_BASE}/{entity}/")
    for f in files:
        print(f.path, f.size, "bytes")

# COMMAND ----------
# DBTITLE 1,5 — Update config paths and run the ETL pipeline

import sys
import os

# Add the repo root to sys.path so we can import the etl package
# Adjust this path to match your Repos checkout location
repo_path = os.path.dirname(os.path.dirname(os.path.abspath(__file__))) \
    if "__file__" in dir() else "/Workspace/Repos/<your-username>/DBX_Airline"

if repo_path not in sys.path:
    sys.path.insert(0, repo_path)

from etl.pipeline import ETLPipeline
import logging

# Show pipeline logs in notebook output
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-7s  %(name)s — %(message)s",
    datefmt="%H:%M:%S",
)

# ── Point the YAML config at this repo ───────────────────────────────────────
config_path = os.path.join(repo_path, "config", "airline_bronze.yml")

# ── (Optional) Override catalog/schema at runtime ────────────────────────────
# If your YAML already has the right catalog/schema you can skip this block.
# To override programmatically, edit the loaded config before constructing:
#
#   pipeline = ETLPipeline(config_path)
#   pipeline.config["pipeline"]["catalog"] = CATALOG
#   pipeline.config["pipeline"]["schema"]  = SCHEMA
# ─────────────────────────────────────────────────────────────────────────────

pipeline = ETLPipeline(config_path, spark=spark)

# Preview what will be written before running
import json
print("\nPipeline plan:")
print(json.dumps(pipeline.describe(), indent=2))

# COMMAND ----------
# DBTITLE 1,6 — Execute the pipeline

results = pipeline.run()

print("\n── Run Results ──────────────────────────────────────────────────────")
for r in results:
    rows = r["rows_written"] if r["rows_written"] is not None else "n/a"
    print(f"  {r['status'].upper():7s}  {r['target']:25s}  table={r['table']:40s}  rows={rows}")

# COMMAND ----------
# DBTITLE 1,7 — Validate: row counts and schema

for entity in ("airlines", "airports", "flights"):
    tbl = f"{CATALOG}.{SCHEMA}.{entity}"
    df = spark.table(tbl)
    print(f"\n{'─'*60}")
    print(f"Table : {tbl}")
    print(f"Rows  : {df.count():,}")
    df.printSchema()

# COMMAND ----------
# DBTITLE 1,8 — Spot-check: preview each bronze table

for entity in ("airlines", "airports", "flights"):
    print(f"\n{'═'*60}")
    print(f" {CATALOG}.{SCHEMA}.{entity} (first 5 rows)")
    print(f"{'═'*60}")
    spark.table(f"{CATALOG}.{SCHEMA}.{entity}").show(5, truncate=False)

# COMMAND ----------
# DBTITLE 1,9 — Sample analytical queries on bronze data

# Flights per carrier
print("── Flights per carrier ─────────────────────────────────────────────")
spark.sql(f"""
    SELECT carrier, COUNT(*) AS flight_count,
           ROUND(AVG(dep_delay), 1)  AS avg_dep_delay_min,
           ROUND(AVG(arr_delay), 1)  AS avg_arr_delay_min,
           SUM(cancelled)            AS total_cancelled
    FROM   {CATALOG}.{SCHEMA}.flights
    GROUP  BY carrier
    ORDER  BY flight_count DESC
""").show()

# Busiest origin airports
print("── Busiest origin airports ─────────────────────────────────────────")
spark.sql(f"""
    SELECT f.origin,
           a.airport_name,
           a.city,
           COUNT(*) AS departures
    FROM   {CATALOG}.{SCHEMA}.flights  f
    JOIN   {CATALOG}.{SCHEMA}.airports a ON f.origin = a.iata_code
    GROUP  BY f.origin, a.airport_name, a.city
    ORDER  BY departures DESC
    LIMIT  10
""").show(truncate=False)

# COMMAND ----------
# DBTITLE 1,10 — Pipeline complete

print("Bronze layer loaded successfully.")
print(f"  airlines : {CATALOG}.{SCHEMA}.airlines")
print(f"  airports : {CATALOG}.{SCHEMA}.airports")
print(f"  flights  : {CATALOG}.{SCHEMA}.flights")
