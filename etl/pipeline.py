"""
ETL Pipeline framework for Databricks / Unity Catalog.

Orchestrates reading from source files (CSV, JSON, Parquet, Delta, etc.) and
writing to Delta tables in Unity Catalog, driven entirely by a YAML config file.

Usage:
    from etl.pipeline import ETLPipeline

    pipeline = ETLPipeline("config/airline_bronze.yml")
    results = pipeline.run()
"""

import logging
import yaml
from datetime import datetime
from pathlib import Path
from typing import Optional

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F

logger = logging.getLogger(__name__)


class ETLPipeline:
    """
    YAML-driven ETL pipeline for ingesting data to Delta tables in Unity Catalog.

    The pipeline orchestrates three phases driven by a YAML config:

      1. Sources    — where to read data from (CSV, JSON, Parquet, Delta, etc.)
      2. Transforms — optional declarative column-level transforms
      3. Targets    — where to write Delta tables, with mode/clustering/metadata

    Args:
        config_path: Path to the YAML pipeline config file.
        spark:       Optional SparkSession. Defaults to the active session.

    Raises:
        FileNotFoundError: If the config file does not exist.
        ValueError:        If the config is structurally invalid.

    Example YAML (airline_bronze.yml):

        pipeline:
          name: airline_bronze_ingestion
          catalog: main
          schema:  bronze
          count_rows: false           # set true for audit counts (slower)

        sources:
          - name: flights_raw
            format: csv
            path: /Volumes/main/landing/raw/flights/
            options:
              header: "true"
              inferSchema: "true"

        targets:
          - name: bronze_flights
            source: flights_raw
            table: flights
            mode: overwrite
            cluster_by: [fl_date]
            metadata:
              add_ingested_at: true
              add_pipeline_name: true
    """

    SUPPORTED_FORMATS = {"csv", "json", "parquet", "orc", "delta", "avro"}

    def __init__(self, config_path: str, spark: Optional[SparkSession] = None):
        self.spark = spark or SparkSession.builder.getOrCreate()
        self.config_path = str(config_path)
        self.config = self._load_config(self.config_path)
        self._validate_config()

        pipeline_cfg = self.config.get("pipeline", {})
        self.pipeline_name = pipeline_cfg.get("name", "etl_pipeline")
        self.default_catalog = pipeline_cfg.get("catalog", "")
        self.default_schema = pipeline_cfg.get("schema", "")
        self.count_rows = pipeline_cfg.get("count_rows", False)

        # Cache DataFrames to avoid re-reading the same source multiple times
        # when multiple targets share a source.
        self._source_cache: dict = {}

        logger.info("ETLPipeline '%s' initialized from %s", self.pipeline_name, config_path)

    # -------------------------------------------------------------------------
    # Config loading & validation
    # -------------------------------------------------------------------------

    def _load_config(self, path: str) -> dict:
        cfg_path = Path(path)
        if not cfg_path.exists():
            raise FileNotFoundError(f"Config file not found: {path}")
        with open(cfg_path, "r") as f:
            config = yaml.safe_load(f)
        logger.debug("Loaded config from: %s", path)
        return config

    def _validate_config(self):
        if "pipeline" not in self.config:
            raise ValueError("Config must contain a 'pipeline' section.")
        if not self.config.get("targets"):
            raise ValueError("Config must define at least one entry under 'targets'.")

        source_names = {s["name"] for s in self.config.get("sources", [])}
        for target in self.config["targets"]:
            t_name = target.get("name", "<unnamed>")

            if "table" not in target:
                raise ValueError(f"Target '{t_name}' is missing required field 'table'.")
            if "source" not in target:
                raise ValueError(f"Target '{t_name}' is missing required field 'source'.")
            if target["source"] not in source_names:
                raise ValueError(
                    f"Target '{t_name}' references unknown source '{target['source']}'."
                )

        for source in self.config.get("sources", []):
            fmt = source.get("format", "csv")
            if fmt not in self.SUPPORTED_FORMATS:
                raise ValueError(
                    f"Source '{source['name']}' uses unsupported format '{fmt}'. "
                    f"Supported formats: {self.SUPPORTED_FORMATS}"
                )

    # -------------------------------------------------------------------------
    # Reading sources
    # -------------------------------------------------------------------------

    def _read_source(self, source_cfg: dict) -> DataFrame:
        """Read a source into a Spark DataFrame based on its config block."""
        name = source_cfg["name"]
        fmt = source_cfg.get("format", "csv")
        path = source_cfg.get("path")
        options = source_cfg.get("options", {})
        schema_hints = source_cfg.get("schema_hints")  # DDL string, e.g. "id INT, name STRING"

        logger.info("Reading source '%s' (format=%s, path=%s)", name, fmt, path)

        if fmt == "delta":
            # Delta sources can reference either a path or a fully-qualified table name
            table_ref = source_cfg.get("table")
            if table_ref:
                df = self.spark.read.table(table_ref)
            else:
                df = self.spark.read.format("delta").load(path)
        else:
            reader = self.spark.read.format(fmt)
            for key, val in options.items():
                reader = reader.option(key, str(val))
            if schema_hints:
                reader = reader.schema(schema_hints)
            df = reader.load(path)

        return df

    def _get_source(self, sources_index: dict, source_name: str) -> DataFrame:
        """Return a (possibly cached) DataFrame for the given source name."""
        if source_name not in self._source_cache:
            self._source_cache[source_name] = self._read_source(sources_index[source_name])
        return self._source_cache[source_name]

    # -------------------------------------------------------------------------
    # Transforms
    # -------------------------------------------------------------------------

    def _apply_transforms(self, df: DataFrame, transforms: list) -> DataFrame:
        """
        Apply declarative column-level transforms specified in the YAML config.

        Supported ops:
          cast    — cast a column to a new type:  {op: cast, column: price, type: double}
          rename  — rename a column:              {op: rename, column: old_name, to: new_name}
          drop    — drop one or more columns:     {op: drop, column: col_a}  or  column: [a, b]
          literal — add a constant column:        {op: literal, column: source, value: "csv"}
          upper   — UPPER-case a string column:   {op: upper, column: carrier}
          lower   — lower-case a string column:   {op: lower, column: status}
          trim    — trim whitespace:              {op: trim, column: city}
        """
        for t in transforms:
            op = t.get("op")
            col_name = t.get("column")

            if op == "cast":
                df = df.withColumn(col_name, F.col(col_name).cast(t["type"]))
            elif op == "rename":
                df = df.withColumnRenamed(col_name, t["to"])
            elif op == "drop":
                cols = [col_name] if isinstance(col_name, str) else list(col_name)
                df = df.drop(*cols)
            elif op == "literal":
                df = df.withColumn(col_name, F.lit(t["value"]))
            elif op == "upper":
                df = df.withColumn(col_name, F.upper(F.col(col_name)))
            elif op == "lower":
                df = df.withColumn(col_name, F.lower(F.col(col_name)))
            elif op == "trim":
                df = df.withColumn(col_name, F.trim(F.col(col_name)))
            else:
                logger.warning("Unknown transform op '%s' on column '%s' — skipping.", op, col_name)

        return df

    # -------------------------------------------------------------------------
    # Bronze metadata columns
    # -------------------------------------------------------------------------

    def _add_bronze_metadata(self, df: DataFrame, target_cfg: dict) -> DataFrame:
        """
        Append standard bronze-layer audit columns.

        Controlled per-target by a 'metadata' block in the YAML:
          metadata:
            add_ingested_at: true      # _ingested_at  TIMESTAMP  (default: true)
            add_pipeline_name: true    # _pipeline_name STRING    (default: true)
            add_source_name: false     # _source_name  STRING    (default: false)
        """
        meta = target_cfg.get("metadata", {})

        if meta.get("add_ingested_at", True):
            df = df.withColumn("_ingested_at", F.current_timestamp())

        if meta.get("add_pipeline_name", True):
            df = df.withColumn("_pipeline_name", F.lit(self.pipeline_name))

        if meta.get("add_source_name", False):
            df = df.withColumn("_source_name", F.lit(target_cfg["source"]))

        return df

    # -------------------------------------------------------------------------
    # Writing targets
    # -------------------------------------------------------------------------

    def _resolve_full_table_name(self, target_cfg: dict) -> str:
        catalog = target_cfg.get("catalog") or self.default_catalog
        schema = target_cfg.get("schema") or self.default_schema
        table = target_cfg["table"]

        if not catalog:
            raise ValueError(
                f"Target '{target_cfg.get('name', table)}' has no catalog. "
                "Set 'catalog' in the target block or under pipeline.catalog."
            )
        if not schema:
            raise ValueError(
                f"Target '{target_cfg.get('name', table)}' has no schema. "
                "Set 'schema' in the target block or under pipeline.schema."
            )
        return f"{catalog}.{schema}.{table}"

    def _write_target(self, df: DataFrame, target_cfg: dict) -> dict:
        """Write a DataFrame to a Delta table and return an audit result dict."""
        full_table = self._resolve_full_table_name(target_cfg)
        mode = target_cfg.get("mode", "overwrite")
        cluster_by = target_cfg.get("cluster_by", [])
        partition_by = target_cfg.get("partition_by", [])
        table_properties = target_cfg.get("table_properties", {})
        comment = target_cfg.get("comment")

        writer = df.write.format("delta").mode(mode)

        for prop_key, prop_val in table_properties.items():
            writer = writer.option(prop_key, str(prop_val))

        if comment:
            writer = writer.option("comment", comment)

        if cluster_by:
            writer = writer.clusterBy(*cluster_by)
        elif partition_by:
            writer = writer.partitionBy(*partition_by)

        writer.saveAsTable(full_table)

        # Optional row count — set pipeline.count_rows: true in YAML to enable
        rows_written = df.count() if self.count_rows else None

        logger.info(
            "Target '%s': wrote to %s (mode=%s%s)",
            target_cfg.get("name", full_table),
            full_table,
            mode,
            f", rows={rows_written}" if rows_written is not None else "",
        )

        return {
            "target": target_cfg.get("name", target_cfg["table"]),
            "table": full_table,
            "rows_written": rows_written,
            "mode": mode,
            "status": "success",
        }

    # -------------------------------------------------------------------------
    # Orchestration
    # -------------------------------------------------------------------------

    def run(self) -> list:
        """
        Execute the full ETL pipeline.

        For each target defined in the YAML config:
          1. Read the referenced source (cached if reused by multiple targets).
          2. Apply any declarative column transforms.
          3. Append bronze audit metadata columns.
          4. Write the result to a Delta table in Unity Catalog.

        Returns:
            List of result dicts, one per successfully written target:
              {target, table, rows_written, mode, status}

        Raises:
            RuntimeError: If one or more targets fail. Successfully written
                          targets are NOT rolled back.
        """
        start = datetime.now()
        logger.info("Pipeline '%s' starting.", self.pipeline_name)

        sources_index = {s["name"]: s for s in self.config.get("sources", [])}
        results = []
        errors = []

        for target_cfg in self.config["targets"]:
            t_name = target_cfg.get("name", target_cfg.get("table", "<unnamed>"))
            try:
                # 1. Read (or reuse cached) source DataFrame
                df = self._get_source(sources_index, target_cfg["source"])

                # 2. Optional declarative column transforms
                transforms = target_cfg.get("transforms", [])
                if transforms:
                    df = self._apply_transforms(df, transforms)

                # 3. Bronze audit metadata columns
                df = self._add_bronze_metadata(df, target_cfg)

                # 4. Write to Delta table in Unity Catalog
                result = self._write_target(df, target_cfg)
                results.append(result)
                logger.info("[OK]     %-25s → %s", t_name, result["table"])

            except Exception as exc:
                logger.error("[FAILED] %s: %s", t_name, exc, exc_info=True)
                errors.append({"target": t_name, "error": str(exc), "status": "failed"})

        elapsed = (datetime.now() - start).total_seconds()
        logger.info(
            "Pipeline '%s' finished in %.1fs — %d succeeded, %d failed.",
            self.pipeline_name,
            elapsed,
            len(results),
            len(errors),
        )

        if errors:
            raise RuntimeError(
                f"Pipeline '{self.pipeline_name}' completed with {len(errors)} error(s): "
                + "; ".join(e["target"] for e in errors)
            )

        return results

    # -------------------------------------------------------------------------
    # Helpers
    # -------------------------------------------------------------------------

    def describe(self) -> dict:
        """Return a summary of the pipeline config (useful for debugging)."""
        return {
            "name": self.pipeline_name,
            "default_catalog": self.default_catalog,
            "default_schema": self.default_schema,
            "sources": [s["name"] for s in self.config.get("sources", [])],
            "targets": [
                {
                    "name": t.get("name"),
                    "table": self._resolve_full_table_name(t),
                    "mode": t.get("mode", "overwrite"),
                    "cluster_by": t.get("cluster_by", []),
                }
                for t in self.config.get("targets", [])
            ],
        }
