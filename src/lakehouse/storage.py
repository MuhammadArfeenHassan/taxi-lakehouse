"""Where tables live, so the pipeline code never has to care.

Two ways to name tables:

* ``mode="catalog"``: Unity Catalog tables on Databricks, ``location="<catalog>.<schema>"``.
* ``mode="path"``: folders under ``location`` on disk (local runs and tests).

Two formats:

* ``"delta"``: Delta Lake. Partition replacement uses ``replaceWhere``, so reprocessing
  a month swaps exactly that month in one transaction.
* ``"parquet"``: plain Parquet with dynamic partition overwrite. Same behavior for the
  pipeline's purposes, with no extra jars, which is why the tests use it. Only with
  ``mode="path"``.
"""

from __future__ import annotations

import os
from dataclasses import dataclass

from pyspark.sql import DataFrame, SparkSession


@dataclass
class Storage:
    spark: SparkSession
    location: str
    mode: str = "path"  # "path" or "catalog"
    table_format: str = "delta"  # "delta" or "parquet"

    def __post_init__(self):
        if self.mode not in ("path", "catalog"):
            raise ValueError("mode must be 'path' or 'catalog'")
        if self.table_format not in ("delta", "parquet"):
            raise ValueError("table_format must be 'delta' or 'parquet'")
        if self.mode == "catalog" and self.table_format != "delta":
            raise ValueError("catalog tables must be delta")

    # -- naming -------------------------------------------------------------
    def ref(self, table: str) -> str:
        """Folder path (path mode) or fully qualified table name (catalog mode)."""
        if self.mode == "catalog":
            return f"{self.location}.{table}"
        return os.path.join(self.location, table)

    def exists(self, table: str) -> bool:
        if self.mode == "catalog":
            return self.spark.catalog.tableExists(self.ref(table))
        path = self.ref(table)
        if self.table_format == "delta":
            return os.path.isdir(os.path.join(path, "_delta_log"))
        return os.path.isdir(path) and any(
            name.endswith(".parquet") or "=" in name for name in os.listdir(path)
        )

    # -- reading ------------------------------------------------------------
    def read(self, table: str) -> DataFrame:
        if self.mode == "catalog":
            return self.spark.read.table(self.ref(table))
        if self.table_format == "delta":
            return self.spark.read.format("delta").load(self.ref(table))
        # Months written at different times can have different columns (schema drift).
        return self.spark.read.option("mergeSchema", "true").parquet(self.ref(table))

    # -- writing ------------------------------------------------------------
    def overwrite(self, df: DataFrame, table: str) -> None:
        """Replace the whole table (used for gold tables and small dimensions)."""
        w = df.write.mode("overwrite")
        if self.table_format == "delta":
            w = w.format("delta").option("overwriteSchema", "true")
            self._save(w, table)
        else:
            w.parquet(self.ref(table))

    def append(self, df: DataFrame, table: str) -> None:
        """Add rows (used for the data-quality log)."""
        w = df.write.mode("append")
        if self.table_format == "delta":
            self._save(w.format("delta").option("mergeSchema", "true"), table)
        else:
            w.parquet(self.ref(table))

    def replace_partitions(self, df: DataFrame, table: str, partition_col: str, values: list[str]) -> None:
        """Swap out exactly the partitions in ``values`` and leave the rest of the table alone.

        This is what makes reruns safe: processing January twice replaces January,
        it never adds a second copy of it.
        """
        if not values:
            return
        if not self.exists(table):
            w = df.write.mode("overwrite").partitionBy(partition_col)
            if self.table_format == "delta":
                self._save(w.format("delta"), table)
            else:
                w.parquet(self.ref(table))
            return

        if self.table_format == "delta":
            quoted = ", ".join("'" + v.replace("'", "''") + "'" for v in values)
            w = (
                df.write.format("delta")
                .mode("overwrite")
                .option("replaceWhere", f"{partition_col} IN ({quoted})")
                .option("mergeSchema", "true")
            )
            self._save(w, table)
        else:
            # Dynamic mode only replaces partitions that appear in df. A month whose
            # rows were all filtered out would keep its old files, so delete it first.
            for v in values:
                part = os.path.join(self.ref(table), f"{partition_col}={v}")
                if os.path.isdir(part) and df.filter(df[partition_col] == v).limit(1).count() == 0:
                    _rmtree(part)
            self.spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
            try:
                df.write.mode("overwrite").partitionBy(partition_col).parquet(self.ref(table))
            finally:
                self.spark.conf.set("spark.sql.sources.partitionOverwriteMode", "static")

    def _save(self, writer, table: str) -> None:
        if self.mode == "catalog":
            writer.saveAsTable(self.ref(table))
        else:
            writer.save(self.ref(table))


def _rmtree(path: str) -> None:
    import shutil

    shutil.rmtree(path, ignore_errors=True)
