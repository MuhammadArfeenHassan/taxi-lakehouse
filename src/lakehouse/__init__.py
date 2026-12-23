"""NYC taxi lakehouse: bronze -> silver -> gold with data-quality checks, on Delta Lake (Databricks) or Parquet (local tests)."""

from .pipeline import PipelineResult, run_pipeline
from .quality import DataQualityError
from .storage import Storage

__all__ = ["run_pipeline", "PipelineResult", "Storage", "DataQualityError"]
