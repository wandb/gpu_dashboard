import polars as pl
import wandb
import json
from pathlib import Path
from ..utils.config import CONFIG
from ..uploader.artifact_handler import ArtifactHandler

RUN_COLUMNS = [
    "date", "company_name", "project", "run_id", "user_name", "tags",
    "created_at", "updated_at", "state", "duration_hour", "gpu_count",
    "average_gpu_utilization", "average_gpu_memory",
    "max_gpu_utilization", "max_gpu_memory", "host_name", "logged_at",
]

class DataProcessor:
    @staticmethod
    def combine_df(new_runs_df: pl.DataFrame, old_runs_df: pl.DataFrame) -> pl.DataFrame:
        if new_runs_df.is_empty():
            print("No new runs found. Keeping the existing dataset unchanged.")
            if old_runs_df.is_empty():
                return pl.DataFrame()
            return old_runs_df.pipe(DataProcessor.set_schema)

        if old_runs_df.is_empty():
            all_runs_df = new_runs_df.clone()
        else:
            all_runs_df = (
                pl.concat((new_runs_df.pipe(DataProcessor.set_schema), old_runs_df.pipe(DataProcessor.set_schema)))
                .sort(["logged_at"], descending=True)
                .unique(["date", "company_name", "project", "run_id"], keep="first")
                .sort(["run_id", "project"])
                .sort(["date"], descending=True)
                .sort(["company_name"])
            )
        return all_runs_df

    @staticmethod
    def set_schema(df: pl.DataFrame) -> pl.DataFrame:
        """Dataframeのdata型をcastし、列の順番を揃える"""
        if "user_name" not in df.columns:
            df = df.with_columns(pl.lit("unknown").alias("user_name"))
        return df.with_columns(
            pl.col("run_id").cast(pl.Utf8),
            pl.col("duration_hour").cast(pl.Float64),
            pl.col("gpu_count").cast(pl.Int64),
            pl.col("average_gpu_utilization").cast(pl.Float64),
            pl.col("average_gpu_memory").cast(pl.Float64),
            pl.col("max_gpu_utilization").cast(pl.Float64),
            pl.col("max_gpu_memory").cast(pl.Float64),
        ).select(RUN_COLUMNS)
