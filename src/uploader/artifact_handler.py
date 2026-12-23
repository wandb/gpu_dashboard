import wandb
import json
import os
import pandas as pd
import polars as pl
from pathlib import Path
from typing import List
from ..utils.config import CONFIG

TIMESTAMP_COLUMNS = ["created_at", "updated_at", "logged_at"]

class ArtifactHandler:
    @staticmethod
    def read_dataset() -> pl.DataFrame:
        """artifactからデータを読み込む"""
        with wandb.init(
            entity=CONFIG.dashboard.entity,
            project=CONFIG.dashboard.project,
            name="Read Dataset",
        ) as run:
            try:
                # 変数
                entity = CONFIG.dataset.entity
                project = CONFIG.dataset.project
                artifact_name = CONFIG.dataset.artifact_name
                wandb_dir = CONFIG.wandb_dir
                version = os.environ.get("WANDB_ARTIFACT_VERSION") or "latest"
                # ダウンロード
                artifact_path = f"{entity}/{project}/{artifact_name}:{version}"
                artifact = run.use_artifact(f"{artifact_path}")
                csv_name = f"{artifact_name}.csv"
                if csv_name in artifact.manifest.entries:
                    artifact_dir = Path(artifact.download(wandb_dir, path_prefix=csv_name))
                    df = pd.read_csv(artifact_dir / csv_name)
                else:
                    print(f"{csv_name} not found in {artifact_path}. Reading the W&B Table instead.")
                    df = artifact.get(artifact_name).get_dataframe()
                    # 上限行数ちょうどのTableは、保存時に切り捨てられた可能性がある
                    if len(df) == wandb.Table.MAX_ARTIFACT_ROWS:
                        raise ValueError(f"The table in {artifact_path} may be truncated at {len(df)} rows.")
                old_runs_df = ArtifactHandler.normalize_dates(df)
            except Exception as e:
                print(e)
                old_runs_df = pl.DataFrame()
            finally:
                return old_runs_df

    @staticmethod
    def normalize_dates(df: pd.DataFrame) -> pl.DataFrame:
        """CSVとTableのどちらから読んでも、日時をタイムゾーン無しの同じ型に揃える"""
        columns = ["date", *TIMESTAMP_COLUMNS]
        df = df.assign(**{
            col: pd.to_datetime(df[col], format="ISO8601", utc=True).dt.tz_localize(None)
            for col in columns
        })
        return pl.from_pandas(df).with_columns(
            pl.col("date").cast(pl.Date),
            pl.col(TIMESTAMP_COLUMNS).cast(pl.Datetime("us")),
        )
    
    @staticmethod
    def update_dataset(all_runs_df: pl.DataFrame, date_range: List[str]) -> None:
        with wandb.init(
            entity=CONFIG.dashboard.entity,
            project=CONFIG.dashboard.project,
            name=f"Update_{date_range[1]}",
        ) as run:
            filename = CONFIG.dataset.artifact_name
            csv_path = f"{CONFIG.wandb_dir}/{filename}.csv"
            all_runs_df.write_csv(csv_path)
            artifact = wandb.Artifact(
                name=filename,
                type="dataset",
            )
            artifact.add_file(local_path=csv_path)
            # 既定の上限（20万行）を超えた行は切り捨てられるため、全行が入るように広げる
            wandb.Table.MAX_ARTIFACT_ROWS = max(wandb.Table.MAX_ARTIFACT_ROWS, len(all_runs_df))
            artifact.add(wandb.Table(dataframe=all_runs_df.to_pandas()), filename)
            run.log_artifact(artifact)
