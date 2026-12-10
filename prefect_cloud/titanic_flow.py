"""Prefect orchestration for the existing Titanic analysis pipeline."""

import os
import shutil
import subprocess
import sys
from pathlib import Path

import pandas as pd
from prefect import flow, get_run_logger, runtime, task

ROOT = Path(__file__).resolve().parents[1]
SCHEDULE = "*/2 * * * *"
CHARTS = (
    "correlation_heatmap.png",
    "categorical_survival_countplots.png",
    "age_group_survival.png",
    "survival_countplot.png",
    "age_histogram.png",
    "age_vs_survival.png",
    "fare_vs_age.png",
    "feature_importance.png",
)


@task(name="stage-input")
def stage_input(run_dir: Path) -> None:
    logger = get_run_logger()
    (run_dir / "scripts").mkdir(parents=True)
    (run_dir / "data").mkdir()
    shutil.copy2(ROOT / "scripts" / "data_pipeline.py", run_dir / "scripts")
    shutil.copy2(ROOT / "data" / "titanic.csv", run_dir / "data")
    logger.info("Staged the pipeline and Titanic CSV in %s", run_dir)


@task(name="preprocess-and-eda")
def preprocess_and_eda(run_dir: Path) -> None:
    logger = get_run_logger()
    env = os.environ.copy()
    env["PYTHONUTF8"] = "1"
    env["TITANIC_DATA_SOURCE"] = "staged"
    result = subprocess.run(
        [sys.executable, str(run_dir / "scripts" / "data_pipeline.py")],
        cwd=run_dir,
        env=env,
        text=True,
        encoding="utf-8",
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        check=False,
    )
    for line in result.stdout.splitlines():
        logger.info("%s", line)
    if result.returncode:
        raise RuntimeError(f"Titanic analysis exited with code {result.returncode}")


@task(name="validate-outputs")
def validate_outputs(run_dir: Path) -> dict:
    data = run_dir / "data"
    required = ("titanic.csv", "titanic_cleaned.csv", "pipeline_log.txt", *CHARTS)
    missing = [name for name in required if not (data / name).is_file() or (data / name).stat().st_size == 0]
    if missing:
        raise FileNotFoundError(f"Pipeline output missing: {', '.join(missing)}")
    cleaned = pd.read_csv(data / "titanic_cleaned.csv")
    if cleaned.empty or cleaned.isna().any().any():
        raise ValueError("The cleaned dataset is empty or contains missing values")
    result = {"records": len(cleaned), "charts": len(CHARTS), "output_dir": str(data)}
    get_run_logger().info("Validated output: %s", result)
    return result


@flow(name="titanic-data-pipeline")
def titanic_pipeline() -> dict:
    run_id = runtime.flow_run.id
    if not run_id:
        raise RuntimeError("Prefect did not provide a flow run ID")
    output_root = Path(os.environ.get("TITANIC_OUTPUT_DIR", ROOT / ".prefect-output")).expanduser()
    run_dir = output_root.resolve() / str(run_id)
    stage_input(run_dir)
    preprocess_and_eda(run_dir)
    return validate_outputs(run_dir)


if __name__ == "__main__":
    titanic_pipeline.serve(
        name="titanic-two-minute",
        cron=SCHEDULE,
        limit=1,
        pause_on_shutdown=True,
    )
