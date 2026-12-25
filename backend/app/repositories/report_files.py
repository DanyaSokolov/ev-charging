"""Files of the batch report on the data volume (DPC lab 4): Parquet datasets, run folders, the pointer.

    /data/datasets/<name>/{history,stations}   input, written by tools/generator/generate_history.py
    /data/reports/<name>/runs/<run>/           one folder per Spark job: Parquet + _meta.json + _plan.txt
    /data/reports/<name>/current.json          the pointer to the published run (replaced atomically)

Apache Arrow reads the Parquet files in this process: the reference of the report needs no Spark.
Blocking calls: services run them in a thread.
"""

import json
from pathlib import Path

import pyarrow.compute as pc
import pyarrow.dataset as ds

from ..core import config
from ..domain.report import row_key

DATA = Path(config.DATA_DIR)


def dataset_paths(dataset: str) -> tuple[Path, Path] | None:
    """(history, stations) folders of a dataset, or None when it has not been generated."""
    base = DATA / "datasets" / dataset
    if (base / "history").is_dir() and (base / "stations").is_dir():
        return base / "history", base / "stations"
    return None


def pointer(dataset: str) -> Path:
    return DATA / "reports" / dataset / "current.json"


def run_folder(dataset: str, run: str) -> Path:
    return DATA / "reports" / dataset / "runs" / run


def dataset_stamp(dataset: str) -> float:
    """Changes when the dataset is generated again: the key of the reference cache."""
    facts, dim = dataset_paths(dataset)
    return max(path.stat().st_mtime for path in [*facts.glob("*.parquet"), *dim.glob("*.parquet")])


def read_rows(folder: Path) -> list[dict]:
    rows = ds.dataset(str(folder), format="parquet", exclude_invalid_files=True).to_table().to_pylist()
    return sorted(rows, key=row_key)


def read_meta(folder: Path) -> dict | None:
    meta = folder / "_meta.json"
    return json.loads(meta.read_text(encoding="utf-8")) if meta.exists() else None


def read_plan(folder: Path) -> str:
    return (folder / "_plan.txt").read_text(encoding="utf-8")


def published_run(dataset: str) -> dict | None:
    """What the pointer says: {run, path, published_at}; None before the first publication."""
    file = pointer(dataset)
    return json.loads(file.read_text(encoding="utf-8")) if file.exists() else None


def station_zones(dataset: str) -> dict[str, str]:
    _, dim = dataset_paths(dataset)
    table = ds.dataset(str(dim), format="parquet").to_table(columns=["station_id", "zone"])
    return {row["station_id"]: row["zone"] for row in table.to_pylist()}


def history_groups(dataset: str) -> list[dict]:
    """Counts and integer sums of the history by (station_id, hour), computed by Arrow."""
    facts, _ = dataset_paths(dataset)
    table = ds.dataset(str(facts), format="parquet").to_table(
        columns=["station_id", "start", "minutes", "energy_wh", "amount_minor"]
    )
    table = table.append_column("hour", pc.floor_temporal(table["start"], unit="hour"))
    groups = table.group_by(["station_id", "hour"]).aggregate(
        [("energy_wh", "count"), ("energy_wh", "sum"), ("amount_minor", "sum"), ("minutes", "sum")]
    )
    return [
        {
            "station_id": group["station_id"],
            "hour": group["hour"].strftime("%Y-%m-%dT%H:%M:%SZ"),
            "sessions": group["energy_wh_count"],
            "energy_wh": group["energy_wh_sum"],
            "amount_minor": group["amount_minor_sum"],
            "minutes": group["minutes_sum"],
        }
        for group in groups.to_pylist()
    ]
