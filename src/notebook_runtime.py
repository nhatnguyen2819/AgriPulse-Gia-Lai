"""Explicit project and HDFS locations for reproducible notebook execution."""
import os
import subprocess
from pathlib import Path
from urllib.parse import urlsplit

SOURCE_ROOT = Path(__file__).resolve().parents[1]
PROJECT_ROOT = Path(os.environ.get("AGRIPULSE_PROJECT_ROOT", SOURCE_ROOT)).resolve()
def hdfs_default_root():
    if os.name == "nt":
        # Windows localhost:9000 can belong to a Jupyter/Python process.
        # Discover WSL's address instead of changing or killing that process.
        addresses = subprocess.check_output(
            ["wsl", "-d", "Ubuntu", "--", "hostname", "-I"], text=True, timeout=15
        ).split()
        if not addresses:
            raise RuntimeError("Không xác định được IP WSL cho HDFS")
        return f"hdfs://{addresses[0]}:9000/agripulse"
    return "hdfs://localhost:9000/agripulse"


HDFS_ROOT = (os.environ["AGRIPULSE_HDFS_ROOT"] if "AGRIPULSE_HDFS_ROOT" in os.environ else hdfs_default_root()).rstrip("/")
HDFS_PATH = urlsplit(HDFS_ROOT).path
os.environ.setdefault("HADOOP_USER_NAME", os.environ.get("AGRIPULSE_HDFS_USER", "nguyen"))
if os.name == "nt":
    native_dir = Path(os.environ.get("HADOOP_HOME", r"D:\hadoop")) / "bin"
    if (native_dir / "hadoop.dll").is_file():
        options = os.environ.get("SPARK_SUBMIT_OPTS", "")
        if "-Djava.library.path=" not in options:
            native_path = native_dir.as_posix()
            os.environ["SPARK_SUBMIT_OPTS"] = (
                options + f' -Djava.library.path="{native_path}"'
            )


def wsl_path(path):
    path = Path(path).resolve()
    if path.drive:
        return "/mnt/" + path.drive[0].lower() + "/" + path.as_posix().split(":/", 1)[1]
    return path.as_posix()


def sync_serving_hdfs():
    """Replace derived serving datasets, avoiding duplicate Spark part files."""
    serving = PROJECT_ROOT / "data/serving"
    remote = HDFS_PATH + "/serving"
    cli = ["wsl", "-d", "Ubuntu", "--", "/home/nguyen/bigdata/hadoop/bin/hdfs", "dfs"]
    subprocess.run(cli + ["-mkdir", "-p", remote], check=True)
    for source in sorted(serving.iterdir()):
        if source.name.startswith("."):
            continue
        target = remote + "/" + source.name
        assert target.startswith(remote + "/") and source.name not in (".", "..")
        if source.is_dir():
            subprocess.run(cli + ["-rm", "-r", "-f", target], check=True)
        subprocess.run(cli + ["-put", "-f", wsl_path(source), remote], check=True)


def update_catalog_entries(catalog_path, entries):
    """Upsert metadata measured from current files, preserving source provenance."""
    import pandas as pd
    import pyarrow.dataset as ds
    from datetime import datetime
    from zoneinfo import ZoneInfo
    catalog_path = Path(catalog_path)
    catalog = pd.read_csv(catalog_path)
    for original in entries:
        entry = dict(original)
        target = PROJECT_ROOT / entry["file_name"]
        if not target.exists():
            raise FileNotFoundError(f"Catalog points to missing output: {target}")
        files = [p for p in target.rglob("*") if p.is_file()] if target.is_dir() else [target]
        entry["file_size_bytes"] = sum(p.stat().st_size for p in files)
        entry["record_count"] = ds.dataset(target, format="parquet").count_rows()
        entry["processing_timestamp"] = datetime.now(ZoneInfo("Asia/Ho_Chi_Minh")).isoformat()
        name = entry["file_name"]
        if (any(key in name for key in ["nso_statistics", "agricultural_prices"]) and "official" not in name):
            entry["collection_status"] = "UNVERIFIED_LEGACY_SYNTHETIC"
            entry["notes"] = "Legacy generated from base values/factors; source observations not independently verified. Technical reuse only."
        if "infrastructure_osm" in name:
            entry["collection_status"] = "APPROXIMATE_HAND_ENTERED_NODES"
            entry["notes"] = "Distances to hand-entered approximate nodes; not a verified downloaded OSM network."
        catalog = catalog[catalog["source_name"] != entry["source_name"]]
        catalog = pd.concat([catalog, pd.DataFrame([entry])], ignore_index=True)
    catalog.to_csv(catalog_path, index=False, encoding="utf-8-sig")
    print("Catalog updated from actual file sizes/row counts:", len(entries), "entries")
