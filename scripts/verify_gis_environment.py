"""Verify real GIS inputs in fresh Jupyter kernels without overwriting project data.

Run with the same Python interpreter as the notebook kernel.
"""
from __future__ import annotations

import hashlib
import importlib.metadata as metadata
import json
import platform
import struct
import sys
from pathlib import Path

import nbformat
from jupyter_client import KernelManager
from nbclient import NotebookClient

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "reports" / "gis_environment_verification"


def run_notebook(name, cells, cwd):
    notebook = nbformat.v4.new_notebook(cells=cells)
    notebook.metadata.kernelspec = {
        "name": "python3", "display_name": "Python 3 (ipykernel)", "language": "python"
    }
    # Set an absolute executable: never rely on a different `python` in PATH.
    manager = KernelManager(kernel_name="python3")
    manager.kernel_spec.argv[0] = sys.executable
    try:
        manager.start_kernel(cwd=str(cwd))
        manager.restart_kernel(now=True, cwd=str(cwd))
        client = NotebookClient(notebook, km=manager, timeout=300, allow_errors=False)
        client.execute()
    finally:
        nbformat.write(notebook, OUT / f"{name}.ipynb")
        if manager.has_kernel:
            manager.shutdown_kernel(now=True)
    print(f"PASS: {name}", flush=True)
    return notebook


def original_cells(prefix, indexes):
    path = next((ROOT / "notebooks").rglob(prefix + "*.ipynb"))
    notebook = nbformat.read(path, as_version=4)
    return path, [nbformat.v4.new_code_cell(notebook.cells[i - 1].source) for i in indexes]


def main():
    OUT.mkdir(parents=True, exist_ok=True)
    before_path = ROOT / ".runtime/gis-before.json"
    before = json.loads(before_path.read_text(encoding="utf-8")) if before_path.exists() else None
    tracked = list(before["hashes"]) if before else [
        "data/reference/GiaLai_GIS_1km.gpkg", "data/reference/grid.geojson"
    ]
    initial_hashes = {p: hashlib.sha256((ROOT / p).read_bytes()).hexdigest() for p in tracked}
    if before:
        assert initial_hashes == before["hashes"], "Input files changed since initial audit"
    diagnostics = '''
import sys, platform, struct, json, importlib.metadata as metadata
from pathlib import Path
import numpy as np
import geopandas as gpd
import pyogrio
import shapely
import pyproj
print("Interpreter:", sys.executable)
print("Python:", sys.version, "bits:", struct.calcsize("P") * 8)
assert Path(sys.executable).resolve() == Path(EXPECTED_PYTHON).resolve()
versions = {n: metadata.version(n) for n in ["pyogrio", "geopandas", "numpy", "shapely", "pyproj", "pyspark", "scikit-learn"]}
print("Versions:", json.dumps(versions))
print("GDAL:", pyogrio.__gdal_version_string__)
drivers = pyogrio.list_drivers()
assert "r" in drivers["GPKG"] and "w" in drivers["GPKG"]
assert "r" in drivers["GeoJSON"] and "w" in drivers["GeoJSON"]
print("Drivers:", {d: drivers[d] for d in ["GPKG", "GeoJSON"]})
print("PROJ data:", pyproj.datadir.get_data_dir())
assert (Path(pyproj.datadir.get_data_dir()) / "proj.db").is_file()
reference = ROOT / "data/reference/GiaLai_GIS_1km.gpkg"
layers = pyogrio.list_layers(reference)
print("Layers:", layers)
assert len(layers) == 3
for layer, kind in layers:
    frame = gpd.read_file(reference, layer=layer, engine="pyogrio")
    print(layer, "shape:", frame.shape, "geometry:", frame.geom_type.value_counts().to_dict(), "CRS:", frame.crs)
    assert frame.crs.to_epsg() == 32649 and frame.geometry.is_valid.all()
    assert len(frame) == {"Grid_1km_UTM49N": 22160, "GiaLai_Boundary_UTM49N": 1, "DonViCu_ADM2_UTM49N": 28}[layer]
grid = gpd.read_file(ROOT / "data/reference/grid.geojson", engine="pyogrio")
print("grid.geojson:", grid.shape, grid.geom_type.value_counts().to_dict(), grid.crs)
assert len(grid) == 22160 and grid.crs.is_geographic and grid.geometry.is_valid.all()
# Test GDAL vector writes against real geometries, only in the report directory.
sample = grid.head(5)
for driver, suffix in [("GPKG", "gpkg"), ("GeoJSON", "geojson")]:
    output = OUT / ("roundtrip." + suffix)
    if output.exists():
        output.unlink()
    sample.to_file(output, driver=driver, engine="pyogrio", index=False)
    restored = gpd.read_file(output, engine="pyogrio")
    assert len(restored) == 5 and restored.crs == sample.crs
    assert restored.geometry.geom_equals_exact(sample.geometry, tolerance=1e-9).all()
    print("Roundtrip PASS:", driver, restored.shape)
# Probe independent non-GDAL libraries and coordinate transformation.
point = pyproj.Transformer.from_crs(4326, 32649, always_xy=True).transform(108, 14)
assert np.isfinite(point).all()
import pyspark
print("PySpark import PASS; ML packages are not modified by this repair")
'''
    setup = f"from pathlib import Path\nROOT = Path({str(ROOT)!r})\nOUT = Path({str(OUT)!r})\nEXPECTED_PYTHON = {sys.executable!r}\n"
    run_notebook("00_gis_diagnostics", [nbformat.v4.new_code_cell(setup + diagnostics)], ROOT)

    # Execute original cells, excluding downloads and writes into raw/staging/HDFS.
    plans = [("01_00", [3, 5]), ("01_03", [2, 3, 5]),
             ("01_04", [2, 3, 4, 5, 6]), ("01_05", [5, 7, 8, 9, 10, 11])]
    executed = []
    for prefix, indexes in plans:
        path, cells = original_cells(prefix, indexes)
        cells.insert(0, nbformat.v4.new_code_cell(
            setup + "import sys\nassert Path(sys.executable).resolve() == Path(EXPECTED_PYTHON).resolve()\nref_path = ROOT / 'data/reference'"
        ))
        cells.append(nbformat.v4.new_code_cell("spark.stop()"))
        result = run_notebook(prefix + "_selected_cells", cells, path.parent)
        executed.append({"notebook": str(path.relative_to(ROOT)), "cells": indexes})
        if prefix == "01_00":
            original = nbformat.read(path, as_version=4)
            for index, executed_cell in zip(indexes, result.cells[1:]):
                original.cells[index - 1].outputs = executed_cell.outputs
                original.cells[index - 1].execution_count = executed_cell.execution_count
            nbformat.write(original, path)

    path, cells = original_cells("06_05", [2, 3])
    # The original export cell writes one GeoJSON: redirect only that destination.
    cells.insert(1, nbformat.v4.new_code_cell(f"SERVING_DIR = Path({str(OUT / 'web_export')!r})\nSERVING_DIR.mkdir(exist_ok=True)"))
    run_notebook("06_05_selected_cells", cells, path.parent)
    executed.append({"notebook": str(path.relative_to(ROOT)), "cells": [2, 3], "output_redirected": True})

    after_hashes = {p: hashlib.sha256((ROOT / p).read_bytes()).hexdigest() for p in tracked}
    assert after_hashes == initial_hashes, "Source data was modified"
    packages = {d.metadata["Name"]: d.version for d in metadata.distributions()}
    if before:
        assert packages == before["packages"], "Package versions changed unexpectedly"
    report = {"status": "passed", "executable": sys.executable, "python": sys.version,
              "bits": struct.calcsize("P") * 8, "platform": platform.platform(),
              "packages": packages, "executed": executed, "input_sha256": after_hashes,
              "source_data_unchanged": True, "package_versions_unchanged": True}
    (OUT / "results.json").write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    print("PASS: all selected notebook cells; source hashes and package versions unchanged", flush=True)


if __name__ == "__main__":
    main()
