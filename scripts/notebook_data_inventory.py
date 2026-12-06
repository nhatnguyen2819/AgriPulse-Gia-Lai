"""Inventory actual audit datasets and report missing values, keys and IQR counts."""
import json
import math
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from PIL import Image

ROOT = Path(__file__).resolve().parents[1]
WORK = ROOT / ".runtime/notebook_audit_workspace"
OUT = ROOT / "reports/notebook_audit"


def table_quality(frame):
    keys = []
    names = frame.column_names
    if "grid_id" in names:
        keys = ["grid_id"] + [c for c in ["crop_id", "sowing_month", "year_month"] if c in names]
    elif "climate_cell_id" in names and "year_month" in names:
        keys = ["climate_cell_id", "year_month"]
    elif "station_id" in names and "time_iso" in names:
        keys = ["station_id", "time_iso"]
    result = {"rows": frame.num_rows, "columns": frame.num_columns,
              "schema": {f.name: str(f.type) for f in frame.schema},
              "nulls": {name: frame[name].null_count for name in names}, "numeric": {}}
    if keys:
        counts = frame.select(keys).group_by(keys).aggregate([([], "count_all")])["count_all"]
        result.update(candidate_key=keys, duplicate_key_rows=frame.num_rows-len(counts),
                      null_key_values=sum(frame[k].null_count for k in keys))
    for field in frame.schema:
        if not (pa.types.is_integer(field.type) or pa.types.is_floating(field.type)):
            continue
        values = frame[field.name]
        valid = pc.filter(values, pc.is_finite(values))
        q = pc.quantile(valid, q=[0.25, 0.5, 0.75]).to_pylist() if len(valid) else [None]*3
        numeric = {"finite": len(valid), "nan_or_inf": len(pc.drop_null(values))-len(valid),
                   "min": pc.min(valid).as_py(), "max": pc.max(valid).as_py(),
                   "q1": q[0], "median": q[1], "q3": q[2]}
        if q[0] is not None:
            iqr = q[2]-q[0]
            mask = pc.or_(pc.less(valid, q[0]-1.5*iqr), pc.greater(valid, q[2]+1.5*iqr))
            numeric["iqr_outliers"] = pc.sum(pc.cast(mask, pa.int64())).as_py()
        result["numeric"][field.name] = numeric
    return result


def main():
    inventory, quality = [], {}
    parquet_dirs = {p for p in (WORK/'data').rglob('*.parquet') if p.is_dir()}
    candidates = sorted([p for p in (WORK/'data').rglob('*')
                         if (p.is_file() or p in parquet_dirs)
                         and not any(parent in parquet_dirs for parent in p.parents)
                         and not p.name.startswith('.')])
    for path in candidates:
        relative = str(path.relative_to(WORK))
        files = [p for p in path.rglob('*') if p.is_file()] if path.is_dir() else [path]
        row = {"dataset": relative, "files": len(files), "bytes": sum(f.stat().st_size for f in files), "status": "OK"}
        try:
            suffix = path.suffix.lower()
            table = None
            if suffix == '.parquet':
                table = pq.read_table(path)
            elif suffix == '.csv':
                table = pa.Table.from_pandas(pd.read_csv(path), preserve_index=False)
            elif suffix == '.xlsx':
                sheets = pd.read_excel(path, sheet_name=None)
                row['sheets'] = {name: {'rows': len(df), 'columns': len(df.columns)} for name,df in sheets.items()}
            elif suffix in ['.gpkg','.geojson']:
                import geopandas as gpd
                import pyogrio
                layers = pyogrio.list_layers(path)
                row['layers'] = {}
                for layer,_ in layers:
                    data = gpd.read_file(path, layer=layer, engine='pyogrio')
                    row['layers'][layer] = {'rows':len(data), 'columns':len(data.columns), 'crs':str(data.crs),
                        'geometry':data.geom_type.value_counts().to_dict(), 'invalid':int((~data.is_valid).sum())}
            elif suffix in ['.tif','.tiff']:
                with Image.open(path) as image:
                    row.update(pixels=list(image.size),mode=image.mode,frames=getattr(image,'n_frames',1))
            elif suffix == '.json':
                data=json.loads(path.read_text(encoding='utf-8-sig'))
                row['top_level_items']=len(data) if isinstance(data,(dict,list)) else None
            if table is not None:
                result=table_quality(table)
                row.update(rows=result['rows'],columns=result['columns'])
                quality[relative]=result
        except Exception as error:
            # A failed inspection is persisted as ERROR, never counted as verified.
            row.update(status='ERROR',error=str(error))
        inventory.append(row)
        (OUT/'data_inventory.json').write_text(json.dumps(inventory,ensure_ascii=False,indent=2),encoding='utf-8')
        (OUT/'data_quality.json').write_text(json.dumps(quality,ensure_ascii=False,indent=2,default=str),encoding='utf-8')
    print('Inventoried datasets:',len(inventory),'errors:',sum(r['status']=='ERROR' for r in inventory),flush=True)


if __name__=='__main__':
    main()
