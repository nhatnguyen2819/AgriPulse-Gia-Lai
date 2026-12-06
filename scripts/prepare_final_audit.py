"""Apply narrowly scoped scientific fixes before the existing notebook runner reaches ML."""
from pathlib import Path
import nbformat

ROOT = Path(__file__).resolve().parents[1]


def main():
    path = next((ROOT / 'notebooks/04_machine_learning').glob('04_04*'))
    nb = nbformat.read(path, as_version=4)
    for cell in nb.cells:
        if cell.cell_type != 'code':
            continue
        source = cell.source
        source = source.replace('df_clean = df_raw.na.fill({\n    "maize_potential_yield_kgha": 0.0,\n    "peanut_potential_yield_kgha": 0.0\n})',
            'df_clean = df_raw.filter(fn.col("maize_potential_yield_kgha").isNotNull() & fn.col("peanut_potential_yield_kgha").isNotNull())\nprint("Excluded missing targets:", df_raw.count() - df_clean.count())')
        source = source.replace('scaler_model = scaler.fit(df_assembled)\ndf_features = scaler_model.transform(df_assembled)\n\ntrain_df, test_df = df_features.randomSplit([0.8, 0.2], seed=42)',
            'train_raw, test_raw = df_assembled.randomSplit([0.8, 0.2], seed=42)\nassert train_raw.select("grid_id").intersect(test_raw.select("grid_id")).count() == 0\nscaler_model = scaler.fit(train_raw)\ntrain_df, test_df = scaler_model.transform(train_raw), scaler_model.transform(test_raw)\ndf_features = scaler_model.transform(df_assembled)')
        cell.source = source
    nbformat.write(nb, path)
    print('ML: removed fabricated target filling; scaler fitted to training split only. Algorithms, seeds, hyperparameters unchanged.')
    # NASA metadata in the raw JSON declares PRECTOTCORR in mm/day.
    path = next((ROOT / 'notebooks/04_machine_learning').glob('04_03*'))
    nb = nbformat.read(path, as_version=4)
    for cell in nb.cells:
        if cell.cell_type == 'code' and 'df_monthly_clim = df_nasa.groupBy' in cell.source:
            cell.source = cell.source.replace('df_monthly_clim = df_nasa.groupBy',
                'df_nasa = df_nasa.withColumn("precip_month_total_mm", fn.col("PRECTOTCORR") * fn.dayofmonth(fn.last_day(fn.make_date(fn.col("year"), fn.col("month"), fn.lit(1)))))\n\ndf_monthly_clim = df_nasa.groupBy')
            cell.source = cell.source.replace('fn.avg("PRECTOTCORR") * 30.4', 'fn.avg("precip_month_total_mm")').replace('fn.stddev("PRECTOTCORR") * 30.4', 'fn.stddev("precip_month_total_mm")')
    nbformat.write(nb, path)
    path = next((ROOT / 'notebooks/03_data_preparation').glob('03_04*'))
    nb = nbformat.read(path, as_version=4)
    for cell in nb.cells:
        if cell.cell_type == 'code' and 'df_climate_normals = df_climate_raw.groupBy' in cell.source:
            cell.source = cell.source.replace('df_climate_normals = df_climate_raw.groupBy',
                'df_precip_years = (df_climate_raw.withColumn("precip_month_total_mm", fn.col("PRECTOTCORR") * fn.dayofmonth(fn.last_day(fn.make_date(fn.col("year"), fn.col("month"), fn.lit(1))))).groupBy("climate_cell_id", "year").agg(fn.sum("precip_month_total_mm").alias("precip_year_mm"), fn.countDistinct("month").alias("months_available")))\nassert df_precip_years.filter(fn.col("months_available") != 12).count() == 0\ndf_precip_normals = df_precip_years.groupBy("climate_cell_id").agg(fn.round(fn.avg("precip_year_mm"), 1).alias("climate_precip_annual_mm"))\n\ndf_climate_normals = df_climate_raw.groupBy')
            cell.source = cell.source.replace('        fn.round(fn.avg("PRECTOTCORR") * 365.25, 1).alias("climate_precip_annual_mm"),\n', '')
            cell.source = cell.source.replace('df_climate_normals.show(13, truncate=False)', 'df_climate_normals = df_climate_normals.join(df_precip_normals, "climate_cell_id")\ndf_climate_normals.show(13, truncate=False)')
    nbformat.write(nb, path)
    print('Precipitation: calendar month lengths and sum of 12 months per year; original raw values preserved.')


if __name__ == '__main__':
    main()
