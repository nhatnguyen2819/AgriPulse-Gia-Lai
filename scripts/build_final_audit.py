"""Compile measured data, notebook outputs, source excerpts and limitations.

Never infer a successful run from an old notebook output. The run log determines
which notebook states belong to this invocation. Raw/reference are read only.
"""
from __future__ import annotations
import base64
import calendar
import csv
import hashlib
import json
import re
import sys
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import nbformat
import numpy as np
import pandas as pd
import pyarrow.parquet as pq
from pypdf import PdfReader

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT/'reports/final_audit'
E = OUT/'evidence'
WORK = ROOT/'.runtime/notebook_audit_workspace'
FEATURES = ['elevation_m','slope_deg','soil_ph_clean','soil_sand_pct','soil_clay_pct',
            'soil_soc_g_kg','climate_precip_annual_mm','climate_temp_annual_mean_c','climate_solar_rad_mj_m2_day']


def read(path, default=None):
    return json.loads(path.read_text(encoding='utf-8-sig')) if path.exists() else default


def csvwrite(name, rows, fields=None):
    fields = fields or list(dict.fromkeys(k for row in rows for k in row))
    with (OUT/name).open('w',encoding='utf-8-sig',newline='') as f:
        w=csv.DictWriter(f, fieldnames=fields or ['status']); w.writeheader(); w.writerows(rows)


def mdtable(rows, fields):
    def s(v): return str(v).replace('|','/').replace('\n',' ')[:350]
    return '\n'.join(['| '+' | '.join(fields)+' |','|'+'|'.join(['---']*len(fields))+'|']+
                     ['| '+' | '.join(s(r.get(k,'')) for k in fields)+' |' for r in rows])


def frame(name):
    return pq.read_table(WORK/'data'/name).to_pandas()


def digest(path):
    h=hashlib.sha256()
    with path.open('rb') as f:
        for block in iter(lambda:f.read(1024*1024), b''): h.update(block)
    return h.hexdigest()


def unit_source(name):
    units = [('kgha','kg/ha'),('_pct','%'),('_pH','pH'),('_ph','pH'),('soil_ph','pH'),
        ('g_cm3','g/cm³'),('cmolc_kg','cmol(+)/kg'),('g_kg','g/kg'),('_mm','mm'),
        ('mj_m2_day','MJ/m²/ngày'),('_km','km'),('_deg','độ'),('_lon','độ kinh'),('_lat','độ vĩ'),
        ('_mean_c','°C'),('_max_c','°C'),('_min_c','°C'),('_ms','m/s'),('elevation_m','m')]
    unit = next((u for token,u in units if token in name), 'không đơn vị / xem metadata')
    source = ('GAEZ v5, năng suất tiềm năng' if 'yield' in name or 'fao' in name else
        'NASA POWER MERRA-2' if 'climate' in name else
        'SoilGrids' if 'soil' in name else 'DEM' if 'elevation' in name or 'slope' in name else
        'Nút hạ tầng nhập tay, chưa xác minh OSM' if any(t in name for t in ['dist_','logistics','irrigation']) else
        'GIS / quy trình tích hợp')
    return unit,source


def notebooks():
    state=read(ROOT/'reports/notebook_audit/state.json',{'notebooks':{}})['notebooks']
    raw_runlog=(E/'notebook-run.log').read_bytes()
    runlog=raw_runlog.decode('utf-16' if raw_runlog.startswith((b'\xff\xfe',b'\xfe\xff')) else 'utf-8-sig',errors='replace')
    rows=[]; sections={}; alltext=''; code={}
    for path in sorted((ROOT/'notebooks').rglob('*.ipynb')):
        row=dict(state.get(str(path.relative_to(ROOT)),{}))
        if 'START '+path.stem not in runlog:
            row['status']='NOT_RUN_CURRENT'
        elif not re.search(r'(?:PASS|FAIL) '+re.escape(path.stem)+r' ',runlog):
            row['status']='RUNNING_CURRENT'
        nb=nbformat.read(path,as_version=4)
        stem=path.stem
        texts=[]; sources=[]
        for i,c in enumerate(nb.cells,1):
            if c.cell_type=='code': sources.append(f'# CELL {i}\n'+c.source)
            for oi,o in enumerate(c.get('outputs',[])):
                if o.output_type=='stream': texts.append(o.text)
                elif o.output_type=='error': texts.append(o.ename+': '+o.evalue)
                else:
                    if 'text/plain' in o.get('data',{}): texts.append(o.data['text/plain'])
                    if 'image/png' in o.get('data',{}) and row.get('status')=='PASS':
                        (OUT/'figures'/f'{stem}_cell{i}_{oi}.png').write_bytes(base64.b64decode(o.data['image/png']))
        text='\n'.join(texts)
        (E/(stem+'.txt')).write_text(text,encoding='utf-8')
        (E/'current_sources'/(stem+'.py')).write_text('\n\n'.join(sources),encoding='utf-8')
        code[stem]='\n\n'.join(sources)
        rows.append({'notebook':str(path.relative_to(ROOT)),'status':row.get('status','UNKNOWN'),
            'seconds':row.get('seconds',''),'failed_cell':row.get('failed_cell',''),
            'error':row.get('error','')[-1600:],'output':f'evidence/{stem}.txt'})
        headers='\n'.join(c.source for c in nb.cells if c.cell_type=='markdown')
        # Each notebook is a unit of work with the requested ten evidence fields.
        section=f'### {stem}\n\n'
        section+=f'1. **Công việc:** {headers.splitlines()[0] if headers else stem}.\n'
        section+='2. **Công cụ/kỹ thuật:** xem import, Spark API và truy vấn trong mã thực tế dưới đây.\n'
        section+='3. **Cơ sở lý thuyết:** đối chiếu Bài 4–7 và bảng trang PDF ở báo cáo tổng hợp; không xác nhận số trang BTH9 khi thiếu tài liệu.\n'
        section+='4. **Thao tác:** Run All từ đầu trong kernel riêng; kiểm tra ngoại lệ, lưu output; dùng bản sao dữ liệu.\n'
        excerpt=next((c.source for c in nb.cells if c.cell_type=='code' and 'Resolve project paths' not in c.source),sources[-1] if sources else '')
        section+='5. **Mã nguồn thực tế:**\n\n```python\n'+excerpt[:2500]+'\n```\n\n'
        section+=f'6. **Đầu vào/đầu ra:** các lệnh read/write trong [toàn bộ mã](evidence/current_sources/{stem}.py); kích thước thực ở `data_inventory.csv`.\n'
        section+=f'7. **Kết quả:** `{row.get("status")}`, {row.get("seconds","?")} giây; [output đầy đủ](evidence/{stem}.txt).\n'
        section+='8. **Vấn đề giải quyết:** '+(headers[0:1000].replace('\n',' ') if headers else 'Kiểm chứng bước tương ứng của pipeline hiện có.')+'\n'
        section+='9. **Đánh giá:** PASS chỉ xác nhận chạy hết cell; nguồn chưa xác minh và đầu vào baseline vẫn phải đọc cùng giới hạn chung.\n'
        section+=f'10. **Minh chứng:** [notebook](../../{path.relative_to(ROOT).as_posix()}), output và mã liên kết ở trên.\n\n'
        sections.setdefault(stem[:2],[]).append(section)
        if row.get('status')=='PASS': alltext+='\n'+text
    csvwrite('notebook_execution_report.csv',rows)
    return rows,sections,alltext,code


def inventory():
    inv=read(ROOT/'reports/notebook_audit/data_inventory.json',[])
    quality=read(ROOT/'reports/notebook_audit/data_quality.json',{})
    csvwrite('data_inventory.csv',[{k:(json.dumps(v,ensure_ascii=False) if isinstance(v,(dict,list)) else v)
        for k,v in r.items()} for r in inv])
    missing=[]; outliers=[]; keys=[]
    for name,q in quality.items():
        for col,n in q.get('nulls',{}).items():
            numeric=q.get('numeric',{}).get(col,{})
            missing.append({'dataset':name,'column':col,'rows':q['rows'],'null_count':n,
                'null_rate_pct':100*n/q['rows'] if q['rows'] else '',
                'nan_or_inf':numeric.get('nan_or_inf',''),'dtype':q['schema'][col]})
        keys.append({'dataset':name,'rows':q['rows'],'columns':q['columns'],
            'candidate_key':','.join(q.get('candidate_key',[])), 'duplicate_key_rows':q.get('duplicate_key_rows','NOT_CHECKED'),
            'null_key_values':q.get('null_key_values','NOT_CHECKED')})
        for col,n in q.get('numeric',{}).items():
            q1,q3=n.get('q1'),n.get('q3')
            iqr=q3-q1 if q1 is not None else None
            outliers.append({'dataset':name,'column':col,'q1':q1,'median':n.get('median'),'q3':q3,
                'iqr':iqr,'lower':q1-1.5*iqr if iqr is not None else None,
                'upper':q3+1.5*iqr if iqr is not None else None,'outliers':n.get('iqr_outliers'),
                'outlier_rate_pct':100*n.get('iqr_outliers',0)/n['finite'] if n['finite'] else None,
                'retained_rows':q['rows'],'adjusted_count':'NOT_INFERRED_FROM_IQR',
                'method':'Exact Arrow quantiles, independent audit; notebook approxQuantile tolerance=0.01 can differ'})
    csvwrite('missing_values_report.csv',missing)
    csvwrite('outlier_analysis_report.csv',outliers)
    csvwrite('key_schema_report.csv',keys)
    gold=frame('processed/agripulse_feature_matrix_1km.parquet')
    dictionary=[]
    for col in gold.columns:
        unit,origin=unit_source(col)
        role='input ML' if col in FEATURES else 'target: potential yield' if col.endswith('potential_yield_kgha') else 'metadata / DSS / excluded ML'
        dictionary.append({'field':col,'dtype':str(gold[col].dtype),'unit':unit,'origin':origin,
            'meaning':col.replace('_',' '),'model_role':role,
            'evidence':'evidence/current_sources/03_04_TichHop_MaTran_DacTrung_1km.py'})
    csvwrite('data_dictionary.csv',dictionary)
    ph=gold[['soil_ph_raw','soil_ph_clean']].dropna()
    phstats={'rows':len(gold),'columns':len(gold.columns),'ph_below_5':int((ph.soil_ph_raw<5).sum()),
        'ph_below_5_5':int((ph.soil_ph_raw<5.5).sum()),
        'ph_value_changed':int((np.abs(ph.soil_ph_raw-ph.soil_ph_clean)>1e-9).sum()),
        'ph_flag_true':int(gold['is_ph_winsorized'].sum()),
        'mean_climate_distance_km':float(gold.climate_source_distance_km.mean()),
        'max_climate_distance_km':float(gold.climate_source_distance_km.max()),
        'elevation_imputed':int(gold.is_elev_imputed.sum()),'soil_imputed':int(gold.is_soil_imputed.sum())}
    (E/'gold_checks.json').write_text(json.dumps(phstats,indent=2),encoding='utf-8')
    return inv,quality,gold,phstats


def nasa_check():
    rows=[]; sources=[]
    for p in sorted((ROOT/'data/raw/nasa_power').glob('*.json')):
        j=read(p)
        if 'properties' not in j: continue
        unit=j['parameters']['PRECTOTCORR']['units']
        for ym,value in j['properties']['parameter']['PRECTOTCORR'].items():
            if len(ym)!=6 or not 1<=int(ym[4:])<=12 or value==j.get('header',{}).get('fill_value',-999): continue
            y,m=int(ym[:4]),int(ym[4:]); days=calendar.monthrange(y,m)[1]
            rows.append({'file':p.name,'year':y,'month':m,'days':days,'original_mm_day':value,
                'monthly_total_mm':value*days,'old_30_4_total_mm':value*30.4,'original_unit':unit})
        sources.append({'file':p.name,'metadata':j.get('header'),'units':j.get('parameters')})
    csvwrite('nasa_precipitation_conversion.csv',rows)
    (E/'nasa_metadata.json').write_text(json.dumps(sources,ensure_ascii=False,indent=2),encoding='utf-8')
    return rows


def pdfs():
    result=[]
    topics=['RDD','distinct','dropDuplicates','countDistinct','IQR','median','skewness','kurtosis','StandardScaler','MinMaxScaler','VectorAssembler','KMeans','PCA','RandomForest','join']
    for p in (ROOT/'documents/course_materials').glob('*.pdf'):
        pages=[page.extract_text() or '' for page in PdfReader(p).pages]
        for term in topics:
            found=[i+1 for i,t in enumerate(pages) if term.lower() in t.lower()]
            if found: result.append({'file':p.name,'term':term,'pdf_pages':','.join(map(str,found))})
    csvwrite('course_material_crosswalk.csv',result)
    return result


def main():
    E.mkdir(parents=True,exist_ok=True); (E/'current_sources').mkdir(exist_ok=True)
    nr,sections,nt,code=notebooks()
    inv,quality,gold,ph=inventory()
    precip=nasa_check(); lessons=pdfs()
    now=datetime.now(ZoneInfo('Asia/Ho_Chi_Minh')).isoformat()
    common=f'Ngày lập: {now}. Dữ liệu đo tại bản sao `.runtime/notebook_audit_workspace`. `NOT_RUN_CURRENT` không được coi là kết quả chạy mới. Mỗi notebook có output và mã thực tế trong `evidence/`.\n\n'
    def save(name,title,text,stages=()):
        (OUT/name).write_text('# '+title+'\n\n'+common+text+'\n\n'+''.join(''.join(sections.get(s,[])) for s in stages),encoding='utf-8')
    sources=read(ROOT/'config/sources.json')['data_sources']
    source_rows=[{'nguồn':k,'tên':s.get('name'),'URL':s.get('url',s.get('archive_url',s.get('source','không có URL trong config'))),
        'phương pháp':s.get('access_method',s.get('format','API/GIS; xem mã thu thập')),
        'phạm vi/độ phân giải':s.get('spatial_resolution',s.get('resolution','xem metadata')),
        'thời gian':s.get('temporal_coverage',s.get('temporal_resolution','xem tệp gốc'))} for k,s in sources.items()]
    save('01_data_collection_report.md','Thu thập và kiểm kê dữ liệu thực',
        '## Nguồn và provenance\n\n'+mdtable(source_rows,list(source_rows[0]))+
        '\n\nOpen-Meteo Historical và Forecast được kiểm kê riêng theo đường dẫn raw/staging trong CSV. GADM và geoBoundaries kiểm tra từ GIS gốc và mã 01_03; số ô 1 km là độ phân giải phân tích, không biến khí hậu MERRA-2 thành quan trắc 1 km.\n\n'
        '## Kích thước thực tế\n\n'+mdtable(inv,['dataset','rows','columns','files','bytes','status'])+
        '\n\nDữ liệu raw/reference được dùng từ cache, không tải lại hàng loạt. NSO/giá legacy chưa xác minh quan sát chính thức; hạ tầng chỉ là nút xấp xỉ nhập tay. Không dùng những tệp này để xác nhận năng suất, giá hay lợi nhuận thực tế. Nguồn, thuộc tính, đơn vị xem config/sources.json, data_dictionary.csv và output từng notebook.',('01',))
    benchmark=read(WORK/'data/serving/benchmark_results.json',{})
    (E/'benchmark_results.json').write_text(json.dumps(benchmark,ensure_ascii=False,indent=2),encoding='utf-8')
    save('02_hadoop_spark_report.md','Hadoop HDFS và xử lý Spark',
        '## Kiến trúc và phép đo\n\nRaw: tệp nguồn; Staging: schema chuẩn/Parquet; Processed: Gold theo grid_id; Serving: bảng phục vụ API. Namespace audit riêng với dữ liệu gốc. Danh sách HDFS, dung lượng và trạng thái block lấy từ `evidence/hdfs-current.txt`.\n\n'
        'RDD: map/filter/reduceByKey và collect/count là transformations/actions theo lazy evaluation. DataFrame DSL và SparkSQL có Catalyst; cần materialize cùng phép lọc/nhóm mới so thời gian. Benchmark dùng cùng đầu vào, cùng predicate suitability_score >= 65 và nhóm (district_name,crop_id), 5 lần; warm cache/thứ tự chạy có thể ảnh hưởng kết quả, không suy rộng thành tốc độ cụm phân tán.\n\n```json\n'+json.dumps(benchmark,ensure_ascii=False,indent=2)+'\n```',('02',))
    preprocess='## Công thức và kết quả kiểm chứng\n\n'
    preprocess+='Tỷ lệ thiếu(c) = (1 − count(c)/count(*)) × 100%; cần kiểm tra NaN riêng vì count bỏ NULL nhưng không bỏ NaN. Khóa nghiệp vụ và trùng toàn dòng là hai phép kiểm tra khác nhau; CSV key_schema_report chỉ khẳng định khóa ứng viên đã đo.\n\n'
    preprocess+='IQR=Q3−Q1; cận dưới=Q1−1.5IQR; cận trên=Q3+1.5IQR. Bảng audit dùng quantile chính xác Arrow, notebook dùng approxQuantile sai số 0.01, vì vậy không đồng nhất số cờ theo hai cách tính. Số outlier không đồng nghĩa số hàng đã bị sửa. Không loại độ cao/độ dốc lớn chỉ vì là outlier.\n\n'
    preprocess+=mdtable([ph],list(ph))
    preprocess+='\n\n**pH:** số ô có pH <5 hoặc <5.5 là phân nhóm nông học; Winsorization dựa trên cận IQR. Chỉ đếm raw/clean khác nhau trên hàng cùng có giá trị; không tính các ô điền thiếu vào số capping. Cờ được đối chiếu độc lập ở gold_checks.json.\n\n'
    preprocess+='**Điền thiếu:** 03_03 có trung vị theo huyện, nhưng Gold 03_04 còn dùng các fallback cố định 450 m, 7°, pH 5.8, SOC 24. Đây là giới hạn hiện hữu, không được mô tả Gold là hoàn toàn điền bằng trung vị. Cần kiểm định thực địa và fit imputer trên Train trước khi thay quy trình mô hình. Nhãn thiếu không được điền bằng 0 trong mã hồi quy đã sửa.\n\n'
    preprocess+='**Mưa:** metadata JSON NASA xác nhận PRECTOTCORR mm/day. Tổng tháng = trung bình ngày × số ngày lịch (kể cả năm nhuận); tổng năm = tổng 12 tháng; chuẩn năm = trung bình tổng năm của các năm đủ 12 tháng. Đã sửa 03_04 và 04_03 để không dùng hệ số 365.25/30.4. Minh chứng từng giá trị ở nasa_precipitation_conversion.csv; không thay raw. Khoảng thời gian 2005–2025 gồm 21 năm, tên “20 năm” trong mã cũ không chính xác.\n\n'
    preprocess+='**Đơn vị:** nhiệt độ °C; mưa mm/day → mm/tháng/năm; DEM m; slope độ; gió m/s; bức xạ MJ/m²/ngày. SoilGrids cần hệ số theo metadata (pH ×0.1, SOC ×0.1 g/kg, nitrogen ×0.01 g/kg, fractions ×0.1%, CEC ×0.1 cmol(+)/kg); độ dày tầng 0–15 cm phải được nêu khi tổng hợp 0–5 và 5–15 cm.\n\n'
    preprocess+='**EDA:** output PySpark 03_02 chứa mean/std/skewness/kurtosis, Pearson và histogram; ảnh được trích xuất trực tiếp sang figures/. Suy luận chọn đặc trưng phải dựa vào tương quan và phân phối thực, không gán số r từ báo cáo cũ.\n\n'
    preprocess+='**Chuẩn hóa:** MinMax=(x−min)/(max−min); Z=(x−μ)/σ. VectorAssembler tạo vector; StandardScaler fit Train cho hồi quy; RandomForest không cần scaling để có thứ tự chia, KMeans/LR nhạy với thang đo. 03_03 minh họa chuẩn hóa toàn vùng, không chứng minh khả năng tổng quát trên Test.\n\n'
    preprocess+='**Tích hợp:** lưới EPSG:32649, cạnh 1000 m; gán NASA theo Haversine d=2R asin(sqrt(sin²(Δφ/2)+cosφ1 cosφ2 sin²(Δλ/2))). inner join phải kiểm tra cả khóa duy nhất và số hàng, vì giữ số hàng không tự chứng minh đúng khóa. Xem output 03_04; data_dictionary.csv mô tả mọi cột Gold.\n\n'
    save('03_data_preprocessing_report.md','Tiền xử lý, khám phá, chuẩn hóa và tích hợp',preprocess,('03',))
    fs=[{'feature':c,'unit':unit_source(c)[0],'reason':'Địa hình / đất / khí hậu trước mô hình; không lấy nhãn GAEZ làm predictor'} for c in FEATURES]
    save('04_feature_selection_report.md','Lựa chọn đặc trưng và kiểm soát rò rỉ',
        mdtable(fs,['feature','unit','reason'])+
        '\n\nTarget: maize_potential_yield_kgha và peanut_potential_yield_kgha. Loại grid_id/tên huyện/tọa độ khỏi vector dự báo để không học mã định danh; loại nhãn GAEZ/suitability, dự báo và sai số hậu nghiệm để tránh rò rỉ nhãn. Không đưa quality score, cờ imputation hoặc hạ tầng chưa xác minh vào vector hồi quy. Silt có quan hệ thành phần với sand/clay nên dư thừa nếu đủ ba tỷ lệ.\n\n'
        'Feature importance xem output 04_04 và mô hình đã lưu; importance lớn không chứng minh quan hệ nhân quả. PCA chỉ được coi là đã thực hiện nếu có lệnh fit/transform và output; đối chiếu mã current_sources, không suy từ thư viện được import. Quy trình hiện có chưa cung cấp bằng chứng PCA hoàn chỉnh.\n\n'
        'Đã sửa scaler fit trên Train. Spatial holdout huyện vẫn có thể dùng chung pixel GAEZ/SoilGrids hoặc điểm NASA giữa hai phía biên; không được gọi là độc lập theo pixel nguồn. Chưa có holdout thời gian cho mô hình dùng normals toàn kỳ. Chưa có Validation độc lập được chứng minh; không dùng Test để chọn tham số.')
    models=[]
    ml=read(WORK/'data/serving/ml_audit_summary.json',{})
    for crop,metrics in ml.get('spatial_leakage_comparison',{}).items():
        for split in ['random_split','spatial_block']:
            models.append({'crop':crop,'algorithm':'RandomForest','split':split,'evaluation':'test',
                'r2':metrics.get(split+'_r2'),'rmse':metrics.get(split+'_rmse'),'mae':metrics.get(split+'_mae'),
                'evidence':'06_02_DanhGiaKetQuaKhuyenNghi.txt','provenance':'current only if 06_02 PASS; otherwise prior baseline'})
    csvwrite('model_comparison.csv',models,['crop','algorithm','split','evaluation','r2','rmse','mae','evidence','provenance'])
    save('05_machine_learning_report.md','Phân cụm và hồi quy năng suất tiềm năng',
        'Nhãn GAEZ là năng suất tiềm năng mô phỏng, không phải năng suất thu hoạch nông hộ. Mô hình là surrogate. R²=1−SSE/SST; RMSE=sqrt(mean((y−ŷ)²)); MAE=mean(abs(y−ŷ)).\n\n'+mdtable(models,['crop','algorithm','split','r2','rmse','mae','provenance'])+
        '\n\nLR: maxIter=50, regParam=0.1, elasticNetParam=0.2. RF: numTrees=50, maxDepth=8, seed=42. Giữ nguyên cấu hình và phương pháp đánh giá. Chia ngẫu nhiên 80/20; spatial holdout 6 huyện trong output 06_02. Kích thước Train/Test và giao khóa nằm trong output thực; chưa xác nhận Validation độc lập.\n\n'
        'KMeans/BisectingKMeans: xem bảng k, silhouette và số lượng từng cụm trong 04_01/04_02. k=4 là cấu hình hiện có; chỉ gọi tốt nhất khi bảng thử nghiệm hỗ trợ. Silhouette so compactness/separation trong không gian feature đã chuẩn hóa; không chứng minh cụm có nhãn sinh thái thực địa.\n\n'
        'Dùng biểu đồ dự đoán–nhãn và residual từ notebook nếu có; các dự đoán toàn bộ vùng gồm cả Train nên không dùng làm chỉ số tổng quát hóa. Khoảng cách và nguồn pixel chia sẻ cần kiểm tra thêm trước khi tuyên bố khái quát ra khu vực mới.',('04',))
    scenario_m=frame('staging/suitability_maize_staging.parquet').assign(crop_id='maize')
    scenario_p=frame('staging/suitability_peanut_staging.parquet').assign(crop_id='peanut')
    scenario=pd.concat([scenario_m[['crop_id','fao_suitability_class']],scenario_p[['crop_id','fao_suitability_class']]],ignore_index=True)
    classes=scenario.groupby(['crop_id','fao_suitability_class'],dropna=False).size().reset_index(name='count').to_dict('records')
    csvwrite('dss_class_distribution.csv',classes)
    rules=frame('staging/agronomic_rules_matrix.parquet')
    rules.to_csv(OUT/'agronomic_rules.csv',index=False,encoding='utf-8-sig')
    save('06_decision_support_report.md','Hệ thống hỗ trợ quyết định trồng trọt',
        f'Dữ liệu thực đang đọc: {len(scenario):,} kịch bản; đây là bản sao output hiện có, chỉ gán tái tạo mới khi notebook DSS PASS. Cây hỗ trợ: ngô lấy hạt và lạc.\n\n'+mdtable(classes,['crop_id','fao_suitability_class','count'])+
        '\n\nQuy tắc và nguồn được xuất nguyên từ agronomic_rules_matrix.parquet vào agronomic_rules.csv. Đây là nguồn tham chiếu ghi trong mã, chưa thay thế thẩm định từng ngưỡng TCVN/FAO/ICRISAT. Điểm địa hình, đất, khí hậu và penalty được mô tả ở source/output 05_01–05_05 và src/decision_engine/dss_engine.py. Phải phân biệt điểm batch với engine online khi so sánh.\n\n'
        'Xếp lịch theo điểm và tie-break tháng gieo; cảnh báo theo thiếu tưới, mưa lớn gieo/thu hoạch, nóng giai đoạn ra hoa, slope, pH, hiện trạng đất và cache dự báo hết hạn. Chưa có bằng chứng chức năng luân canh đa vụ được triển khai hoàn chỉnh; không coi danh sách tháng xếp hạng là tối ưu luân canh. Chưa có LULC đủ chi tiết để xác nhận được phép canh tác; lợi nhuận đã loại khỏi phạm vi chính.',('05',))
    web=read(E/'website-live.json',{})
    tests=(E/'website-tests.txt').read_bytes() if (E/'website-tests.txt').exists() else b''
    testtext=tests.decode('utf-16' if tests.startswith(b'\xff\xfe') else 'utf-8',errors='replace')
    save('07_website_testing_report.md','Kiểm thử backend, frontend và trình duyệt',
        'Build frontend: evidence/frontend-build.log. Backend cục bộ: evidence/backend.log; dữ liệu nạp từ bản sao audit, không chạy Spark cho mỗi request. Đã dùng bản frontend hiện có trong app; build mới được kiểm tra độc lập.\n\n'
        '## Bộ kiểm thử tự động\n\n```text\n'+testtext[-7000:]+'\n```\n\n'
        '## API thực, năm lần mỗi endpoint\n\n'+mdtable(web.get('api',[]),['endpoint','status_codes','expected_status','pass','median_ms','min_ms','max_ms'])+
        '\n\n401 của admin không đăng nhập là kết quả mong đợi. Latency là wall-clock HTTP local, không phải SLA production. Không refresh dữ liệu thời tiết gốc trong kiểm tra.\n\n'
        '## Trình duyệt\n\n'+mdtable(web.get('browser',[]),['route','http_status','title','body_chars','seconds','page_errors'])+
        '\n\nLỗi trình duyệt: '+str(web.get('browser_error','không ghi nhận'))+
        '\n\nẢnh thật trong screenshots/. HTTP 200 và ảnh chỉ chứng minh trang render, không tự chứng minh mọi tương tác bản đồ, DSS và admin. Bộ tests có các kiểm thử chức năng, lỗi phải được giữ trong log.')
    before=read(E/'previous_notebook_audit/state.json',{'notebooks':{}})['notebooks']
    compare=[{'notebook':r['notebook'],'old':before.get(r['notebook'],{}).get('status','UNKNOWN'),
        'new':r['status'],'seconds':r['seconds']} for r in nr]
    csvwrite('previous_comparison.csv',compare)
    hashes=read(ROOT/'reports/notebook_audit/source-hashes-before.json',{})
    current={str(p.relative_to(ROOT)):digest(p) for folder in ['raw','reference'] for p in (ROOT/'data'/folder).rglob('*') if p.is_file()}
    integrity={'unchanged':current==hashes,'files':len(current),'changed':[k for k in current if current[k]!=hashes.get(k)],
        'removed':[k for k in hashes if k not in current]}
    (E/'source-integrity-final.json').write_text(json.dumps(integrity,ensure_ascii=False,indent=2),encoding='utf-8')
    statuses=pd.Series([r['status'] for r in nr]).value_counts().to_dict()
    summary=[{'giai đoạn':s,'notebooks':len([r for r in nr if Path(r['notebook']).name.startswith(s)]),
        'PASS':len([r for r in nr if Path(r['notebook']).name.startswith(s) and r['status']=='PASS']),
        'minh chứng':'notebook_execution_report.csv / output từng notebook',
        'giới hạn':'Xem báo cáo chuyên đề; PASS không xác minh provenance'} for s in ['01','02','03','04','05','06']]
    save('08_final_project_report.md','Báo cáo tổng kiểm chứng AgriPulse Gia Lai',
        '**Trạng thái thực tế:** '+json.dumps(statuses,ensure_ascii=False)+'. Chỉ xác nhận hoàn tất tái chạy khi mọi notebook của lượt hiện tại PASS.\n\n'+
        mdtable(summary,['giai đoạn','notebooks','PASS','minh chứng','giới hạn'])+
        '\n\n## Các kết quả đo chính\n\n'+mdtable([ph],list(ph))+
        '\n\nRaw/reference SHA-256: `'+json.dumps(integrity,ensure_ascii=False)+'`.\n\n'
        '## Phát hiện và khắc phục\n\n'
        '- HDFS chưa chạy: khởi động bằng start-dfs.sh hiện có, không format. Một DataNode là mô hình local; under-replicated blocks không được gọi là cụm dự phòng đầy đủ.\n'
        '- DLL NumPy bị Application Control chặn ở kernel đầu: giữ traceback, kiểm tra import độc lập và chạy lại notebook lỗi. Không tắt bảo vệ hệ điều hành.\n'
        '- Mã 04_04 khác mô tả báo cáo cũ: loại điền nhãn thiếu bằng 0, chia trước khi fit scaler, giữ seed/thuật toán/siêu tham số.\n'
        '- Mưa NASA mm/day bị nhân hệ số 30.4/365.25: sửa theo ngày lịch, tổng tháng/năm đủ 12 tháng; mọi output downstream cần tái chạy.\n'
        '- Runner thiếu thư mục scripts khiến pytest import thất bại trên workspace: bổ sung copy scripts và chạy lại.\n'
        '- Frontend esbuild/Playwright bị sandbox chặn tiến trình con: kiểm tra bằng quyền thực thi cần thiết, ghi riêng log và ảnh.\n\n'
        '## So sánh báo cáo trước\n\n'+mdtable(compare,['notebook','old','new','seconds'])+
        '\n\nBản chụp báo cáo/output cũ nằm tại evidence/previous_*.md và previous_notebook_audit/. Các chỉ số cũ không được chép làm kết quả mới. model_comparison.csv ghi rõ baseline nếu chưa chạy 06_02. Báo cáo cũ có thể nói đã sửa scaler nhưng source hiện hành trước lượt này vẫn fit toàn bộ; phải tin mã và output hiện tại hơn văn bản cũ.\n\n'
        '## Những nội dung chưa được chứng minh đầy đủ\n\n'
        'Nguồn NSO/giá quan sát; mạng đường OSM tải thực; LULC; tính hợp lệ thực địa từng ngưỡng nông học; Validation tách riêng; pixel-source holdout; holdout thời gian; loại hoàn toàn thống kê toàn vùng khỏi tiền xử lý; median thay fallback Gold; luân canh đa vụ; dự báo năng suất thu hoạch hoặc lợi nhuận thực. Không coi thiếu các nội dung này là lỗi đã tự động khắc phục.\n\n'
        '## Đối chiếu tài liệu giảng viên\n\n'+mdtable(lessons,['file','term','pdf_pages'])+
        '\n\nTrang là chỉ số trang PDF trích xuất bằng pypdf, không mặc nhiên khớp số slide. BTH9 không có trong thư mục nên chưa thể xác minh trích dẫn.\n\n'
        '## Tái lập\n\n`python -X utf8 scripts/audit_notebooks.py` → `python -X utf8 scripts/notebook_data_inventory.py` → chạy pytest trên workspace → `python -X utf8 scripts/final_audit_web.py` → `python -X utf8 scripts/build_final_audit.py`. Không chạy prepare_final_audit.py lần nữa trên mã đã sửa.\n\n'
        'Các báo cáo chuyên đề 01–07, CSV và output notebook là phần minh chứng của báo cáo này.',('06',))
    print('Reports built; current statuses:',statuses,'; raw integrity:',integrity['unchanged'])


if __name__=='__main__':
    main()
