import { useEffect, useState } from 'react'
import { Database, Layers3 } from 'lucide-react'
import { request } from '../api/client'

type JsonRecord = Record<string, unknown>
type Metrics = {
  scope: string
  target_definition: unknown
  temporal_alignment: unknown
  leakage_control: unknown
  clustering: JsonRecord
  models: JsonRecord[]
  metrics: JsonRecord[]
  feature_importance: JsonRecord[]
  experiments: Record<string, JsonRecord[]>
  data_version: JsonRecord
  r2_is_accuracy: boolean
  ml_affects_dss_ranking: boolean
}
type DataSources = {
  scope: string
  data_version: JsonRecord
  sources: string[]
  project_archive_catalog: JsonRecord[]
  catalog_scope: string
  audited_offline_methods: string[]
  legacy_scope: string
  spark_per_request: boolean
  notice: string
}
type DataQuality = {
  scope: string
  decision_distribution: Record<string, number>
  imputed_soil_grid_count: number
  hard_excluded_grid_count: number
  data_version: JsonRecord
  notice: string
}


const labels:Record<string,string>={
 crop_id:'Cây trồng',water_regime:'Điều kiện nước',model_name:'Mô hình',algorithm:'Thuật toán',
 regressor_algorithm:'Mô hình hồi quy',classifier_algorithm:'Mô hình phân loại',seed:'Hạt giống ngẫu nhiên',
 regressor_params:'Tham số hồi quy',classifier_params:'Tham số phân loại',regressor_feature_set:'Nhóm yếu tố hồi quy',classifier_feature_set:'Nhóm yếu tố phân loại',
 task_type:'Bài toán',eval_regime:'Tập đánh giá',n_cells:'Số ô dữ liệu',n_pixels:'Số điểm ảnh nguồn',
 grid_r2:'R² theo ô',grid_rmse:'RMSE theo ô (kg/ha)',grid_mae:'MAE theo ô (kg/ha)',grid_bias:'Độ lệch theo ô (kg/ha)',
 pixel_r2:'R² theo điểm ảnh',pixel_rmse:'RMSE theo điểm ảnh (kg/ha)',
 feature_name:'Yếu tố',importance:'Mức độ ảnh hưởng',feature_set:'Nhóm yếu tố',
 test_groupsplit_r2:'R² kiểm tra theo nhóm',test_groupsplit_rmse_kgha:'RMSE kiểm tra theo nhóm (kg/ha)',
 val_groupsplit_r2:'R² xác thực theo nhóm',val_groupsplit_rmse_kgha:'RMSE xác thực theo nhóm (kg/ha)',
 spatial_block_clean_r2:'R² kiểm định không gian',spatial_block_clean_rmse_kgha:'RMSE không gian (kg/ha)',
 test_clf_accuracy:'Độ chính xác phân loại',test_clf_macro_f1:'F1 trung bình các lớp',
 test_clf_weighted_f1:'F1 có trọng số',clf_macro_precision:'Độ chuẩn xác trung bình các lớp',
 clf_macro_recall:'Độ bao phủ trung bình các lớp',clf_weighted_precision:'Độ chuẩn xác có trọng số',clf_weighted_recall:'Độ bao phủ có trọng số',
 split_strategy:'Cách chia dữ liệu',fold:'Phần dữ liệu',total_cells:'Tổng số ô',eligible_cells:'Ô đủ điều kiện',
 unique_source_pixels:'Điểm ảnh nguồn riêng biệt',unique_districts:'Số địa bàn',pixel_overlap_with_other_folds:'Điểm ảnh trùng giữa các phần',
 district_overlap_with_other_folds:'Địa bàn trùng giữa các phần',gialai_elig_cells:'Ô đủ điều kiện tại Gia Lai cũ',binhdinh_elig_cells:'Ô đủ điều kiện tại Bình Định cũ',
 numTrees:'Số cây',maxDepth:'Độ sâu tối đa',minInstancesPerNode:'Số mẫu tối thiểu tại nút',featureSubsetStrategy:'Tỷ lệ chọn yếu tố',subsamplingRate:'Tỷ lệ lấy mẫu',weightCol:'Trọng số mẫu',
 feature_group:'Nhóm yếu tố',val_r2:'R² xác thực',val_rmse:'RMSE xác thực',k:'Số cụm',silhouette:'Hệ số phân tách cụm',wssse:'Tổng sai số bình phương trong cụm',min_cluster_pct:'Tỷ lệ cụm nhỏ nhất (%)',fit_sec:'Thời gian huấn luyện (giây)'
}
const names:Record<string,string>={
 GroupSplit_Test_Locked:'Kiểm tra theo nhóm với tập kiểm tra đã khóa',SpatialBlock_Clean_TestOnly:'Kiểm tra không gian đã loại giao nhau: chỉ tập kiểm tra',SpatialBlock_Clean_ValTest:'Kiểm tra không gian đã loại giao nhau: xác thực và kiểm tra',SpatialBlock_Full_ValTest:'Kiểm tra toàn bộ khối không gian: xác thực và kiểm tra',SpatialBlock_District_28_Full:'Chia theo 28 địa bàn đầy đủ',SpatialBlock_District_Clean_NoPixelLeak:'Chia theo địa bàn, loại trùng điểm ảnh',train:'Huấn luyện',val:'Xác thực',test:'Kiểm tra',
 MZE:'Ngô',GRD:'Lạc',GRM:'Đậu xanh',SES:'Vừng',SPO:'Khoai lang',SOY:'Đậu tương',
 rainfed:'Nhờ mưa',irrigated:'Có tưới',Regression_SingleStage:'Hồi quy một giai đoạn',Classification:'Phân loại',Regression:'Hồi quy',
 GroupSplit_Train:'Huấn luyện theo nhóm',GroupSplit_Validation:'Xác thực theo nhóm',GroupSplit_Test:'Kiểm tra theo nhóm',
 Group_A_21:'Nhóm A: 21 yếu tố',Group_B_14:'Nhóm B: 14 yếu tố',
 RandomForest_PixelWeighted:'Random Forest có trọng số điểm ảnh',RandomForestRegressor:'Random Forest hồi quy',RandomForestClassifier:'Random Forest phân loại',
 TwoStage_RFclf_GBTreg_SoftProb:'Hai giai đoạn: phân loại Random Forest và hồi quy cây tăng cường, kết hợp xác suất',
 pixel_inverse_weight:'Nghịch đảo số mẫu trong điểm ảnh',Train:'Huấn luyện',Validation:'Xác thực',Test:'Kiểm tra',
 elevation_mean_m_raw_valid:'Độ cao trung bình (m)',elevation_std_m_raw_valid:'Độ phân tán độ cao (m)',
 slope_mean_deg_raw_valid:'Độ dốc trung bình (độ)',slope_max_deg_raw_valid:'Độ dốc lớn nhất (độ)',
 bdod_0_15cm_g_cm3_raw_valid:'Dung trọng đất 0–15 cm (g/cm³)',cec_0_15cm_cmolc_kg_raw_valid:'Khả năng trao đổi cation đất 0–15 cm (cmolc/kg)',
 clay_0_15cm_pct_raw_valid:'Hàm lượng sét đất 0–15 cm (%)',sand_0_15cm_pct_raw_valid:'Hàm lượng cát đất 0–15 cm (%)',silt_0_15cm_pct_raw_valid:'Hàm lượng limon đất 0–15 cm (%)',
 nitrogen_0_15cm_g_kg_raw_valid:'Đạm đất 0–15 cm (g/kg)',soc_0_15cm_g_kg_raw_valid:'Cacbon hữu cơ đất 0–15 cm (g/kg)',phh2o_0_15cm_pH_raw_valid:'pH đất 0–15 cm',
 clim_et0_harg_annual_mm_0520:'Bốc thoát hơi tham chiếu năm 2005–2020 (mm)',clim_precip_annual_mm_0520:'Lượng mưa năm 2005–2020 (mm)',
 clim_precip_cv_interannual_pct_0520:'Biến động lượng mưa giữa các năm 2005–2020 (%)',clim_temp_annual_mean_c_0520:'Nhiệt độ trung bình năm 2005–2020 (°C)',
 clim_water_deficit_annual_mm_0520:'Thiếu hụt nước năm 2005–2020 (mm)',crop_cycle_et0_harg_mm_0520:'Bốc thoát hơi tham chiếu trong chu kỳ (mm)',
 crop_cycle_precip_mm_0520:'Lượng mưa trong chu kỳ (mm)',crop_cycle_temp_mean_c_0520:'Nhiệt độ trung bình chu kỳ (°C)',crop_cycle_water_deficit_mm_0520:'Thiếu hụt nước trong chu kỳ (mm)',
 GroupSplit_SourcePixel_312:'Chia theo 312 điểm ảnh nguồn',GroupSplit_Val:'Xác thực theo nhóm',SpatialBlock_Clean:'Kiểm định khối không gian đã loại giao nhau'
}
const sourceNames:Record<string,string>={
 'NASA POWER - MERRA-2 Agroclimatology':'Khí hậu nông nghiệp NASA POWER – MERRA-2',
 'Grid Climate Assignment (GIS Nearest Neighbor)':'Gán dữ liệu khí hậu cho ô lưới bằng láng giềng gần nhất trong GIS',
 'Gia Lai GIS GeoPackage 1km':'Dữ liệu GIS Gia Lai dạng GeoPackage, độ phân giải 1 km',
 'Gia Lai Grid GeoJSON':'Lưới Gia Lai dạng GeoJSON',
 'AgriPulse Grid Features (Terrain, Climate, Soil)':'Đặc trưng ô lưới AgriPulse: địa hình, khí hậu và đất',
 'AgriPulse Maize Suitability Demo Evaluation':'Đánh giá minh họa mức phù hợp ngô AgriPulse',
 'AgriPulse Peanut Suitability Demo Evaluation':'Đánh giá minh họa mức phù hợp lạc AgriPulse',
 'Suitability Summary by Sowing Month':'Tổng hợp mức phù hợp theo tháng gieo',
 'AgriPulse Summary KPIs':'Chỉ số tổng hợp AgriPulse',
 'AgriPulse Grid Detailed Multi-Criteria Scoring':'Điểm đa tiêu chí chi tiết theo ô lưới AgriPulse',
 'Open-Meteo Historical Weather API (ERA5-Land)':'Dữ liệu thời tiết lịch sử Open-Meteo (ERA5-Land)',
 'Open-Meteo Weather Forecast API (ECMWF / GFS)':'Dự báo thời tiết Open-Meteo (ECMWF / GFS)',
 'Open-Meteo Staging Parquet (Historical & Forecast)':'Dữ liệu trung gian Open-Meteo dạng Parquet: lịch sử và dự báo',
 'Gia Lai & Binh Dinh Administrative Boundaries (Unified)':'Ranh giới hành chính Gia Lai và Bình Định đã hợp nhất',
 'AgriPulse 1km Spatial Grid (EPSG:32649 UTM Zone 49N)':'Lưới không gian AgriPulse 1 km (EPSG:32649, UTM múi 49 Bắc)',
 'AWS Open Data Global Elevation Tiles (SRTM 30m / Copernicus DEM)':'Dữ liệu độ cao toàn cầu mở trên AWS (SRTM 30 m / Copernicus DEM)',
 'ISRIC SoilGrids 250m Global Gridded Soil Information (OGC WCS 2.0.1)':'Thông tin đất toàn cầu ISRIC SoilGrids 250 m (OGC WCS 2.0.1)',
 'AgriPulse SoilGrids 1km Staging Feature Table':'Bảng đặc trưng đất SoilGrids trung gian AgriPulse 1 km',
 'FAO/IIASA GAEZ v5 Agro-Ecological Suitability & Yield':'Mức phù hợp sinh thái nông nghiệp và năng suất FAO/IIASA GAEZ v5',
 'FAO/IIASA GAEZ v5 Multicrop Suitability & Yield (6 Crops)':'Mức phù hợp và năng suất đa cây trồng FAO/IIASA GAEZ v5 (6 cây)',
 'ESA WorldCover 10m 2021 v200 (Raw GeoTIFF Tiles N12E105 & N12E108)':'Lớp phủ ESA WorldCover 10 m năm 2021 v200 (GeoTIFF gốc N12E105 và N12E108)'
}
function sourceName(value:unknown){
 const name=String(value||'Chưa xác định')
 if(sourceNames[name])return sourceNames[name]
 return name.replace(/\s*\((?:Grid Climate Assignment|SoilGrids Clean & Winsorized|Gold Layer Feature Matrix|Ecological Clusters Staging|Clusters Summary|Climate Crop Calendar|Crop Yield Predictions|Agronomic Rules Matrix|Suitability Maize Staging|Suitability Peanut Staging|Planting Calendar Ranked|Serving Recommendations|Serving Crop Suitability|Serving Planting Calendar|Serving Ecological Clusters|Serving Data Quality|Serving Web Grid GeoJSON|Serving 12-Month Matrix|Clean Processed)\)/g,'').replace(/6 Crops/g,'6 cây trồng').replace(/ESA WorldCover Zonal 10m->1km/g,'Tổng hợp ESA WorldCover từ 10 m lên 1 km').replace(/Bảng Panel/g,'Bảng dữ liệu kết hợp theo nhóm')
}
function display(v:unknown):string{
 if(v==null||v==='')return 'Chưa có dữ liệu'
 if(typeof v==='number')return v.toLocaleString('vi-VN',{maximumFractionDigits:6})
 if(Array.isArray(v))return v.map(display).join(' · ')
 if(typeof v==='object')return Object.entries(v as JsonRecord).filter(([k])=>labels[k]).map(([k,x])=>labels[k]+': '+display(x)).join(' · ')
 let text=String(v);if(names[text])return names[text]
 Object.keys(names).sort((a,b)=>b.length-a.length).forEach(k=>{text=text.split(k).join(names[k])})
 return text
}
function RecordTable({title,rows,columns}:{title:string;rows:JsonRecord[];columns:string[]}){
 if(!rows.length)return <p>Chưa có số liệu cho mục này.</p>
 const visible=columns.filter(k=>rows.some(r=>r[k]!=null))
 return <details className="panel"><summary>{title} · {rows.length.toLocaleString('vi-VN')} dòng</summary><div className="table-scroll"><table><caption className="sr-only">{title}</caption><thead><tr>{visible.map(k=><th key={k}>{labels[k]}</th>)}</tr></thead><tbody>{rows.map((r,i)=><tr key={i}>{visible.map(k=><td key={k}>{display(r[k])}</td>)}</tr>)}</tbody></table></div></details>
}
const decisions:Record<string,string>={RECOMMENDED_WITH_EVIDENCE:'Có bằng chứng khuyến nghị',RESTRICTED_VERIFY_LANDUSE_NO_EXPANSION:'Cần xác minh hiện trạng đất',EXCLUDED_NO_CROPPING_DATA_OR_SLOPE:'Không khuyến nghị theo dữ liệu hiện có',NO_SUITABLE_CROP_BELOW_THRESHOLD:'Chưa có cây vượt ngưỡng phù hợp'}
export default function BigDataOverviewPage(){
 const [data,setData]=useState<{metrics:Metrics;sources:DataSources;quality:DataQuality}|null>(null),[error,setError]=useState('')
 useEffect(()=>{const c=new AbortController();Promise.all([request<Metrics>('/metrics',{signal:c.signal}),request<DataSources>('/data-sources',{signal:c.signal}),request<DataQuality>('/data-quality',{signal:c.signal})]).then(([metrics,sources,quality])=>{if(!c.signal.aborted)setData({metrics,sources,quality})}).catch(()=>{if(!c.signal.aborted)setError('Chưa tải được dữ liệu nghiên cứu. Vui lòng thử lại sau.')});return()=>c.abort()},[])
 if(!data)return <div className="panel" role={error?'alert':'status'}>{error||'Đang tải số liệu nghiên cứu…'}</div>
 const {metrics,sources,quality}=data
 const cropCodes=[...new Set(metrics.models.map(r=>String(r.crop_id)).filter(c=>names[c]))]
 return <div className="page-stack research-page"><header className="page-heading"><h1>Dữ liệu và nghiên cứu</h1><Database aria-hidden="true"/></header>
 <section className="panel page-stack"><h2>Dữ liệu nghiên cứu</h2><p>Nguồn dữ liệu khí hậu, đất và địa hình phục vụ nghiên cứu. Danh mục lưu trữ có thể bao gồm nguồn tham khảo ngoài các yếu tố của mô hình hiện hành.</p><details><summary>Danh mục nguồn · {sources.project_archive_catalog.length} nguồn</summary><div className="table-scroll"><table><thead><tr><th>Nguồn</th><th>Định dạng</th><th>Giai đoạn</th><th>Độ phân giải</th></tr></thead><tbody>{sources.project_archive_catalog.map((r,i)=><tr key={i}><td>{sourceName(r.source_name)}</td><td>{String(r.format||'Chưa xác định')}</td><td>{String(r.temporal_coverage||'Chưa xác định')}</td><td>{String(r.resolution||'Chưa xác định')}</td></tr>)}</tbody></table></div></details></section>
 <section className="panel page-stack"><h2>Phạm vi nghiên cứu</h2><p>Gia Lai, gồm phạm vi Gia Lai và Bình Định cũ theo dữ liệu dự án.</p><dl className="details"><div><dt>Danh mục nghiên cứu mở rộng</dt><dd>{cropCodes.map(c=>names[c]).join(', ')}</dd></div><div><dt>Website đang hỗ trợ</dt><dd>Ngô và lạc</dd></div></dl></section>
 <section className="panel page-stack"><h2>Quy trình xử lý dữ liệu</h2><ol className="research-flow"><li>Nguồn khí hậu, đất, địa hình</li><li>Lưu trữ trên Hadoop HDFS</li><li>Xử lý với Spark</li><li>Dữ liệu phục vụ DSS</li></ol><p>Các phương pháp được ghi nhận: {sources.audited_offline_methods.join(' · ')}.</p><p>Dữ liệu đầu vào mô hình dùng khí hậu NASA POWER giai đoạn 2005–2020 cùng địa hình SRTM và đất SoilGrids trước năm 2020. Dữ liệu Open-Meteo phục vụ thời tiết, không dùng thay thế dữ liệu nghiên cứu này.</p></section>
 <section className="panel page-stack"><h2>Phương pháp đánh giá thích nghi</h2><p>DSS đánh giá theo dữ liệu đất, địa hình, khí hậu và điều kiện nước. Điểm ML {metrics.ml_affects_dss_ranking?'có':'không'} tham gia xếp hạng DSS.</p><dl className="details"><div><dt>Ô có dữ liệu đất được ước tính</dt><dd>{display(quality.imputed_soil_grid_count)}</dd></div><div><dt>Ô bị loại khỏi đánh giá</dt><dd>{display(quality.hard_excluded_grid_count)}</dd></div>{Object.entries(quality.decision_distribution).map(([k,n])=><div key={k}><dt>{decisions[k]||'Chưa phân loại'}</dt><dd>{display(n)}</dd></div>)}</dl></section>
 <section className="page-stack"><div className="panel"><h2>Mô hình Machine Learning</h2><p>Nhãn tham chiếu là năng suất có thể đạt GAEZ v5 HP0120, giai đoạn 2001–2020 (kg chất khô/ha), cùng bốn lớp FAO S1/S2/S3/N; không phải năng suất thu hoạch thực tế của nông hộ.</p><p>Giá trị thiếu được thay bằng trung vị; các yếu tố được ghép và chuẩn hóa trong từng phần huấn luyện, kiểm định theo nhóm. Các phần dữ liệu được tách theo điểm ảnh nguồn để tránh rò rỉ dữ liệu.</p></div><RecordTable title="Mô hình và tham số nghiên cứu" rows={metrics.models} columns={['crop_id','water_regime','regressor_algorithm','regressor_feature_set','regressor_params','classifier_algorithm','classifier_params','seed']}/></section>
 <section className="page-stack"><h2>Kết quả nghiên cứu</h2><RecordTable title="Chỉ số mô hình được chọn" rows={metrics.models} columns={['crop_id','water_regime','test_groupsplit_r2','test_groupsplit_rmse_kgha','test_clf_accuracy','test_clf_macro_f1','spatial_block_clean_r2']}/><RecordTable title="Đánh giá theo các phần dữ liệu" rows={metrics.metrics} columns={['crop_id','water_regime','model_name','eval_regime','n_cells','n_pixels','grid_r2','grid_rmse','grid_mae','pixel_r2']}/><RecordTable title="Mức độ ảnh hưởng của các yếu tố" rows={metrics.feature_importance} columns={['crop_id','water_regime','feature_name','importance']}/><RecordTable title="Phạm vi và kết quả kiểm định" rows={metrics.experiments.dataset_split_report||[]} columns={['split_strategy','fold','total_cells','eligible_cells','unique_source_pixels','unique_districts','pixel_overlap_with_other_folds']}/><p className="notice">R² là chỉ số hồi quy, không phải độ chính xác phân loại hay xác suất thành công. RMSE và MAE biểu thị sai số năng suất tham chiếu.</p></section>
 <section className="panel page-stack"><h2>Giá trị ứng dụng trong canh tác</h2><p>Dùng bản đồ để đối chiếu mức phù hợp của ngô và lạc theo vị trí và điều kiện nước; dùng lịch để tham khảo mùa vụ. Kết quả cần đối chiếu thực địa, không phải cam kết năng suất hoặc lợi nhuận.</p><p>{sources.notice}</p></section>
 </div>
}
