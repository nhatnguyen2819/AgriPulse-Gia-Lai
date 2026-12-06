"""Build the final, evidence-based notebook audit report from execution artifacts."""
import ast
import hashlib
import json
from pathlib import Path
from datetime import datetime
from zoneinfo import ZoneInfo

import nbformat
from pypdf import PdfReader

ROOT=Path(__file__).resolve().parents[1]
OUT=ROOT/'reports/notebook_audit'
WORK=ROOT/'.runtime/notebook_audit_workspace'


def main():
    state=json.loads((OUT/'state.json').read_text(encoding='utf-8'))
    findings=[]
    for path in sorted((ROOT/'notebooks').rglob('*.ipynb')):
        notebook=nbformat.read(path,as_version=4)
        errors=[]
        for i,cell in enumerate(notebook.cells):
            if cell.cell_type=='code':
                try: ast.parse(cell.source)
                except SyntaxError as error: errors.append({'cell':i+1,'error':str(error)})
        findings.append({'notebook':str(path.relative_to(ROOT)), 'syntax_errors':errors,
                         'markdown_cells':sum(c.cell_type=='markdown' for c in notebook.cells),
                         'output_images':sum('image/png' in o.get('data',{}) for c in notebook.cells for o in c.get('outputs',[])),
                         'execution_errors':[{'cell':i+1,'type':o.ename,'error':o.evalue} for i,c in enumerate(notebook.cells) for o in c.get('outputs',[]) if o.output_type=='error']})
    lessons={}
    terms={4:['RDD','SparkContext','reduceByKey'],5:['StructType','SparkSession','join','explain'],
           6:['approxQuantile','skewness','kurtosis','histogram'],7:['VectorAssembler','StandardScaler','KMeans','RandomForest','RegressionEvaluator']}
    for path in (ROOT/'documents/course_materials').glob('*.pdf'):
        lesson=next((k for k in terms if f'{k}.' in path.name),None)
        if lesson is None: continue
        reader=PdfReader(path)
        text=[page.extract_text() or '' for page in reader.pages]
        lessons[path.name]={'pages':len(text),'topics':{term:[i+1 for i,t in enumerate(text) if term.lower() in t.lower()] for term in terms[lesson]}}
    (OUT/'static_review.json').write_text(json.dumps({'notebooks':findings,'course_materials':lessons},ensure_ascii=False,indent=2),encoding='utf-8')
    fixes={
      '01_00':'Khôi phục Pyogrio trực tiếp; kiểm tra interpreter, driver, CRS, số ô.',
      '01_01':'Dùng JSON cache; thay nhận xét số học viết sẵn bằng kết quả đối chiếu thật.',
      '01_02':'Kiểm tra cache thật; tắt worker reuse trên Windows; cấu hình native Hadoop cho ghi Parquet.',
      '01_03':'Dùng nguồn GIS đã thu thập, không giả lập phản hồi API.',
      '01_08':'Đọc tệp legacy thay vì sinh từ hệ số; bổ sung df_grid_spark khi Run All độc lập; ghi giới hạn nguồn.',
      '01_10':'Đọc tệp legacy thay vì tạo chuỗi giá từ hệ số; ghi rõ chưa xác minh số liệu chính thức.',
      '01_11':'Ghi rõ mạng nút nhập tay và khoảng cách xấp xỉ, chưa xác minh OSM.',
      '02_01':'Probe endpoint WSL thật, trạng thái từ socket/JMX; bỏ HEALTHY viết sẵn.',
      '02_02':'Lỗi bảng HDFS bắt buộc làm notebook thất bại; không xác nhận ingest giả.',
      '03_02':'Thay Pearson r viết sẵn bằng tính toán; vẽ histogram thật và kiểm tra tổng tần suất.',
      '03_04':'Đồng bộ schema Gold với ML/website, giữ raw/clean/cờ chất lượng, ghi cả Local và HDFS.',
      '04_01':'Giữ k=4 theo cấu hình, không gọi là tối ưu nếu chưa có bằng chứng; giữ thuật toán/seed.',
      '04_02':'Không suy diễn ý nghĩa cụm theo ID cố định; bỏ số thống kê viết sẵn.',
      '04_04':'Chia trước khi fit scaler; giữ 9 đặc trưng, LR/RF, seed và siêu tham số; đọc HDFS nghiêm ngặt.',
      '05_04':'Tie-break tháng gieo để tái lập; xuất lịch serving từ kết quả hiện tại.',
      '05_05':'Giữ trường Gold cần cho website, xuất mới quality/clusters; kiểm tra khóa và số dòng.',
      '06_02':'Fit scaler riêng trên Train của mỗi split; kiểm tra khóa Train/Test và holdout huyện không giao nhau.',
      '06_03':'HDFS benchmark thất bại phải báo lỗi; không dùng None để coi là hoàn thành.',
      '06_05':'Tạo lại JSON/GeoJSON website từ serving mới, không giữ artifact baseline làm kết quả mới.',
    }
    old_errors={}
    for path in OUT.glob('*.error.txt'):
        old_errors[path.stem.replace('.error','')]='Có lỗi được lưu trong log lần chạy trước; xem artifact .error.txt.'
    rows=state['notebooks']
    passed=sum(r['status']=='PASS' for r in rows.values())
    failed=sum(r['status']=='FAIL' for r in rows.values())
    lines=['# Báo cáo rà soát và thực thi Jupyter Notebook — AgriPulse Gia Lai','',
           'Cập nhật: '+datetime.now(ZoneInfo('Asia/Ho_Chi_Minh')).isoformat(),'',
           f'**Tổng: {len(rows)} notebook; đã thực thi xong {passed+failed}; thành công {passed}; còn lỗi {failed}; chưa chạy/xong {len(rows)-passed-failed}.**','',
           '**Trạng thái:** '+('Đã thực thi toàn bộ notebook; xem kiểm chứng dữ liệu/website và giới hạn nguồn bên dưới.' if passed==len(rows) else 'CHƯA HOÀN THÀNH: còn notebook lỗi hoặc chưa chạy xong.'),'',
           '## Môi trường và cách thực thi','',
           '`C:\\Users\\DELL\\AppData\\Local\\Programs\\Python\\Python313\\python.exe`, CPython 3.13.15 x64, Java 17, PySpark 4.2.0. Phiên bản chi tiết: [environment.json](notebook_audit/environment.json). SciPy được cài lại binary wheel cùng phiên bản 1.18.1; Pyogrio 0.13.0/GDAL 3.12.4 hoạt động. Fiona/Rasterio chưa cài vì notebook hiện dùng Pillow/NumPy để đọc raster; không giả nhận đã kiểm thử Rasterio.','',
           'Mỗi notebook được chạy Run All từ cell đầu bằng NotebookClient trong kernel riêng, có start/restart thật, interpreter worker trùng kernel. Output/lỗi được lưu đầy đủ và cập nhật vào notebook nguồn. Exception dừng notebook đó, không chạy qua cell lỗi để tạo PASS. Có thể chạy lại bằng `python scripts/audit_notebooks.py --retry`.','',
           f'Dữ liệu thực được sao chép vào `{WORK}`; namespace HDFS riêng `/agripulse_notebook_audit_20261201`. Không thay raw/reference gốc. SHA-256: {state.get("source_integrity","chưa kiểm tra")}. Baseline downstream chỉ là đầu vào đã có, không chứng minh upstream tái tạo thành công khi upstream còn lỗi.','',
           '## Nguyên nhân lỗi hạ tầng','',
           '- Smart App Control từng chặn DLL Pyogrio/SciPy. Cài lại wheel cùng phiên bản, không tắt bảo vệ Windows; các lượt import/runs cuối là bằng chứng thực tế.',
           '- Windows localhost:9000 do tiến trình Python giữ, không phải NameNode WSL. Client Spark nhận lỗi RPC response invalid length -16777216. Dùng IP WSL được truy vấn thực tế qua `hostname -I`; giữ nguyên tiến trình người dùng.',
           '- JVM chưa có native Hadoop trong library path gây NativeIO.Windows.access0. Đã xác minh `D:/hadoop/bin/hadoop.dll` và đặt `spark.driver.extraJavaOptions=-Djava.library.path=D:/hadoop/bin` trong tiến trình notebook, không sửa PATH toàn máy.',
           '- Giữ phiên WSL trong lúc audit để dịch vụ HDFS không bị kết thúc cùng phiên lệnh khởi động. Không format NameNode. Xem [log HDFS](notebook_audit/hdfs-commands.log).','',
           '## Bảng tổng hợp từng notebook','',
           '| Notebook | Code/tổng cell | Trạng thái | Lỗi phát hiện và sửa | Thời gian lần cuối (s) | Output |',
           '|---|---:|---|---|---:|---|']
    for path,row in rows.items():
        stem=Path(path).stem; prefix=stem[:5]
        detail=fixes.get(prefix,'Cấu hình root/WSL và native Hadoop rõ ràng; giữ phương pháp gốc.')
        if row['status']=='FAIL':
            artifact=nbformat.read(OUT/Path(path).name,as_version=4)
            errors=[o for c in artifact.cells for o in c.get('outputs',[]) if o.output_type=='error']
            message=(errors[-1].ename+': '+str(errors[-1].evalue)[:250]) if errors else row.get('error','')[-250:]
            detail='**Còn lỗi:** '+message+'; '+detail
        lines.append(f'| {stem} | {row["code_cells"]}/{row["cells"]} | {row["status"]} | {detail.replace("|","/").replace(chr(10)," ")} | {row.get("seconds",0):.2f} | [ipynb](notebook_audit/{Path(path).name}) |')
    lines+=['','## Kiểm kê dữ liệu và chất lượng','']
    inventory_path=OUT/'data_inventory.json'
    if inventory_path.exists():
        inventory=json.loads(inventory_path.read_text(encoding='utf-8'))
        quality=json.loads((OUT/'data_quality.json').read_text(encoding='utf-8'))
        lines+=['Số dòng/cột lấy từ file thật; byte/tệp tính từ filesystem. Xem [kiểm kê đầy đủ](notebook_audit/data_inventory.json) và [null/khóa/IQR/schema](notebook_audit/data_quality.json). IQR outlier là dấu hiệu thống kê, không tự động coi là dữ liệu sai.','',
                '| Tập dữ liệu dạng bảng | Dòng | Cột | Tệp | MiB | Duplicate khóa ứng viên | Null (tổng ô) |',
                '|---|---:|---:|---:|---:|---:|---:|']
        for row in inventory:
            if 'rows' not in row: continue
            q=quality.get(row['dataset'],{})
            lines.append(f'| {row["dataset"]} | {row["rows"]:,} | {row["columns"]} | {row["files"]} | {row["bytes"]/1024**2:.3f} | {q.get("duplicate_key_rows","N/A")} | {sum(q.get("nulls",{}).values())} |')
        errors=[r for r in inventory if r['status']=='ERROR']
        lines+=['',f'Kiểm kê: {len(inventory)} tập/tệp, {len(errors)} lỗi đọc. Các khóa trong JSON là khóa ứng viên được liệt kê rõ; bảng tổng hợp theo huyện/tháng không mặc nhiên có khóa grid_id.']
        for error in errors: lines.append('- ERROR '+error['dataset']+': '+error['error'])
    else:
        lines+=['CHƯA CHẠY kiểm kê đầy đủ. Không xác nhận kiểm chứng dữ liệu hoàn tất.']
    lines+=['','## Train/Test, biểu đồ và phương pháp theo bài giảng','',
            '- 04_04 chia randomSplit seed=42 trước khi fit StandardScaler; fit trên Train, transform Test. 06_02 dùng scaler riêng cho random split và holdout 6 huyện; kiểm tra grid_id/huyện giao nhau bằng intersection. Giữ 9 đặc trưng, LR/RF, số cây và độ sâu; không tối ưu chỉ số bằng cách thay split.',
            '- Random split vẫn có tự tương quan không gian; so sánh với holdout huyện mới cho thấy khả năng khái quát ra vùng khác. Winsorization ở bước tạo Gold dùng thống kê toàn vùng: đây là giới hạn tiền xử lý còn lại, không tuyên bố toàn bộ quy trình đã độc lập với Test. Nhãn GAEZ là năng suất tiềm năng mô phỏng, không phải ground truth năng suất hộ dân. Không thay nhãn GAEZ thiếu bằng 0 trong Train/Test; số hàng loại được tính từ dữ liệu.',
            '- Histogram dựa trên RDD.histogram; tổng tần suất được đối chiếu số giá trị hợp lệ. Hệ số Pearson tính trực tiếp, không dùng nhận xét số học viết sẵn. Xem output PNG và bảng thống kê trong 03_02.',
            '- Các chỉ số huấn luyện, benchmark và phân bố FAO nằm trong output thực thi; không chép chỉ số cũ sang kết quả mới.',
            '- Giữ k=4 theo cấu hình dự án, có bảng Silhouette/WSS k=3..7; không gọi k=4 là tối ưu nếu bằng chứng không hỗ trợ. ID cụm không tự có ý nghĩa địa lý cố định.','',
            '| Tài liệu gốc | Phương pháp đối chiếu | Trang PDF chứa thuật ngữ |','|---|---|---|']
    for name,lesson in lessons.items():
        lines.append('| '+name+' | '+', '.join(lesson['topics'])+' | '+'; '.join(term+': '+','.join(map(str,pages[:12])) for term,pages in lesson['topics'].items())+' |')
    lines+=['','Đã đọc PDF gốc; bảng trang là số trang PDF do pypdf trích xuất, không mặc nhiên khớp số trang slide cũ. Tài liệu BTH9 được nhắc trong notebook chưa có file riêng trong bộ tài liệu đã cung cấp, nên không xác nhận các trích dẫn trang BTH9. Xem [static_review.json](notebook_audit/static_review.json).','',
            '## Website','']
    test_path=OUT/'website-tests.txt'
    if test_path.exists():
        text=test_path.read_text(encoding='utf-8')
        lines+=['Kiểm thử API/DSS/SPA trên dữ liệu audit mới: [log đầy đủ](notebook_audit/website-tests.txt).','', '```text', '\n'.join(text.splitlines()[-12:]), '```']
    else: lines+=['CHƯA CHẠY kiểm thử website trên output mới. Không coi website đã được xác nhận.']
    lines+=['','## Giới hạn và vấn đề chưa giải quyết','',
            '- Nguồn NSO/giá legacy từng được tạo từ bảng giá trị/hệ số. Đã bỏ khối sinh lại trong notebook, giữ nguyên file gốc và ghi rõ provenance chưa xác minh. Run All thành công chỉ kiểm chứng xử lý kỹ thuật, không hợp thức hóa nguồn này thành quan sát chính thức.',
            '- Hạ tầng dùng nút tọa độ nhập tay, chưa có mạng đường OSM gốc để xác minh. Khoảng cách tới nút không phải quãng đường vận chuyển thực tế.',
            '- Các ngưỡng nông học và chi phí giả định không thay thế khảo sát thực địa; chức năng website không được coi là dự báo lợi nhuận đã kiểm chứng.',
            '- Chỉ số data_reliability_score trong Gold được làm rõ là tỷ lệ 4 trường nguồn có dữ liệu (độ cao, độ dốc, pH, nhiệt độ); khoảng cách khí hậu được lưu riêng. Chỉ số chất lượng này không đưa vào vector ML. Không xem là xác suất đúng.',
            '- Dự báo Open-Meteo từ cache có thời điểm thu thập riêng; không xác nhận là dự báo hiện tại khi không gọi API mới.',
            '- Pandas 3.0.6 vẫn phát cảnh báo tương thích từ PySpark; không nâng/hạ toàn bộ môi trường chỉ để xóa cảnh báo. Kết luận dựa trên các cell thực thi thật.',
            '- Cài lại wheel khôi phục import nhưng không sửa chính sách Smart App Control; nếu tái diễn cần kiểm tra CodeIntegrity theo hướng dẫn môi trường.',
            '', 'Nguồn kỹ thuật chính thức: [Hadoop Windows native requirements](https://cwiki.apache.org/confluence/spaces/HADOOP2/pages/120730292/WindowsProblems), [Pyogrio binary wheels](https://pyogrio.readthedocs.io/en/latest/install.html).','']
    (ROOT/'reports/notebook_audit_report.md').write_text('\n'.join(lines),encoding='utf-8')
    print('Report written:',passed,'PASS,',failed,'FAIL')


if __name__=='__main__': main()
