"""Apply path portability and audit explanations without changing source data."""
import ast
import io
import json
import tokenize
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
BOOTSTRAP = '''# Resolve project paths explicitly; an audit can use an isolated data copy.
import os
import sys
from pathlib import Path
_source_root = next(p for p in [Path.cwd(), *Path.cwd().parents] if (p / "src/notebook_runtime.py").is_file())
if str(_source_root) not in sys.path:
    sys.path.insert(0, str(_source_root))
from src.notebook_runtime import PROJECT_ROOT, HDFS_ROOT, HDFS_PATH, wsl_path
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
os.environ.setdefault("HADOOP_HOME", r"D:\\hadoop")
os.environ.setdefault("hadoop.home.dir", os.environ["HADOOP_HOME"])
print("Interpreter:", sys.executable)
print("Project root:", PROJECT_ROOT, "| HDFS:", HDFS_ROOT)

'''


def portable(source):
    lines = source.splitlines(keepends=True)
    offsets = [0]
    for line in lines:
        offsets.append(offsets[-1] + len(line))
    changes = []
    for token in tokenize.generate_tokens(io.StringIO(source).readline):
        if token.type != tokenize.STRING:
            continue
        try:
            value = ast.literal_eval(token.string)
        except (ValueError, SyntaxError):
            continue
        if not isinstance(value, str):
            continue
        normalized = value.replace("\\", "/")
        replacement = None
        prefix = "D:/BigData/AgriPulse_GiaLai"
        if normalized.startswith(prefix):
            relative = normalized[len(prefix):].lstrip("/")
            replacement = f"str(PROJECT_ROOT / {relative!r})" if relative else "str(PROJECT_ROOT)"
        elif normalized.startswith("../../"):
            replacement = f"str(PROJECT_ROOT / {normalized[6:]!r})"
        elif "/mnt/d/BigData/AgriPulse_GiaLai" in value or "/agripulse" in value:
            replacement = token.string
            if "/mnt/d/BigData/AgriPulse_GiaLai" in value:
                replacement += '.replace("/mnt/d/BigData/AgriPulse_GiaLai", wsl_path(PROJECT_ROOT))'
            if "hdfs://localhost:9000/agripulse" in value:
                replacement += '.replace("hdfs://localhost:9000/agripulse", HDFS_ROOT)'
            elif "/agripulse" in value:
                replacement += '.replace("/agripulse", HDFS_PATH)'
        if replacement:
            a = offsets[token.start[0] - 1] + token.start[1]
            b = offsets[token.end[0] - 1] + token.end[1]
            changes.append((a, b, "(" + replacement + ")"))
    for a, b, value in reversed(changes):
        source = source[:a] + value + source[b:]
    return source


def save(path, notebook):
    path.write_text(json.dumps(notebook, ensure_ascii=False, indent=1) + "\n", encoding="utf-8")


def main():
    backup = ROOT / ".runtime/notebook_source_backup"
    backup.mkdir(exist_ok=True)
    for path in sorted((ROOT / "notebooks").rglob("*.ipynb")):
        notebook = json.loads(path.read_text(encoding="utf-8"))
        if not (backup / path.name).exists():
            (backup / path.name).write_bytes(path.read_bytes())
        first = True
        stage = path.parent.name[:2]
        methods = {
            "01": "Đọc nguồn đã có, kiểm tra schema/khóa/đơn vị rồi xuất staging; dữ liệu lưới không phải trạm thực địa.",
            "02": "Dùng HDFS thật, SparkContext/RDD và DataFrame/SparkSQL; phân biệt lỗi dịch vụ với dữ liệu rỗng.",
            "03": "Dùng schema, kiểm tra khóa và missing, approxQuantile/IQR, thống kê và chuẩn hóa theo Bài 5–6. Chuẩn hóa cho mô hình giám sát phải fit riêng trên Train.",
            "04": "Dùng Spark ML: VectorAssembler, StandardScaler, KMeans, hồi quy và evaluator theo Bài 7. Nhãn GAEZ là năng suất tiềm năng mô phỏng; chỉ số không chứng minh năng suất thực địa.",
            "05": "Áp dụng quy tắc nông học lên từng ô × cây × tháng. Ngưỡng là cấu hình mô hình; thống kê phải tính từ dữ liệu. Khuyến nghị cần kiểm chứng sử dụng đất và thực địa.",
            "06": "Kiểm chứng chất lượng, khóa liên kết, rò rỉ không gian, benchmark lặp và hợp đồng dữ liệu website; không dùng output cũ làm bằng chứng chạy mới.",
        }
        for cell in notebook["cells"]:
            if cell["cell_type"] == "code":
                source = "".join(cell["source"])
                if "# Resolve project paths explicitly" not in source:
                    source = portable(source)
                    if first:
                        source = BOOTSTRAP + source
                first = False
                ast.parse(source)
                cell["source"] = source.splitlines(keepends=True)
        if not any("## Hướng dẫn tái lập và diễn giải" in "".join(c.get("source", [])) for c in notebook["cells"]):
            text = ("## Hướng dẫn tái lập và diễn giải\n\n"
                    "**Mục đích:** " + path.stem.replace("_", " ") + ".\n\n"
                    "**Phương pháp:** " + methods[stage] + "\n\n"
                    "**Thực thi:** Restart Kernel rồi Run All từ thư mục notebook. Các đầu vào của giai đoạn trước phải tồn tại; không phụ thuộc biến của notebook khác. "
                    "`AGRIPULSE_PROJECT_ROOT` và `AGRIPULSE_HDFS_ROOT` cho phép chạy trên bản sao dữ liệu/namespace HDFS riêng, giữ dữ liệu gốc.\n\n"
                    "**Ý nghĩa kết quả:** bảng và biểu đồ bên dưới được tính khi chạy; đối chiếu số dòng, khóa, missing và sai lệch thay vì chỉ dựa vào thông báo thành công. "
                    "Xem `reports/notebook_audit_report.md` để biết lần chạy thực tế và giới hạn nguồn dữ liệu.\n")
            notebook["cells"].append({"cell_type": "markdown", "metadata": {}, "source": text.splitlines(keepends=True)})
        save(path, notebook)


if __name__ == "__main__":
    main()
