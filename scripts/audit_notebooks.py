"""Run all project notebooks in restarted kernels against isolated real data copies.

Run with Python 3.13 from the project root. --retry selects failed/not-run notebooks.
All exceptions are recorded as failures; a failed notebook never resumes mid-cell.
"""
from __future__ import annotations
import argparse
import hashlib
import importlib.metadata as metadata
import json
import os
import shutil
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import nbformat
from jupyter_client import KernelManager
from nbclient import NotebookClient

ROOT = Path(__file__).resolve().parents[1]
WORK = ROOT / ".runtime/notebook_audit_workspace"
OUT = ROOT / "reports/notebook_audit"
REPORT = ROOT / "reports/notebook_audit_report.md"
STATE = OUT / "state.json"
HDFS_PATH = "/agripulse_notebook_audit_20261201"


def file_hash(path):
    result = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            result.update(block)
    return result.hexdigest()


def source_hashes():
    return {str(p.relative_to(ROOT)): file_hash(p) for folder in ["raw", "reference"]
            for p in (ROOT / "data" / folder).rglob("*") if p.is_file()}


def wsl_path(path):
    return "/mnt/" + path.drive[0].lower() + "/" + path.as_posix().split(":/", 1)[1]


def hdfs(*args):
    command = ["wsl", "-d", "Ubuntu", "--", "/home/nguyen/bigdata/hadoop/bin/hdfs", "dfs", *args]
    result = subprocess.run(command, capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=180)
    with (OUT / "hdfs-commands.log").open("a", encoding="utf-8") as stream:
        stream.write(repr(command) + "\n" + result.stdout + result.stderr + "\n")
    result.check_returncode()
    return result


def report(state):
    rows = state["notebooks"]
    passed = sum(r["status"] == "PASS" for r in rows.values())
    failed = sum(r["status"] == "FAIL" for r in rows.values())
    lines = ["# Báo cáo rà soát và thực thi toàn bộ Jupyter Notebook", "",
             "Cập nhật: " + datetime.now(ZoneInfo("Asia/Ho_Chi_Minh")).isoformat(), "",
             f"Tổng notebook: {len(rows)}. Đã chạy xong: {passed + failed}. Thành công: {passed}. Còn lỗi: {failed}. Chưa chạy/chưa xong: {len(rows)-passed-failed}.", "",
             "**Trạng thái:** " + ("Đã chạy đủ, cần xem các giới hạn kiểm chứng bên dưới." if passed == len(rows) else "CHƯA HOÀN THÀNH — không coi các notebook chưa chạy hoặc còn lỗi là thành công."), "",
             "## Môi trường và bảo vệ dữ liệu", "",
             f"Interpreter: `{sys.executable}`; Python `{sys.version.split()[0]}`. Mỗi notebook có kernel riêng, restart trước Run All. Không bỏ qua cell lỗi.",
             f"Dữ liệu thực được sao chép vào `{WORK}`; HDFS riêng: `{HDFS_PATH}`. Cấu hình root được truyền qua biến môi trường, không thay thuật toán hay giả lập backend. Không ghi vào raw/reference gốc.",
             "Các output downstream có thể dùng baseline đã tồn tại nếu notebook upstream thất bại; không được coi đó là bằng chứng pipeline tái tạo hoàn chỉnh. Trạng thái PASS chỉ nói notebook đó Run All không lỗi.",
             "Hash raw/reference: " + state.get("source_integrity", "đang kiểm tra") + ".", "",
             "## Bảng thực thi", "",
             "| Notebook | Cell (code/tổng) | Trạng thái | Cell lỗi | Lỗi / sửa lỗi | Giây | Output thực thi |",
             "|---|---:|---|---:|---|---:|---|"]
    for path, row in rows.items():
        error = row.get("error", "").replace("|", "/").replace("\n", " ")[:300]
        fix = row.get("fix", "")
        artifact = f"[notebook](notebook_audit/{Path(path).name})" if row.get("artifact") else "—"
        lines.append(f"| {Path(path).stem} | {row['code_cells']}/{row['cells']} | {row['status']} | {row.get('failed_cell','—')} | {error or fix or '—'} | {row.get('seconds',0):.1f} | {artifact} |")
    lines += ["", "## Các sửa đổi và giới hạn cần đọc", "",
              "- Root dữ liệu/HDFS được cấu hình rõ ràng; interpreter worker trùng kernel. Mã kiểm thử, trạng thái và log nằm trong `reports/notebook_audit/`.",
              "- Đọc cache NASA/Open-Meteo, không gọi lại API để tạo kết quả HTTP giả. Đầu vào thiếu sẽ báo lỗi.",
              "- Không sinh lại chuỗi NSO/giá từ hệ số. Tệp legacy được giữ nguyên, chưa xác minh là quan sát chính thức. Hạ tầng OSM hiện dùng tọa độ xấp xỉ nhập tay, chưa phải mạng đường tải trực tiếp.",
              "- Sửa rò rỉ scaler: chia Train/Test trước, chỉ fit trên Train; giữ seed, đặc trưng, thuật toán và siêu tham số. Đánh giá không gian vẫn giữ holdout huyện riêng.",
              "- Bảng HEALTHY HDFS phải lấy probe/JMX thật; lỗi đồng bộ phải raise, không chỉ in cảnh báo rồi xác nhận thành công.",
              "- Bài 4: SparkContext/RDD, lazy transformations/actions; Bài 5: schema, DataFrame/SparkSQL, join và explain; Bài 6: missing/IQR/chuẩn hóa/tương quan; Bài 7: Spark ML, feature transformers, clustering/regression/evaluator. Đã đọc PDF gốc trong documents/course_materials; không mặc nhiên xác nhận các số trang cũ ghi trong notebook là đúng.",
              "- Kết quả RF là xấp xỉ nhãn năng suất tiềm năng GAEZ, không phải năng suất hộ dân. Chia ngẫu nhiên vẫn có nguy cơ tương quan không gian; xem phép thử holdout ở 06_02.",
              "", "## Kiểm kê và kiểm chứng dữ liệu", "",
              "Xem `data_inventory.json`, `data_quality.json`, `environment.json`, `static_review.json`, `website-tests.txt` trong thư mục audit khi các bước tương ứng đã chạy. Không có file hoặc trạng thái còn lỗi nghĩa là chưa được kiểm chứng.", ""]
    REPORT.write_text("\n".join(lines), encoding="utf-8")
    STATE.write_text(json.dumps(state, ensure_ascii=False, indent=2), encoding="utf-8")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--retry", action="store_true")
    parser.add_argument("--only", default="")
    parser.add_argument("--from-notebook", default="")
    args = parser.parse_args()
    sys.path.insert(0, str(ROOT))
    from src.notebook_runtime import HDFS_ROOT as default_hdfs_root
    hdfs_authority = default_hdfs_root.rsplit("/", 1)[0]
    OUT.mkdir(parents=True, exist_ok=True)
    paths = sorted((ROOT / "notebooks").rglob("*.ipynb"))
    state = json.loads(STATE.read_text(encoding="utf-8")) if STATE.exists() else {"notebooks": {}}
    for path in paths:
        key = str(path.relative_to(ROOT))
        nb = nbformat.read(path, as_version=4)
        row = state["notebooks"].setdefault(key, {"status": "NOT_RUN"})
        row.update(cells=len(nb.cells), code_cells=sum(c.cell_type == "code" for c in nb.cells))
    hashes_path = OUT / "source-hashes-before.json"
    if not hashes_path.exists():
        hashes_path.write_text(json.dumps(source_hashes(), indent=2), encoding="utf-8")
    original_hashes = json.loads(hashes_path.read_text(encoding="utf-8"))
    environment = {"executable": sys.executable, "python": sys.version,
                   "packages": {d.metadata["Name"]: d.version for d in metadata.distributions()},
                   "hdfs": HDFS_PATH, "work": str(WORK)}
    (OUT / "environment.json").write_text(json.dumps(environment, indent=2), encoding="utf-8")
    if not WORK.exists():
        WORK.mkdir(parents=True)
        for name in ["data", "src", "config", "models", "notebooks", "documents", "application", "tests", "scripts"]:
            if (ROOT / name).is_dir():
                shutil.copytree(ROOT / name, WORK / name, ignore=shutil.ignore_patterns("node_modules", "__pycache__", ".pytest_cache"))
        shutil.copy2(ROOT / "requirements.txt", WORK / "requirements.txt")
        hdfs("-cp", "/agripulse", HDFS_PATH)
    shutil.copy2(ROOT / "src/notebook_runtime.py", WORK / "src/notebook_runtime.py")
    # The backend and tests import scripts.update_open_meteo_forecast.
    shutil.copytree(ROOT / "scripts", WORK / "scripts", dirs_exist_ok=True,
                    ignore=shutil.ignore_patterns("__pycache__"))
    report(state)
    for path in paths:
        key = str(path.relative_to(ROOT))
        row = state["notebooks"][key]
        if args.only and not path.name.startswith(args.only):
            continue
        if args.from_notebook and path.stem < args.from_notebook:
            continue
        if args.retry and row["status"] == "PASS":
            continue
        # G1 staging must reach audit HDFS before G2 validates/uses it.
        if path.name.startswith("02_01"):
            for folder in ["staging", "processed", "serving"]:
                # -put -f merges directory contents and leaves older part files.
                # Replace ONLY this audit namespace's derived directory.
                target = HDFS_PATH + "/" + folder
                assert HDFS_PATH.startswith("/agripulse_notebook_audit_")
                assert target in {HDFS_PATH+"/"+name for name in ["staging","processed","serving"]}
                hdfs("-rm", "-r", "-f", target)
                hdfs("-put", "-f", wsl_path(WORK / "data" / folder), HDFS_PATH)
        nb = nbformat.read(path, as_version=4)
        for cell in nb.cells:
            if cell.cell_type == "code":
                cell.outputs = []
                cell.execution_count = None
        mirror_path = WORK / path.relative_to(ROOT)
        mirror_path.parent.mkdir(parents=True, exist_ok=True)
        row.update(status="RUNNING", error="", failed_cell=None, artifact=True)
        report(state)
        print("START", path.stem, flush=True)
        start = time.perf_counter()
        manager = KernelManager(kernel_name="python3")
        manager.kernel_spec.argv[0] = sys.executable
        env = os.environ.copy()
        env.update(AGRIPULSE_PROJECT_ROOT=str(WORK), AGRIPULSE_HDFS_ROOT=hdfs_authority+HDFS_PATH,
                   PYTHONUTF8="1", PYSPARK_PYTHON=sys.executable, PYSPARK_DRIVER_PYTHON=sys.executable)
        def progress(cell, cell_index, **kwargs):
            row["current_cell"] = cell_index + 1
            print("CELL", path.stem, cell_index + 1, flush=True)
        try:
            manager.start_kernel(cwd=str(mirror_path.parent), env=env)
            manager.restart_kernel(now=True, cwd=str(mirror_path.parent), env=env)
            NotebookClient(nb, km=manager, timeout=900, allow_errors=False, on_cell_start=progress).execute()
            row["status"] = "PASS"
        except Exception as error:
            row.update(status="FAIL", error=str(error)[-2000:], failed_cell=row.get("current_cell"))
            (OUT / (path.stem + ".error.txt")).write_text(str(error), encoding="utf-8")
            print("FAIL", path.stem, str(error)[-300:], flush=True)
        finally:
            row["seconds"] = round(time.perf_counter() - start, 3)
            nbformat.write(nb, OUT / path.name)
            nbformat.write(nb, mirror_path)
            # Save genuine current outputs to source notebook, including failure output.
            nbformat.write(nb, path)
            if manager.has_kernel:
                manager.shutdown_kernel(now=True)
            current_hashes = source_hashes()
            state["source_integrity"] = "PASS: raw/reference không thay đổi" if current_hashes == original_hashes else "FAIL: có thay đổi raw/reference"
            report(state)
            if current_hashes != original_hashes:
                raise RuntimeError("Source data integrity check failed")
        print(row["status"], path.stem, row["seconds"], "seconds", flush=True)


if __name__ == "__main__":
    main()
