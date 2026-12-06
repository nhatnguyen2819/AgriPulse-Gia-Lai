# CELL 6
# Resolve project paths explicitly; an audit can use an isolated data copy.
import os
import sys
from pathlib import Path
_source_root = next(p for p in [Path.cwd(), *Path.cwd().parents] if (p / "src/notebook_runtime.py").is_file())
if str(_source_root) not in sys.path:
    sys.path.insert(0, str(_source_root))
from src.notebook_runtime import PROJECT_ROOT, HDFS_ROOT, HDFS_PATH, wsl_path
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
os.environ.setdefault("HADOOP_HOME", r"D:\hadoop")
os.environ.setdefault("hadoop.home.dir", os.environ["HADOOP_HOME"])
print("Interpreter:", sys.executable)
print("Project root:", PROJECT_ROOT, "| HDFS:", HDFS_ROOT)

# 1. Kiểm tra kết nối mạng và trạng thái cổng dịch vụ Hadoop HDFS 
import socket
import requests
import json
import os
import sys
import subprocess
from datetime import datetime

print("=" * 80)
print(f"AGRIPULSE GIA LAI - KIỂM TRA DỊCH VỤ HADOOP HDFS [{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}]")
print("=" * 80)

# Danh mục các cổng dịch vụ then chốt của cụm Hadoop 
services = [
    {"name": "HDFS NameNode RPC Service", "host": __import__("urllib.parse", fromlist=["urlsplit"]).urlsplit(HDFS_ROOT).hostname, "port": 9000, "role": "Master RPC Endpoint for Spark & Clients"},
    {"name": "HDFS NameNode Web UI", "host": "127.0.0.1", "port": 9870, "role": "Master Management & Metrics Dashboard"},
    {"name": "HDFS Secondary NameNode Web UI", "host": "127.0.0.1", "port": 9868, "role": "Periodic Checkpoint Node (FsImage/EditLog)"},
    {"name": "HDFS DataNode Web UI", "host": "127.0.0.1", "port": 9864, "role": "Worker Node Storage & Health Dashboard"}
]

print(f"{'Dịch vụ HDFS':<32} | {'Host:Port':<16} | {'Trạng thái':<12} | {'Vai trò kiến trúc'}")
print("-" * 80)

for s in services:
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.settimeout(2.0)
    result = sock.connect_ex((s["host"], s["port"]))
    sock.close()
    
    s["reachable"] = result == 0
    status_str = "HOẠT ĐỘNG (OPEN)" if result == 0 else "KHÔNG PHẢN HỒI"
    print(f"{s['name']:<32} | {s['host'] + ':' + str(s['port']):<16} | {status_str:<12} | {s['role']}")

print("-" * 80)


# CELL 7
# 2. Truy vấn chỉ số quản trị cụm phân tán từ NameNode JMX REST API (Bài 2, Trang 20-25)
url_fsnamesystem = "http://localhost:9870/jmx?qry=Hadoop:service=NameNode,name=FSNamesystem"
url_fsstate = "http://localhost:9870/jmx?qry=Hadoop:service=NameNode,name=FSNamesystemState"

resp_fs = requests.get(url_fsnamesystem, timeout=5)
resp_st = requests.get(url_fsstate, timeout=5)

if resp_fs.status_code == 200 and resp_st.status_code == 200:
    bean_fs = resp_fs.json().get("beans", [{}])[0]
    bean_st = resp_st.json().get("beans", [{}])[0]
    
    print("=" * 80)
    print("BÁO CÁO TELEMETRY QUẢN TRỊ TỪ NAMENODE JMX (FSNamesystem):")
    print("=" * 80)
    
    cap_total_gb = bean_fs.get("CapacityTotalGB", 0)
    cap_used_gb = bean_fs.get("CapacityUsedGB", 0)
    cap_rem_gb = bean_fs.get("CapacityRemainingGB", 0)
    blocks_total = bean_fs.get("BlocksTotal", 0)
    files_total = bean_fs.get("FilesTotal", 0)
    missing_blocks = bean_fs.get("MissingBlocks", 0)
    corrupt_blocks = bean_fs.get("CorruptBlocks", 0)
    live_nodes = bean_st.get("NumLiveDataNodes", 0)
    dead_nodes = bean_st.get("NumDeadDataNodes", 0)
    fs_state = bean_st.get("FSState", "Unknown")
    
    print(f"Trạng thái hệ thống tập tin (FSState) : {fs_state}")
    print(f"Số nút lưu trữ đang sống (Live Nodes) : {live_nodes} nút (Dead Nodes: {dead_nodes})")
    print(f"Tổng dung lượng định cấu hình (Capacity) : {cap_total_gb:,.2f} GB")
    print(f"Dung lượng HDFS đã dùng (DFS Used)     : {cap_used_gb:,.2f} GB ({(cap_used_gb/cap_total_gb*100 if cap_total_gb>0 else 0):.4f}%)")
    print(f"Dung lượng khả dụng còn lại (Remaining): {cap_rem_gb:,.2f} GB")
    print(f"Tổng số tập tin được quản lý (Files)   : {files_total:,} tập tin/thư mục")
    print(f"Tổng số khối dữ liệu phân tán (Blocks) : {blocks_total:,} blocks")
    print(f"Số khối bị thiếu (Missing Blocks)      : {missing_blocks} (Mức độ an toàn: {'100% AN TOÀN' if missing_blocks == 0 else 'CẢNH BÁO'})")
    print(f"Số khối bị lỗi (Corrupt Blocks)        : {corrupt_blocks}")
    print("=" * 80)
else:
    print(f"Lỗi truy vấn JMX API: Status Code {resp_fs.status_code}")


# CELL 8
# 3. Thực thi lệnh quản trị hdfs dfsadmin -report qua WSL2 (Bài 2, Trang 28-30)
cmd_report = ["wsl", "bash", "-c", "/home/nguyen/bigdata/hadoop/bin/hdfs dfsadmin -report"]
res_report = subprocess.run(cmd_report, capture_output=True, text=True, check=True)

print("=" * 80)
print("KẾT QUẢ THỰC THI LỆNH: hdfs dfsadmin -report")
print("=" * 80)
print(res_report.stdout)


# CELL 9
# 4. Kiểm tra mức sử dụng lưu trữ của thư mục /agripulse trên HDFS (Bài 2, Trang 31-35)
cmd_df = ["wsl", "bash", "-c", ("/home/nguyen/bigdata/hadoop/bin/hdfs dfs -df -h /agripulse".replace("/agripulse", HDFS_PATH))]
res_df = subprocess.run(cmd_df, capture_output=True, text=True, check=True)

print("=" * 80)
print(("KẾT QUẢ LỆNH: hdfs dfs -df -h /agripulse".replace("/agripulse", HDFS_PATH)))
print("=" * 80)
print(res_df.stdout)

cmd_du = ["wsl", "bash", "-c", ("/home/nguyen/bigdata/hadoop/bin/hdfs dfs -du -h /agripulse".replace("/agripulse", HDFS_PATH))]
res_du = subprocess.run(cmd_du, capture_output=True, text=True, check=True)

print("=" * 80)
print(("KẾT QUẢ LỆNH: hdfs dfs -du -h /agripulse".replace("/agripulse", HDFS_PATH)))
print("=" * 80)
print(res_du.stdout)


# CELL 10
# 5. Khởi tạo Spark DataFrame tổng hợp báo cáo kiểm tra cụm Hadoop HDFS (Bài 5, Trang 12-22)
import os
import sys

# Thiết lập biến môi trường chuẩn cho Spark Driver & Worker
os.environ["HADOOP_HOME"] = r"D:\hadoop"
os.environ["hadoop.home.dir"] = r"D:\hadoop"
os.environ["PATH"] = r"D:\hadoop\bin;" + os.environ.get("PATH", "")
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType
import pyspark.sql.functions as fn

spark = SparkSession.builder \
    .master("local[*]") \
    .appName("AgriPulse Gia Lai - 02_01 Kiem Tra Hadoop HDFS") \
    .config("spark.driver.memory", "4g") \
    .config("spark.python.use.daemon", "false") \
    .config("spark.python.worker.reuse", "false") \
    .config("spark.sql.execution.arrow.pyspark.enabled", "true") \
    .config("spark.driver.extraJavaOptions", "-Djava.library.path=D:/hadoop/bin") \
    .getOrCreate()

sc = spark.sparkContext
sc.setLogLevel("ERROR")

# Lược đồ bảng tổng hợp trạng thái các thành phần kiến trúc HDFS
schema_audit = StructType([
    StructField("component_id", StringType(), False),
    StructField("component_name", StringType(), False),
    StructField("service_endpoint", StringType(), False),
    StructField("port_number", IntegerType(), False),
    StructField("operating_status", StringType(), False),
    StructField("architecture_role", StringType(), False),
    StructField("metric_value", StringType(), False)
])

audit_data = [
    (str(i), service["name"], f"{service['host']}:{service['port']}", service["port"],
     "HEALTHY" if service["reachable"] else "UNREACHABLE", service["role"],
     f"live_nodes={live_nodes}; files={files_total}; blocks={blocks_total}")
    for i, service in enumerate(services)
]
assert all(service["reachable"] for service in services), "Có dịch vụ HDFS không truy cập được"
assert live_nodes > 0 and missing_blocks == 0 and corrupt_blocks == 0

df_hdfs_audit = spark.createDataFrame(audit_data, schema=schema_audit)

print("=" * 80)
print("LƯỢC ĐỒ BẢNG KIỂM TRA HẠ TẦNG HDFS (printSchema):")
print("=" * 80)
df_hdfs_audit.printSchema()

print("=" * 80)
print("BẢNG TỔNG HỢP KIỂM TRA HẠ TẦNG LƯU TRỮ HADOOP HDFS (show):")
print("=" * 80)
df_hdfs_audit.select(
    "component_id", "component_name", "service_endpoint", "operating_status", "metric_value"
).show(truncate=False)

print(f"Tổng số dịch vụ kiểm tra: {df_hdfs_audit.count()} thành phần. Trạng thái được xác định từ probe và JMX thực tế.")

spark.stop()
