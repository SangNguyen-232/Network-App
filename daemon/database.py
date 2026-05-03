import json
import os
import re

# Thư mục gốc dự án (ComNet_Ass), không phụ thuộc nơi bạn chạy lệnh py
_PROJECT_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))


def load_json(filename, default_value):
    path = os.path.join(_PROJECT_ROOT, "db", filename)
    if os.path.exists(path):
        with open(path, "r", encoding="utf-8") as f:
            try:
                return json.load(f)
            except json.JSONDecodeError:
                return default_value
    return default_value


def save_json(filename, data):
    db_dir = os.path.join(_PROJECT_ROOT, "db")
    if not os.path.exists(db_dir):
        os.makedirs(db_dir)

    path = os.path.join(db_dir, filename)
    with open(path, "w", encoding="utf-8") as f:
        json.dump(data, f, indent=4, ensure_ascii=False)


def get_cluster_nodes_from_config(config_path="config/proxy.conf"):
    nodes = set()
    full_path = os.path.join(_PROJECT_ROOT, config_path)

    try:
        with open(full_path, "r") as f:
            for line in f:
                stripped = line.lstrip()
                if not stripped or stripped.startswith("#"):
                    continue
                if "proxy_pass" in line:
                    match = re.search(r'http://([^:]+):(\d+)', line)
                    if match:
                        ip = match.group(1).strip()
                        port = int(match.group(2))
                        nodes.add((ip, port))

        if not nodes:
            print(f"[\033[93mCẢNH BÁO\033[0m] Đã đọc file {full_path} nhưng không tìm thấy IP nào!")

    except Exception as e:
        print(f"[\033[91mLỖI NGHIÊM TRỌNG\033[0m] Không thể đọc file cấu hình tại: {full_path}")
        print(f"Chi tiết lỗi: {e}")
        return []

    return list(nodes)
