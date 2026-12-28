"""Xem các version hoặc trỏ alias "current" về version cũ. Chạy trong pod mlflow, xem rollback.md.

python model-alias.py            liệt kê version
python model-alias.py <version>  đổi alias
"""
import os
import sys

from mlflow.tracking import MlflowClient

NAME, ALIAS = "purchase_prediction_model", "current"
client = MlflowClient(os.getenv("RUNBOOK_MLFLOW_URI", "http://localhost:5000"))

if len(sys.argv) > 1:
    version = client.get_model_version(NAME, sys.argv[1]).version  # lỗi nếu version không tồn tại
    client.set_registered_model_alias(NAME, ALIAS, version)

current = client.get_registered_model(NAME).aliases.get(ALIAS)
for v in sorted(client.search_model_versions(f"name='{NAME}'"), key=lambda v: int(v.version)):
    mark = f"  <- {ALIAS}" if str(v.version) == str(current) else ""
    print(v.version, v.tags.get("training_date", "-"), v.tags.get("promotion", "-"), v.tags.get("metrics", "-"), mark)
