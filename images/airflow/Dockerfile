# Build context = src/orchestration. DAG và include được đóng gói vào image (không dùng git-sync),
# nên mỗi thay đổi DAG đi qua CI -> ACR -> Argo CD như mọi workload khác.
FROM apache/airflow:2.10.3-python3.9

USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends build-essential curl libgl1-mesa-glx libglib2.0-0 \
    && apt-get clean && rm -rf /var/lib/apt/lists/*

USER airflow
RUN pip install --no-cache-dir setuptools==69.0.3
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

COPY --chown=airflow:root dags /opt/airflow/dags
COPY --chown=airflow:root include /opt/airflow/include
# DAG import `include.*` và `data_pipeline.*`; GX dùng đường dẫn tương đối include/gx (cwd = /opt/airflow)
ENV PYTHONPATH=/opt/airflow:/opt/airflow/dags
