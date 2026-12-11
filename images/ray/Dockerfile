# Build context = images/ray. Thư viện đặt theo danh sách runtime_env.pip cũ trong tune_config.py
# (nên DAG bật RAY_RUNTIME_PIP=false). RỦI RO: astro-provider-ray kéo apache-airflow; nếu pip báo xung đột
# với ray 2.40 thì ghim apache-airflow==2.10.3 hoặc bỏ astro-provider-ray và để import airflow lười trong job.
FROM rayproject/ray:2.40.0-py39
USER root
RUN apt-get update && apt-get install -y --no-install-recommends libssl-dev && rm -rf /var/lib/apt/lists/*
USER ray
RUN pip install --no-cache-dir \
      'ray[train,tune]==2.40.0' xgboost_ray==0.1.19 xgboost==2.1.3 pandas==1.3.0 \
      astro-provider-ray==0.3.0 optuna==4.1.0 mlflow==2.19.0 loguru \
      'pyOpenSSL==23.2.0' 'cryptography==41.0.7' 'urllib3<2.0.0' tensorboardX==2.6.2 \
      adlfs==2024.12.0 azure-identity==1.19.0 boto3 pyarrow
