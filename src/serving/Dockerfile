FROM rayproject/ray:2.40.0-py39

USER root
RUN apt-get update && apt-get install -y --no-install-recommends libgomp1 \
    && rm -rf /var/lib/apt/lists/* \
    && mkdir -p /app && chown -R ray:users /app
USER ray

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY --chown=ray:users . .

ENV PYTHONPATH=/app
ENV MLFLOW_MODEL_ALIAS=current
EXPOSE 8000
