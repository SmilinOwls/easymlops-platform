# Build context = src/serving. Image cho RayService (head + worker); code ở PYTHONPATH để import_path main:entrypoint.
FROM rayproject/ray:2.40.0-py39
WORKDIR /home/ray/app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY --chown=ray:users *.py ./
ENV PYTHONPATH=/home/ray/app
