FROM python:3.15-slim
WORKDIR /app
RUN apt-get update \
    && apt-get install -y --no-install-recommends git \
    && rm -rf /var/lib/apt/lists/*
COPY requirements.lock /tmp/requirements.lock
RUN pip install --no-cache-dir -r /tmp/requirements.lock
COPY pyproject.toml README.md /app/
# Root-level Python modules imported by ETL/adapters (not package dirs).
COPY *.py /app/
COPY adapters adapters
COPY alerts alerts
COPY chains chains
COPY utils utils
COPY services services
COPY tools tools
COPY api api
COPY etl etl
COPY llm llm
COPY ui ui
RUN pip install --no-cache-dir -e .
CMD ["python", "-m", "etl.serve_schedules"]