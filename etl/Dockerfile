FROM python:3.15-slim
WORKDIR /app
COPY requirements.lock /tmp/requirements.lock
RUN pip install --no-cache-dir -r /tmp/requirements.lock
COPY . /app
RUN pip install --no-cache-dir -e .
CMD ["python", "-m", "etl.serve_schedules"]