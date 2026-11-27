FROM python:3.12-slim AS common
WORKDIR /app
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY broker.py contracts.py ./

FROM common AS worker
COPY service_b/ service_b/
USER 65532:65532
CMD ["python", "-m", "service_b.worker"]

FROM common AS api
COPY service_a/requirements.txt /tmp/api-requirements.txt
RUN pip install --no-cache-dir -r /tmp/api-requirements.txt
COPY service_a/ service_a/
USER 65532:65532
CMD ["uvicorn", "service_a.api:app", "--host", "0.0.0.0", "--port", "8000", "--workers", "1"]
