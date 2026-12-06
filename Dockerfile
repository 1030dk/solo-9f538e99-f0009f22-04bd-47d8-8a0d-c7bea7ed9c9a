FROM python:3.12-slim

# The sample render/verify workers use only the Python standard library;
# the API itself needs FastAPI + Uvicorn.
ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    DATA_DIR=/data \
    TZ=UTC

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app ./app
COPY workers ./workers
COPY scripts ./scripts

RUN mkdir -p /data

EXPOSE 8000

# Single uvicorn worker: the verification slot is an in-process asyncio queue
# with exactly one consumer. Do not scale the API process horizontally
# without externalizing the slot/queue (see DELIVERY.md 待补项).
CMD ["python", "-m", "uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
