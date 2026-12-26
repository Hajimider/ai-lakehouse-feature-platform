FROM python:3.10-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends \
    libpq5 \
    curl \
    && rm -rf /var/lib/apt/lists/*

COPY pyproject.toml requirements.txt ./
RUN pip install --upgrade pip && pip install -r requirements.txt

COPY src ./src
COPY sql ./sql
COPY docs ./docs
RUN pip install --no-deps -e .

EXPOSE 8000

CMD ["uvicorn", "lake.api.app:create_app", "--factory", "--host", "0.0.0.0", "--port", "8000"]
