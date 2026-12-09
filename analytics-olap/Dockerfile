FROM python:3.11-slim

WORKDIR /app/analytics-olap
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .
CMD ["python", "-m", "pulseledger_analytics.cli", "--lake-dir", "/app/data/lake"]
