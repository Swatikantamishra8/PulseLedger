FROM python:3.11-slim

WORKDIR /app
COPY dashboard/requirements.txt /app/dashboard/requirements.txt
RUN pip install --no-cache-dir -r /app/dashboard/requirements.txt

COPY analytics-olap/pulseledger_analytics /app/analytics-olap/pulseledger_analytics
COPY dashboard /app/dashboard

ENV PYTHONPATH=/app/analytics-olap
EXPOSE 8501
CMD ["streamlit", "run", "dashboard/app.py", "--server.port=8501", "--server.address=0.0.0.0"]
