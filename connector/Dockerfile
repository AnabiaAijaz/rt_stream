FROM python:3.12-slim
RUN pip install --no-cache-dir boto3
WORKDIR /app
COPY efo_consumer.py .
ENV PYTHONUNBUFFERED=1
CMD ["python", "efo_consumer.py"]
