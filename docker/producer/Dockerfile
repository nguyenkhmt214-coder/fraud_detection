FROM python:3.9-slim
RUN pip install confluent-kafka faker
WORKDIR /app
CMD ["python", "producer.py"]