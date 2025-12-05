FROM apache/airflow:2.7.1

USER root

# CHỈ THÊM ĐOẠN NÀY: Cài Java để chạy Spark Client
RUN apt-get update && \
    apt-get install -y openjdk-17-jre-headless && \
    apt-get clean

USER airflow

# Cài thêm thư viện để kết nối Spark & Pandas
RUN pip install --user pandas apache-airflow-providers-apache-spark