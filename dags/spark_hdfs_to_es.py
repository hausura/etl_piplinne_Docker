from airflow import DAG
from airflow.operators.python import PythonOperator
from pyspark.sql import SparkSession
from datetime import datetime, timedelta

default_args = {
    "owner": "airflow",
    "start_date": datetime(2025, 9, 27),
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}

with DAG(
    dag_id="read_hdfs_only",
    default_args=default_args,
    schedule_interval="*/10 * * * *",  # trigger mỗi 10 phút
    catchup=False,
) as dag:

    def read_hdfs():
        print("==== Khởi tạo Spark Session ====")
        spark = SparkSession.builder \
            .appName("Read-HDFS-Only") \
            .master("spark://spark-master:7077") \
            .getOrCreate()

        print("==== Đọc dữ liệu từ HDFS ====")
        # Thay đường dẫn HDFS phù hợp
        df = spark.read.option("multiLine", True).json("hdfs://namenode:9000/data/articles/*.json")
        df.show(truncate=False)

        print("==== Hoàn tất ====")
        spark.stop()

    read_hdfs_task = PythonOperator(
        task_id="read_hdfs_task",
        python_callable=read_hdfs
    )
