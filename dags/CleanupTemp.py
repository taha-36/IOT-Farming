import os

def cleanup_temp():
    if os.path.exists("/opt/airflow/data/temp/north_india.csv"):
        os.remove("/opt/airflow/data/temp/north_india.csv")
    if os.path.exists("/opt/airflow/data/temp/south_india.csv"):
        os.remove("/opt/airflow/data/temp/south_india.csv")
    if os.path.exists("/opt/airflow/data/temp/south_usa.csv"):
        os.remove("/opt/airflow/data/temp/south_usa.csv")
    if os.path.exists("/opt/airflow/data/temp/central_usa.csv"):
        os.remove("/opt/airflow/data/temp/central_usa.csv")
    if os.path.exists("/opt/airflow/data/temp/east_africa.csv"):
        os.remove("/opt/airflow/data/temp/east_africa.csv")

    if os.path.exists("/opt/airflow/data/temptrans/north_india.csv"):
        os.remove("/opt/airflow/data/temptrans/north_india.csv")
    if os.path.exists("/opt/airflow/data/temptrans/south_india.csv"):
        os.remove("/opt/airflow/data/temptrans/south_india.csv")
    if os.path.exists("/opt/airflow/data/temptrans/south_usa.csv"):
        os.remove("/opt/airflow/data/temptrans/south_usa.csv")
    if os.path.exists("/opt/airflow/data/temptrans/central_usa.csv"):
        os.remove("/opt/airflow/data/temptrans/central_usa.csv")
    if os.path.exists("/opt/airflow/data/temptrans/east_africa.csv"):
        os.remove("/opt/airflow/data/temptrans/east_africa.csv")

cleanup_temp()