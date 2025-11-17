import pandas as pd
import os


RANGES = {
    "temperature": (-10, 60),
    "soil_moisture": (0, 100),
    "NDVI_index": (-1, 1),
    "yield_kg_per_hectare": (0, 25000)
}

def clean_farm_data(df):
    """Clean farm dataset: handle missing, remove duplicates, and unrealistic values."""
    df_clean = df.copy()
    df_clean = df_clean.drop_duplicates()
    for col, (low, high) in RANGES.items():
        if col in df_clean.columns:
            valid_mask = df_clean[col].between(low, high, inclusive="both")
            if valid_mask.any():
                df_clean = df_clean[valid_mask]
            else:
                print(f"WARNING: Column '{col}' has no valid values within range {low} to {high}. Skipping range filter.")

    fill_columns = ["temperature", "soil_moisture", "yield_kg_per_hectare", "NDVI_index", "rainfall"]

    for col in fill_columns:
        if col in df_clean.columns:
            median_value = df_clean[col].median()
            if pd.notna(median_value):
                df_clean[col].fillna(median_value, inplace=True)

    return df_clean


def transform_data():
    if os.path.exists("/opt/airflow/data/temp/north_india.csv"):
        df = pd.read_csv("/opt/airflow/data/temp/north_india.csv")
        
        clean_df = clean_farm_data(df)

        clean_df.to_csv("/opt/airflow/data/temptrans/north_india.csv", index=False)

    if os.path.exists("/opt/airflow/data/temp/south_india.csv"):
        df = pd.read_csv("/opt/airflow/data/temp/south_india.csv")
        
        clean_df = clean_farm_data(df)

        clean_df.to_csv("/opt/airflow/data/temptrans/south_india.csv", index=False)

    if os.path.exists("/opt/airflow/data/temp/south_usa.csv"):
        df = pd.read_csv("/opt/airflow/data/temp/south_usa.csv")
        
        clean_df = clean_farm_data(df)

        clean_df.to_csv("/opt/airflow/data/temptrans/south_usa.csv", index=False)

    if os.path.exists("/opt/airflow/data/temp/central_usa.csv"):
        df = pd.read_csv("/opt/airflow/data/temp/central_usa.csv")

        clean_df = clean_farm_data(df)

        clean_df.to_csv("/opt/airflow/data/temptrans/central_usa.csv", index=False)

    if os.path.exists("/opt/airflow/data/temp/east_africa.csv"):
        df = pd.read_csv("/opt/airflow/data/temp/east_africa.csv")
        
        clean_df = clean_farm_data(df)

        clean_df.to_csv("/opt/airflow/data/temptrans/east_africa.csv", index=False)

transform_data()