# data_ingestion.py

import pandas as pd
import os

def read_and_clean_csv(file_path):
    """
    Reads the Indian Air Quality CSV and returns a cleaned DataFrame.
    """
    try:
        df = pd.read_csv(file_path)
        print(f"Loaded dataset with shape: {df.shape}")

        # Standardize column names
        df.columns = [col.strip().lower().replace(" ", "_").replace("+", "_") for col in df.columns]

        # Check available columns
        print("Available columns:", df.columns.tolist())

        # Drop rows with any missing critical data (e.g., so2+no2, location)
        required_columns = ['so2_no2', 'location']
        missing_cols = [col for col in required_columns if col not in df.columns]
        if missing_cols:
            raise ValueError(f"Missing required columns: {missing_cols}")

        df = df.dropna(subset=required_columns)

        # Ensure 'year' column exists and is valid
        if 'year' in df.columns:
            df['year'] = pd.to_numeric(df['year'], errors='coerce')
            df = df.dropna(subset=['year'])
            df['year'] = df['year'].astype(int)
        else:
            raise ValueError("Missing 'year' column")

        # Fill remaining nulls with zero or mean as appropriate
        numeric_cols = df.select_dtypes(include=['float64', 'int64']).columns
        df[numeric_cols] = df[numeric_cols].fillna(0)

        return df

    except Exception as e:
        print(f"Error reading or cleaning the file: {e}")
        return None


if __name__ == "__main__":
    # Path to the dataset
    csv_path = os.path.join("data", "Indian_Airquality.csv")
    cleaned_df = read_and_clean_csv(csv_path)

    if cleaned_df is not None:
        print(cleaned_df.head())
