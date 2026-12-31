
import boto3
import pandas as pd
from io import BytesIO

# Step 1: Connect to S3
s3 = boto3.client("s3")

# Step 2: Specify bucket and file
bucket_name = "retail-sales-data-pruthvi"
file_key = "raw/sales/Sample - Superstore.csv"

# Step 3: Read CSV from S3
response = s3.get_object(
    Bucket=bucket_name,
    Key=file_key
)

# Step 4: Convert CSV into Pandas DataFrame
df = pd.read_csv(
    BytesIO(response["Body"].read()),
    encoding="cp1252"
)

# Step 5: Display data
print("Dataset loaded successfully!")
print(df.head())

# Step 6: Display dataset information
print("\nDataset Shape:")
print(df.shape)

print("\nDataset Columns:")
print(df.columns.tolist())





# Dataset exploration

print("\nFirst 5 Records:")
print(df.head())

print("\nDataset Information:")
df.info()

print("\nMissing Values:")
print(df.isnull().sum())

print("\nDuplicate Records:")
print(df.duplicated().sum())

print("\nStatistical Summary:")
print(df.describe())


# Data Quality Checks

print("\nDate Column Data Types:")
print(df[["Order Date", "Ship Date"]].dtypes)

print("\nUnique Categories:")
print(df["Category"].unique())

print("\nUnique Regions:")
print(df["Region"].unique())

print("\nNegative Profit Records:")
print(len(df[df["Profit"] < 0]))

print("\nSales and Profit Totals:")
print(df[["Sales", "Profit"]].sum())