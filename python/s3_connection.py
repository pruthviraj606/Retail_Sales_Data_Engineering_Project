
import boto3

# Step 1: Connect to AWS S3
s3 = boto3.client("s3")

# Step 2: Specify bucket name
bucket_name = "retail-sales-data-pruthvi"

# Step 3: Specify folder path
folder_name = "raw/sales/"

# Step 4: List objects inside the folder
response = s3.list_objects_v2(
    Bucket=bucket_name,
    Prefix=folder_name
)

# Step 5: Display file names
if "Contents" in response:
    for obj in response["Contents"]:
        print("File:", obj["Key"])
else:
    print("No files found in this folder.")
