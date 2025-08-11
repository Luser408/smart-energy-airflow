from google.cloud import storage

def upload_to_gcs(bucket_name, source_file_name, destination_blob_name):
    """Uploads a file to the bucket."""
    storage_client = storage.Client()
    bucket = storage_client.bucket(bucket_name)
    blob = bucket.blob(destination_blob_name)

    blob.upload_from_filename(source_file_name)

    print(f"File {source_file_name} uploaded to {destination_blob_name} in bucket {bucket_name}.")

if __name__ == '__main__':
    # CHANGE THIS to a globally unique name for your GCS bucket
    bucket_name = "smart-energy-data"
    source_file = "raw_energy_data.csv"
    destination_blob = "raw_data/raw_energy_data.csv"
    upload_to_gcs(bucket_name, source_file, destination_blob)