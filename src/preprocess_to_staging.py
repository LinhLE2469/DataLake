import io
import time
import numpy as np
import pandas as pd
import boto3
from sklearn.preprocessing import LabelEncoder
from numba import njit
import argparse
import json


@njit
def assign_splits(group_starts, group_sizes, n_samples):
    """
    Assign each sample to train(0), val(1), or test(2).

    Parameters
    ----------
    group_starts : np.ndarray[int64]
        Start index of each class in the sorted array.
    group_sizes : np.ndarray[int64]
        Number of samples in each class.
    n_samples : int
        Total number of samples.

    Returns
    -------
    assignments : np.ndarray[int64]
        0=train, 1=val, 2=test for each sample.

    Rules
    -----
    - 1 sample -> test
    - 2 samples -> val, test
    - 3 samples -> train, val, test
    - 4+ samples -> 80% train, 10% val, 10% test (approx.)
    """
    assignments = np.zeros(n_samples, dtype=np.int64)
    n_groups = len(group_starts)
    
    for g in range(n_groups):
        start = group_starts[g]
        size = group_sizes[g]
        
        if size == 1:
            # 1 sample -> test
            assignments[start] = 2
        elif size == 2:
            # 2 samples -> val, test
            assignments[start] = 1  # val
            assignments[start + 1] = 2  # test
        elif size == 3:
            # 3 samples -> train, val, test
            assignments[start] = 0  # train
            assignments[start + 1] = 1  # val
            assignments[start + 2] = 2  # test
        else:
            # 4+ samples -> 80% train, 10% val, 10% test
            n_train = int(size * 0.8)
            n_val = int(size * 0.1)
            # n_test = size - n_train - n_val (le reste)
            
            for i in range(size):
                if i < n_train:
                    assignments[start + i] = 0  # train
                elif i < n_train + n_val:
                    assignments[start + i] = 1  # val
                else:
                    assignments[start + i] = 2  # test
    
    return assignments


def assign_splits_naive(group_starts, group_sizes, n_samples):
    """
    Naive Python version without numba for benchmarking.
    """
    assignments = np.zeros(n_samples, dtype=np.int64)
    n_groups = len(group_starts)
    
    for g in range(n_groups):
        start = group_starts[g]
        size = group_sizes[g]
        
        if size == 1:
            assignments[start] = 2
        elif size == 2:
            assignments[start] = 1
            assignments[start + 1] = 2
        elif size == 3:
            assignments[start] = 0
            assignments[start + 1] = 1
            assignments[start + 2] = 2
        else:
            n_train = int(size * 0.8)
            n_val = int(size * 0.1)
            
            for i in range(size):
                if i < n_train:
                    assignments[start + i] = 0
                elif i < n_train + n_val:
                    assignments[start + i] = 1
                else:
                    assignments[start + i] = 2
    
    return assignments


def preprocess_to_staging(bucket_raw, bucket_staging, input_file, output_prefix):
    """
    Download raw data, preprocess with numba-accelerated split,
    upload results to staging.

    Steps
    -----
    1. Download CSV from raw bucket
    2. Clean data (dropna)
    3. Encode labels with LabelEncoder
    4. Sort by class_encoded (algorithmic optimization)
    5. Compute group boundaries with np.unique
    6. Warm-up numba, then run assign_splits with timing
    7. Compare with a naive Python version (optional, for benchmarking)
    8. Split DataFrame using assignments
    9. Upload train/dev/test CSVs + metadata to staging bucket
    """
    s3 = boto3.client('s3', endpoint_url='http://localhost:4566')

    # Step 1: download from S3
    print(f"Downloading {input_file} from {bucket_raw}...")
    response = s3.get_object(Bucket=bucket_raw, Key=input_file)
    data = pd.read_csv(io.BytesIO(response['Body'].read()))
    print(f"Downloaded {len(data)} rows")

    # Step 2: clean
    data = data.dropna()
    print(f"After cleaning: {len(data)} rows")

    # Step 3: encode labels
    label_encoder = LabelEncoder()
    data['class_encoded'] = label_encoder.fit_transform(data['family_accession'])
    print(f"Encoded {len(label_encoder.classes_)} classes")

    # Step 4: sort by class (key algorithmic optimization!)
    data_sorted = data.sort_values('class_encoded').reset_index(drop=True)

    # Step 5: compute group boundaries
    class_ids = data_sorted['class_encoded'].values
    unique_classes, counts = np.unique(class_ids, return_counts=True)
    starts = np.cumsum(counts) - counts
    starts = starts.astype(np.int64)
    counts = counts.astype(np.int64)

    # Step 6: numba-accelerated split
    # Warm-up (first call compiles the function)
    print("Warming up numba...")
    _ = assign_splits(starts[:10], counts[:10], int(counts[:10].sum()))

    print("Running numba-accelerated split...")
    start_time = time.perf_counter()
    assignments = assign_splits(starts, counts, len(data_sorted))
    t_numba = time.perf_counter() - start_time
    print(f"Numba split : {t_numba:.3f}s")

    # Step 7 (optional): compare with naive Python timing
    print("Running naive Python split for comparison...")
    start_time = time.perf_counter()
    assignments_naive = assign_splits_naive(starts, counts, len(data_sorted))
    t_naive = time.perf_counter() - start_time
    print(f"Naive Python split : {t_naive:.3f}s")
    print(f"Speedup: {t_naive/t_numba:.1f}x")
    
    # Verify both methods give same result
    assert np.array_equal(assignments, assignments_naive), "Results differ!"
    print("✓ Both methods produce identical results")

    # Step 8: split DataFrame
    train_data = data_sorted[assignments == 0].drop(
        columns=["family_id", "sequence_name", "family_accession"])
    dev_data = data_sorted[assignments == 1].drop(
        columns=["family_id", "sequence_name", "family_accession"])
    test_data = data_sorted[assignments == 2].drop(
        columns=["family_id", "sequence_name", "family_accession"])

    print(f"Train: {len(train_data)}, Dev: {len(dev_data)}, Test: {len(test_data)}")

    # Step 9a: save locally for DVC tracking
    import os
    os.makedirs("data/staging", exist_ok=True)
    
    for name, df in [("train", train_data), ("dev", dev_data), ("test", test_data)]:
        # Save locally
        local_path = f"data/staging/{output_prefix}_{name}.csv"
        df.to_csv(local_path, index=False)
        print(f"✓ {name} saved locally to {local_path}")
        
        # Upload to S3
        buf = io.StringIO()
        df.to_csv(buf, index=False)
        s3.put_object(Bucket=bucket_staging,
                      Key=f"{output_prefix}_{name}.csv",
                      Body=buf.getvalue())
        print(f"✓ {name} uploaded to staging")

    # Save and upload label_mapping
    label_mapping = {int(i): label for i, label in enumerate(label_encoder.classes_)}
    
    # Save locally
    with open(f"data/staging/{output_prefix}_label_mapping.json", "w") as f:
        json.dump(label_mapping, f, indent=2)
    print("✓ label_mapping saved locally")
    
    # Upload to S3
    s3.put_object(
        Bucket=bucket_staging,
        Key=f"{output_prefix}_label_mapping.json",
        Body=json.dumps(label_mapping, indent=2)
    )
    print("✓ label_mapping uploaded")

    # Compute and upload class_weights ( handle imbalance data)
    # class_weights = 1 / counts (inversely proportional to class frequency)
    class_weights = {}
    for class_id, count in zip(unique_classes, counts):
        # Normalize so weights sum to number of classes
        class_weights[int(class_id)] = float(len(unique_classes) / count)
    
    # Save locally
    with open(f"data/staging/{output_prefix}_class_weights.json", "w") as f:
        json.dump(class_weights, f, indent=2)
    print("✓ class_weights saved locally")
    
    # Class có ít samples → trọng số cao
    # Class có nhiều samples → trọng số thấp
    
    s3.put_object(
        Bucket=bucket_staging,
        Key=f"{output_prefix}_class_weights.json",
        Body=json.dumps(class_weights, indent=2)
    )
    print("✓ class_weights uploaded")
    
    print("\n✅ Preprocessing completed successfully!")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Preprocess raw data and upload to staging")
    parser.add_argument("bucket_raw", help="S3 bucket name for raw data")
    parser.add_argument("bucket_staging", help="S3 bucket name for staging data")
    parser.add_argument("input_file", help="Input CSV file name in raw bucket")
    parser.add_argument("output_prefix", help="Output file prefix in staging bucket")
    
    args = parser.parse_args()
    
    preprocess_to_staging(args.bucket_raw, args.bucket_staging, args.input_file, args.output_prefix)
