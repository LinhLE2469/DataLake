import os
import pandas as pd


def unpack_data(input_dir: str, output_file: str) -> None:
    """
    Combine multiple CSV files from a directory into a single CSV file.
    
    This function reads all CSV files in the input directory, concatenates
    them into a single DataFrame, and saves the result to the output path.
    
    Parameters
    ----------
    input_dir : str
        Path to the directory containing the CSV files to combine.
    output_file : str
        Path where the combined CSV file will be saved.
    
    Steps
    -----
    1. List all files in the input directory (recursively)
    2. Try to read each file as CSV (automatically filters valid CSV files)
    3. Concatenate all DataFrames
    4. Save the combined DataFrame to output_file
    """
    # 1. List all files in the input directory (recursively)
    all_files = []
    for root, dirs, files in os.walk(input_dir):
        for file in files:
            # Skip hidden files and system files
            if not file.startswith('.'):
                file_path = os.path.join(root, file)
                all_files.append(file_path)
    
    print(f"Found {len(all_files)} files in {input_dir}")
    
    if len(all_files) == 0:
        print("Warning: No files found in the input directory")
        return
    
    # 2-3. Try to read each file as CSV (filter happens automatically via try-except)
    dataframes = []
    for file_path in all_files:
        try:
            print(f"Reading {os.path.basename(file_path)}...")
            df = pd.read_csv(file_path)
            print(f"  ✓ {os.path.basename(file_path)}: {len(df)} rows")
            dataframes.append(df)
        except Exception as e:
            print(f"  ✗ Skipping {os.path.basename(file_path)}: not a valid CSV")
            continue
    
    # 3. Concatenate all DataFrames
    if len(dataframes) == 0:
        print("Error: No valid CSV files could be read")
        return
        
    combined_df = pd.concat(dataframes, ignore_index=True)
    print(f"\nTotal combined: {len(combined_df)} rows")
    
    # 4. Save the combined DataFrame to output_file
    combined_df.to_csv(output_file, index=False)
    print(f"Saved combined file to {output_file}")


if __name__ == "__main__":
    # Example usage
    import argparse
    
    parser = argparse.ArgumentParser(description="Combine multiple CSV files into one")
    parser.add_argument("--input-dir", required=True, help="Directory containing CSV files")
    parser.add_argument("--output-file", required=True, help="Output CSV file path")
    
    args = parser.parse_args()
    
    unpack_data(
        input_dir=args.input_dir,
        output_file=args.output_file
    )
