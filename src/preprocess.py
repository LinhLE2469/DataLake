import argparse
from pathlib import Path

import pandas as pd
from sklearn.preprocessing import LabelEncoder
import numpy as np


def preprocess_data(data_file: str, output_dir : str) -> None:
    """
    Preprocess raw protein sequence data for model training.

    This function loads the raw data, cleans it, encodes labels, and splits
    it into train/validation/test sets. The split strategy must handle the
    extreme class imbalance in the Pfam dataset.

    Parameters
    ----------
    data_file : str
        Path to the combined raw data CSV file.
    output_dir : str
        Directory where processed files will be saved.

    Steps
    -----
    1. Load the data with pandas
    2. Remove rows with missing values
    3. Encode the 'family_accession' column with LabelEncoder
    4. Design and implement a split strategy that handles class imbalance
    5. Save train.csv, val.csv, and test.csv to output_dir

    Notes
    -----
    sklearn's train_test_split with stratify will fail on this dataset
    because some classes have only one sample. You need to implement
    a custom strategy.
    """
    data_path = Path(data_file)
    output_path = Path(output_dir)

    # load dataset

    print(f"Load datas from {data_file}")
    data = pd.read_csv(data_path)
    print(f"data_lenght: {len(data)} rows")
    
    # remove rows with missing data 
    print("removing rows with missing_values..")
    data = data.dropna()
    print(f"data lenght after removing missng values: {len(data)} rows")

    # Encode the target 'family-accession' column with label encoder
    print("Encoding labels")
    label_encoder = LabelEncoder()
    data['family-accession'] = label_encoder.fit_transform(data['family_accession'])

    # Group by family-acccession to handle imbalance class
    
    train_df = []
    val_df = []
    test_df = []

    for family, group in data.groupby('family_accession'):
        n_sample = len(group) # count number of rows in each group

        # Shuffle to ensure train/val/test have similar distributions
        # (avoid bias from original data ordering)
        group = group.sample(frac=1, random_state=42).reset_index(drop=True)

        if n_sample == 1:
            train_df.append(group)
        if n_sample == 2:
            train_df.append(group.iloc[:1]) # iloc: take row index
            test_df.append(group.iloc[1:])
        else:
            # 4+ samples: split 70% train, 15% val, 15% test
            n_train = max(1, int(n_sample * 0.7))
            n_val = max(1, int(n_sample * 0.15))
            # Remaining goes to test
            
            train_df.append(group.iloc[:n_train])
            val_df.append(group.iloc[n_train:n_train + n_val])
            test_df.append(group.iloc[n_train + n_val:])

    # concatenate all splits
    train_data = pd.concat(train_df,ignore_index=True) 
    val_data = pd.concat(val_df,ignore_index=True) if val_df else pd.DataFrame() # if val_df is empty, return dataframe empty
    test_data = pd.concat(test_df,ignore_index=True) if test_df else pd.DataFrame()

    print(f'train set:{len(train_data)} samples')
    print(f'val set:{len(val_data)} samples')
    print(f'test set:{len(test_data)} samples')

    # save to output directory
    output_path.mkdir(parents=True, exist_ok=True) # neu thu muc sliver chua ton tai thi tu dong create theo path, neu ton tai khong lam gi ca
    
    train_data.to_csv(output_path/'train.csv', index = False)
    print(f"Saved train.csv to {output_path / 'train.csv'}")

    if not val_data.empty: # only create val.csv if this file is not empty. If empty doesn't run
        val_data.to_csv(output_path/'val.csv', index = False)
        print(f"Saved val.csv to {output_path / 'val.csv'}")

    if not test_data.empty:
        test_data.to_csv(output_path/'test.csv', index = False)
        print(f"Saved test.csv to {output_path / 'test.csv'}")
    
    print("Preprocessing complete!")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Preprocess Pfam data.")
    parser.add_argument("--data_file", type=str, required=True)
    parser.add_argument("--output_dir", type=str, required=True)

    args = parser.parse_args()

    preprocess_data(args.data_file, args.output_dir)
 

