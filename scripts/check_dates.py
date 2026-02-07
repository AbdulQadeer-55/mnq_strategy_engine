import pandas as pd
import glob
import os

# Define path to client data
path = "data/raw_client/*.csv"
files = glob.glob(path)

print(f"Found {len(files)} files in {path}")

for file in files:
    print(f"\nChecking: {os.path.basename(file)}")
    try:
        # 1. Read first 5 rows to see START date
        df_start = pd.read_csv(file, sep=';', nrows=5)
        
        # 2. Read last 5 rows to see END date
        # We use a binary read to jump to the end of the file instantly
        with open(file, 'rb') as f:
            f.seek(0, 2)             # Move to end of file
            file_len = f.tell()
            f.seek(max(file_len - 4096, 0)) # Move back 4KB
            last_lines = f.readlines()
        
        # Decode the last valid line
        # We skip the very last entry if it's empty/newline
        last_line_str = last_lines[-2].decode('utf-8').strip() 
        last_line_cols = last_line_str.split(';')

        # Print Results
        print(f"  > Size: {os.path.getsize(file) / (1024*1024):.2f} MB")
        print(f"  > Start Date: {df_start['Time left'].iloc[0]}")
        
        # Column 5 is usually 'Time left' based on client screenshots
        if len(last_line_cols) > 5:
             print(f"  > End Date:   {last_line_cols[5]}") 
        else:
             print(f"  > End Date:   (Could not parse last line)")

    except Exception as e:
        print(f"  > Error reading file: {e}")