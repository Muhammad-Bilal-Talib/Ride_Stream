import time
import pandas as pd
import pyarrow.parquet as pq
import sys

# Check if file path is provided
if len(sys.argv) < 2:
    print("Usage: python sequential_prototype.py <path_to_parquet_file>")
    sys.exit(1)

file_path = sys.argv[1]
LIMIT_ROWS = 300000 

print(f"Starting Sequential Prototype on {file_path} (First {LIMIT_ROWS} rows)...")

# S1: Read Records
start_s1 = time.time()
parquet_file = pq.ParquetFile(file_path)
df = parquet_file.read_row_group(0).to_pandas() 
if len(df) > LIMIT_ROWS:
    df = df.head(LIMIT_ROWS)
end_s1 = time.time()
t_s1 = end_s1 - start_s1

# S2: Parse and Validate (Drop bad rows)
start_s2 = time.time()
# NYC TLC Official file mein column ka naam 'trip_time' hai (seconds mein)
df = df[(df['trip_miles'] > 0) & (df['trip_time'] > 0) & (df['base_passenger_fare'] > 0)]
df = df.dropna()
end_s2 = time.time()
t_s2 = end_s2 - start_s2

# S3: Enrich Data (Add new columns)
start_s3 = time.time()
df['pickup_datetime'] = pd.to_datetime(df['pickup_datetime'])
df['hour'] = df['pickup_datetime'].dt.hour
df['weekday'] = df['pickup_datetime'].dt.dayofweek

# Fare per mile
df['fare_per_mile'] = df['base_passenger_fare'] / df['trip_miles']

# Driver pay per hour (trip_time seconds mein hai, isliye 3600 se divide kiya)
df['driver_pay_per_hour'] = df['driver_pay'] / (df['trip_time'] / 3600)
end_s3 = time.time()
t_s3 = end_s3 - start_s3

# S4: Group by zone and hour
start_s4 = time.time()
summary = df.groupby(['PULocationID', 'hour']).agg(
    trip_count=('trip_miles', 'count'),
    total_fare=('base_passenger_fare', 'sum')
).reset_index()
end_s4 = time.time()
t_s4 = end_s4 - start_s4

# S5: Merge, Sort and Write to Parquet
start_s5 = time.time()
summary = summary.sort_values(by=['PULocationID', 'hour'])
summary.to_parquet("sequential_output.parquet", index=False)
end_s5 = time.time()
t_s5 = end_s5 - start_s5

# Print Results
total_time = t_s1 + t_s2 + t_s3 + t_s4 + t_s5
print("\n--- Profiling Results ---")
print(f"S1 Read records:       {t_s1:.2f}s ({(t_s1/total_time)*100:.1f}%)")
print(f"S2 Parse and validate: {t_s2:.2f}s ({(t_s2/total_time)*100:.1f}%)")
print(f"S3 Enrich:             {t_s3:.2f}s ({(t_s3/total_time)*100:.1f}%)")
print(f"S4 Group by zone/hour: {t_s4:.2f}s ({(t_s4/total_time)*100:.1f}%)")
print(f"S5 Merge and write:    {t_s5:.2f}s ({(t_s5/total_time)*100:.1f}%)")
print(f"Total Time:            {total_time:.2f}s")
print(f"Throughput:            {LIMIT_ROWS / total_time:.0f} records per second")