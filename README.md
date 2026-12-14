# NYC Taxi Trips: Pickup Hours and Fares

Thinh Nguyen | CS02516 | Final Project

I use January 2025 yellow taxi records to answer two questions:

1. Which pickup hours have the most trips?
2. How does average metered fare change with trip distance?

Open [the executed notebook](notebooks/Taxi_Final_Project.ipynb) for the code, outputs, and explanations.

## Why MongoDB?

Each taxi trip fits in one document. MongoDB lets me keep the original fields, add cleaned timestamps and quality flags, and use aggregation pipelines to group trips and calculate fare summaries. I chose taxi data because its distance, time, and fare fields give me useful comparisons to explain with charts.

MongoDB supports distributed deployments. This demonstration uses one local server; it does not deploy a multi-node cluster.

## Data and workflow

The full local file has **3,475,226 rows and 19 original columns**. I use a repeatable **100,000-row sample**, selected with reservoir sampling, seed 42, and one thread. Both the sample and its 93,541 cleaned rows exceed the assignment minimum of 50,000 rows and 10 columns. Added IDs and derived fields are not included in the original column count.

| Layer | What I did | Output |
| --- | --- | --- |
| Bronze | Preserved the full raw file and loaded the raw sample into MongoDB. | 100,000 raw documents with all 19 source fields. |
| Silver | Checked duplicates, missing values, dates, duration, distance, charges, and implausible recorded speeds. | 93,541 cleaned trips; 6,459 excluded rows with saved reasons. |
| Gold | Used MongoDB aggregation to summarize trips by hour, distance band, and both together. | Summary collections, result tables, and two Matplotlib charts. |

I load raw records before transforming the saved sample in Python and loading Silver. This is an ELT-style, load-first order, with the Silver transformation performed outside MongoDB. Gold aggregation runs inside MongoDB.

## Cleaning decisions

- The raw sample has no exact duplicate rows across the original 19 fields.
- Five optional fields each have 15,695 missing values. I keep those values missing rather than inventing passenger counts or fees. The fields needed for the two charts were checked separately.
- I keep trips with pickup in January 2025, drop-off after pickup, and positive finite distance, fare, and total charge. Negative charges remain in Bronze but are outside this positive-fare analysis.
- A reviewed record reports 62,964.56 miles in 24 minutes. A conservative speed check above 1,000 mph flags nine raw records. This is my plausibility rule, not a professor-specified or optimized threshold.
- Other high values are flagged and retained. Exclusion reasons may overlap; their individual counts should not be added as if they were separate rows.

## Findings

The busiest pickup hour in the cleaned sample is **18:00**, with **6,646 trips** across January. The quietest is **04:00**, with **532 trips**. These are monthly counts by pickup hour, not counts for one day.

Average metered fare increases across the five distance bands: **$7.89, $12.90, $21.76, $33.14, and $63.83**. These are group averages, not predictions for individual trips. The findings describe the sample and selected positive-fare population. Missing optional information and retained high values limit the analysis.

![Taxi pickups by hour](figures/pickups_by_hour.png)

![Average fare by distance band](figures/fare_by_distance.png)

All nine validation checks pass. The source hash is unchanged, MongoDB counts match the saved data, cleaned plus excluded rows equal 100,000, and Gold totals agree with Silver. Repeating an existing raw upsert does not add a duplicate document. Loading output separates newly inserted records from matches on a rerun.

## Run the project

1. Install Python, MongoDB Community, and the packages in `requirements.txt`:

   ```powershell
   python -m pip install -r requirements.txt
   ```

2. Place `yellow_tripdata_2025-01.parquet` in the parent folder of this project. The exact file used for the saved results has SHA-256 `3073ca54a38f30f56f4f9cf0e5aed1831d7e715fdcae8d7f82519b4ba621f6d5`. Its schema and hash are recorded in `results/source_manifest.json`. A current download may differ from this existing local file. The source check deliberately stops if the saved source hash does not match.

3. Start the local MongoDB server in one terminal:

   ```powershell
   New-Item -ItemType Directory -Force -Path ./tmp/mongodb | Out-Null
   mongod --dbpath ./tmp/mongodb --bind_ip 127.0.0.1 --port 27029 --wiredTigerCacheSizeGB 0.25
   ```

4. Select a Python notebook kernel with the required packages and run `notebooks/Taxi_Final_Project.ipynb` in order. To rebuild and execute the notebook from a terminal instead:

   ```powershell
   python src/build_and_run_notebook.py
   ```

The database is `thinh_taxi_final_2025_01`. It is separate from the earlier development database. Data, database files, and logs remain local and are excluded from Git. The script creates its data folders and rebuilds the sample if the generated files are missing. Reproducing a sample across different DuckDB versions may require the recorded environment; saved hashes identify the sample actually used.

## Files

- `src/taxi_pipeline.py`: source checks, loading, cleaning, aggregation, charts, and validation.
- `src/notebook_content.py`: notebook cells and explanations.
- `src/build_and_run_notebook.py`: creates and executes the notebook.
- `src/quality_review.py`: missing-value, duplicate, and large-distance review.
- `src/presentation_materials.py`: fills in findings and writes the recording script from actual results.
- `results/`: saved counts, hashes, and validation evidence.
- `Recording Script.txt`: planned 5-6 minute walkthrough.

## Submission

The public repository contains the code and executed analysis. The remaining delivery steps are to record the walkthrough, upload it to YouTube as **Unlisted**, and submit the video and repository links in Canvas. The assignment also permits a 15-minute Webex presentation instead of a recording.

## Sources

- Course assignment: `FinalFall26.pdf`, pages 1-2; Lecture 13, Medallion in Final Project.
- [NYC TLC trip-record data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)
- [Yellow taxi data dictionary](https://www.nyc.gov/assets/tlc/downloads/pdf/data_dictionary_trip_records_yellow.pdf)
- [DuckDB sampling](https://duckdb.org/docs/stable/sql/samples)
