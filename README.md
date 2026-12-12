# NYC Taxi Fare Patterns: Distance and Pickup Time

Thinh Nguyen | CS02516 | Option 1 final project

This project uses MongoDB, Python, and Matplotlib to study taxi pickup times and fares. The full source file is preserved locally; the analysis uses a repeatable 100,000-row sample.

## Assignment fit

The supplied `FinalFall26.pdf` permits Parquet and suggests NYC yellow taxi data for MongoDB. The checked local file contains **3,475,226 rows and 19 original columns**, above the minimum of 50,000 rows and 10 columns. Taxi data is a suggested source; the assignment does not require a unique dataset.

MongoDB is the project's primary NoSQL database. Python prepares and cleans the data; MongoDB aggregation pipelines produce the analysis; Matplotlib draws the charts. DuckDB only reads and samples the Parquet file locally.

## Completed pilot

Open `notebooks/Taxi_Final_Project_Pilot.ipynb` to see the executed cells, actual outputs, and charts.

| Layer | Actual completed work |
| --- | --- |
| Bronze | Preserved the full original file; loaded a reproducible 100,000-row sample with all 19 source fields into MongoDB. |
| Silver | Checked exact duplicates, missing fields, dates, duration, distance, and charges; retained 93,541 trips in the version 2 positive-fare analysis cohort. |
| Gold | Ran MongoDB aggregations by pickup hour, distance band, and hour plus distance; saved results and two charts. |

The revised cohort excludes 6,459 sample rows. Reasons can overlap. Excluded records remain in Bronze. Missing optional passenger counts are retained as missing; negative charges are excluded from this analysis scope, without claiming they are necessarily corrupt. High values are flagged for review rather than automatically deleted. A reviewed trip reports 62,964.56 miles in 24 minutes. A conservative average-speed screen above 1,000 mph flags nine raw records, excluding eight additional rows beyond the earlier rules. Version 1 collections remain preserved; the notebook uses version 2.

The first Bronze load inserted 100,000 documents in 8.549 seconds. The revised version 2 Silver load took 8.947 seconds. These are measurements from these local runs, not predictions for a larger run. All nine checks in `results/validation.json` passed, including matching MongoDB counts, aggregation totals, unchanged source hash, and safe repeat insertion. Later Bronze reruns match existing documents, so their timings are not new-insertion benchmarks.

## Run locally

1. Install Python and MongoDB Community. Install the packages in `requirements.txt` in your Python environment.
2. Put the source file at `../yellow_tripdata_2025-01.parquet` relative to this project folder. The local copy's SHA-256 is `3073ca54a38f30f56f4f9cf0e5aed1831d7e715fdcae8d7f82519b4ba621f6d5`.
3. Start MongoDB bound to `127.0.0.1` on port `27029`, using this project's `tmp/mongodb` data directory. From the project folder:

```powershell
New-Item -ItemType Directory -Force -Path ./tmp/mongodb | Out-Null
mongod --dbpath ./tmp/mongodb --bind_ip 127.0.0.1 --port 27029 --wiredTigerCacheSizeGB 0.25
```

4. In a second terminal, install the Python packages with `python -m pip install -r requirements.txt`. Open the notebook in a Python notebook environment and run its cells in order, or run `python src/build_and_run_notebook.py` from the project folder. Use a kernel with the listed dependencies installed. The notebook includes a fallback for the existing course PyMongo tools on this computer. Generated data folders are created automatically.

The project database is `thinh_taxi_final_2025_01_pilot`. Its files are separate from the earlier MongoDB homework. No credentials are needed for this loopback-only temporary server. Do not expose it to the network.

## Remaining before submission

- Read the notebook's findings and `Recording Script.txt`, and explain them in your own words.
- The current scope uses 100,000 sampled rows and 93,541 cleaned rows. Both exceed the numeric minimum; loading all 3.48 million rows is not an explicit requirement. State clearly whenever results refer to the sample.
- Explain why MongoDB suits this application and how it supports distributed storage. This pilot uses one local server; it does **not** demonstrate a multi-node deployment.
- Publish all project scripts and the notebook in a public GitHub repository. Data, logs, and local database files are excluded by `.gitignore`.
- Make a readable **5–6 minute screen recording** showing ingestion, counts, cleaning, aggregation, charts, and the database/application choice. Upload it to **YouTube as Unlisted**, or arrange the permitted 15-minute Webex presentation.
- Submit the GitHub and Unlisted YouTube links as a text entry in Canvas, identifying your submission method.

The analysis and recording script are prepared. The video and Canvas submission remain to be completed.

## Results

The busiest pickup hour in the cleaned sample is 18:00, with 6,646 trips across the month. Average metered fare increases across the distance bands. These results describe this sample and analysis population; they are not individual fare predictions.

![Taxi pickups by hour](figures/pickups_by_hour.png)

![Average fare by distance band](figures/fare_by_distance.png)

The executed notebook includes the query outputs, cleaning decisions, and limitations. Machine-readable counts and checks are in `results/`.

## Project files

- `src/taxi_pipeline.py`: dataset checks, Bronze loading, Silver cleaning, and MongoDB Gold queries.
- `src/build_and_run_notebook.py`: builds and executes the notebook.
- `src/quality_review.py`: checks missing values, duplicates, and large recorded distances.
- `src/presentation_materials.py`: writes the findings and recording script from saved results.
- `notebooks/Taxi_Final_Project_Pilot.ipynb`: executed analysis.
- `Recording Script.txt`: planned walkthrough.

## Sources and local copy

- Assignment: `../FinalFall26.pdf`.
- Data source: https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page
- Field definitions: https://www.nyc.gov/assets/tlc/downloads/pdf/data_dictionary_trip_records_yellow.pdf

The existing local 19-column course copy was verified by hash and schema. It is not claimed to be byte-identical to the currently downloadable TLC release, which may have additional fields.
