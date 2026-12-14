"""Notebook cells for the final project demonstration."""
import nbformat as nbf


def build_notebook():
    cells = []

    def markdown(text):
        cells.append(nbf.v4.new_markdown_cell(text.strip()))

    def code(text):
        cells.append(nbf.v4.new_code_cell(text.strip()))

    markdown('''
# NYC Taxi Trips: Pickup Hours and Fares
Thinh Nguyen | CS02516 | Final Project

I use January 2025 yellow taxi data to answer two questions:
1. Which pickup hours have the most trips?
2. How does average metered fare change with trip distance?

The full file has **3,475,226 rows and 19 columns**. I analyze a repeatable **100,000-row sample**. MongoDB stores the trips and calculates the summaries, Python cleans the data, and Matplotlib creates the charts.
''')
    markdown('''
## 1. Why I chose MongoDB and taxi data
I chose taxi data because distance, time, and fares give me useful comparisons to explain with charts. MongoDB stores each trip as a document, so I can keep the original fields and add cleaned dates, duration, and quality flags. Its aggregation pipeline can group trips and calculate counts and average fares in the database.

MongoDB supports distributed deployments. This project runs on **one local MongoDB server**; I am not demonstrating a multi-node cluster.

My workflow loads the raw sample into Bronze first. Python then reads the same saved sample, cleans it, and loads Silver. MongoDB produces the Gold summaries. This follows a load-first, ELT-style order, with the Silver transformation performed in Python.
''')
    code('''
from pathlib import Path
import importlib.util
import json
import sys
import pandas as pd
from IPython.display import display, Image

ROOT = Path.cwd()
if ROOT.name == 'notebooks':
    ROOT = ROOT.parent
sys.path.insert(0, str(ROOT))

# Reuse the installed course driver when it is not in this Python environment.
existing_driver = ROOT.parent / 'MongoDB mini HW' / 'tools' / 'python'
if importlib.util.find_spec('pymongo') is None and existing_driver.exists():
    sys.path.insert(0, str(existing_driver))

from src.taxi_pipeline import (
    Config, inspect_source, prepare_bronze, connect_mongodb, load_bronze,
    clean_sample, load_silver, run_gold, make_figures, validate_project,
    HOURLY_PIPELINE, DISTANCE_PIPELINE,
)

config = Config(
    ROOT,
    ROOT.parent / 'yellow_tripdata_2025-01.parquet',
    mongo_uri='mongodb://127.0.0.1:27029',
)
print('Database:', config.database)
''')
    markdown('''
## 2. Dataset and required size
The assignment requires at least 50,000 rows and 10 columns. Parquet is allowed, and NYC taxi data is one of the suggested sources. I count the original source columns; MongoDB's `_id` and my added fields do not count toward the requirement.

The file used here has 19 columns. I save its schema and SHA-256 hash to identify the exact local file. A later download from the source website may have a different schema.
''')
    code('''
source = inspect_source(config)
display(pd.DataFrame([
    {'Item': 'Full source', 'Rows': source['rows'], 'Original columns': source['columns']},
    {'Item': 'Analysis sample', 'Rows': config.sample_size, 'Original columns': source['columns']},
    {'Item': 'Required minimum', 'Rows': 50000, 'Original columns': 10},
]))
display(pd.DataFrame(source['schema'])[['column_name', 'column_type']])
print('Source file SHA-256:', source['sha256'])
''')
    markdown('''
## 3. Bronze: prepare the raw sample
I keep a copy of the full raw file and select 100,000 rows using reservoir sampling, seed 42, and one thread. This keeps the local run manageable and makes the sampling repeatable in the recorded environment. The sample size is twice the required minimum. The results below describe this sample, rather than all trips in New York.
''')
    code('''
sample = prepare_bronze(config, source)
display(pd.Series({
    'Sample rows': sample['rows'],
    'Original columns': sample['source_columns'],
    'Sampling seed': sample['seed'],
    'Sample SHA-256': sample['sample_sha256'],
}))
display(pd.read_json(config.raw_json, lines=True, nrows=3))
''')
    markdown('''
## 4. Bronze: import and inspect MongoDB records
The raw collection keeps all 19 source fields. Each document gets an ID based on its source-file hash and row number. On the first run, the records are inserted. On later runs, the same IDs match existing records, so the count does not increase.

The output distinguishes new insertions from matches. A rerun time is not a benchmark for importing new data.
''')
    code('''
client, db = connect_mongodb(config)
bronze_metrics = load_bronze(config, db, source)
display(pd.Series({
    'Database': config.database,
    'Raw documents stored': db.bronze_trips.count_documents({}),
    'Original columns': source['columns'],
    'Inserted this run': bronze_metrics['inserted_this_run'],
    'Matched this run': bronze_metrics['matched_this_run'],
    'Load time (seconds)': bronze_metrics['load_seconds'],
}))
print('One stored raw document, showing only the original fields:')
display(db.bronze_trips.find_one({}, {'_id': 0, '_source_row': 0, '_source_file': 0}))
''')
    markdown('''
## 5. Silver: check and clean the data
I check exact duplicates across the original 19 fields and count missing values in every source column. For this analysis I keep trips with:
- Pickup in January 2025 and drop-off after pickup.
- Positive, finite distance, metered fare, and total charge.
- An average recorded speed no greater than 1,000 mph.

The last rule is a conservative plausibility screen: review found one record claiming 62,964.56 miles in 24 minutes. The threshold is my cleaning choice, not a value specified by the professor or an optimized model setting.

Missing optional fields remain missing because the charts do not need them. I do not invent passenger counts or fees. Negative charges remain in Bronze but are outside this positive-fare analysis. Other high values are flagged for review and retained. Excluded row IDs and reasons are saved separately, and reasons can overlap.
''')
    code('''
silver_frame, cleaning = clean_sample(config, source)
display(pd.Series({
    'Raw sample rows': cleaning['input_rows'],
    'Exact duplicate rows beyond the first': cleaning['exact_duplicate_rows_beyond_first'],
    'Cleaned rows retained': cleaning['retained_rows'],
    'Rows excluded': cleaning['excluded_rows'],
    'Original columns preserved': cleaning['source_columns_preserved'],
}))
display(pd.Series(cleaning['input_missing_or_empty_per_field'], name='Missing or empty values in the raw sample'))
display(pd.Series(cleaning['exclusion_reasons_may_overlap'], name='Exclusion reasons; counts may overlap'))
silver_metrics = load_silver(config, db, silver_frame)
print('Cleaned documents stored in MongoDB:', db[silver_metrics['collection']].count_documents({}))
''')
    markdown('''
## 6. Gold: aggregate with MongoDB
The first pipeline groups trips by New York pickup hour and calculates trip count and average fare. The second groups trips into five distance bands and calculates count, average fare, minimum fare, and maximum fare. I also save a summary grouped by both hour and distance band.

These calculations run in MongoDB using `aggregate()`, `$group`, `$sum`, `$avg`, and `$sort`. The `$hour` expression uses New York local time. Python receives the grouped results for plotting.
''')
    code('''
print('Pickup-hour pipeline:')
print(json.dumps(HOURLY_PIPELINE, indent=2))
print('Distance-band pipeline:')
print(json.dumps(DISTANCE_PIPELINE, indent=2))
gold_outputs, gold_metrics = run_gold(config, db)
display(pd.DataFrame(gold_outputs['hourly']).rename(columns={'_id': 'pickup_hour'}))
distance_results = pd.DataFrame(gold_outputs['distance'])
distance_results['distance_band'] = ['Below 1 mile', '1 to below 3', '3 to below 5', '5 to below 10', '10 miles or more']
display(distance_results[['distance_band', 'trips', 'average_fare', 'minimum_fare', 'maximum_fare']])
''')
    markdown('''
## 7. Charts
I use Matplotlib to plot the MongoDB results. The first chart compares pickup counts by hour. The second compares average metered fare by distance band. The fare chart uses `fare_amount`, not the full charge including extras.
''')
    code('''
for path in make_figures(config, gold_outputs):
    display(Image(filename=path))
''')
    markdown('''
## 8. Check the results
The raw and cleaned database counts must match the saved sample. Cleaned plus excluded rows must equal 100,000, and every Gold grouping must total the same cleaned trips. I also check that the source file is unchanged and repeating an existing upsert does not create another document.
''')
    code('''
validation = validate_project(config, db, source, sample, cleaning, gold_metrics)
display(pd.Series(validation, name='Validation checks'))
assert all(validation.values())
client.close()
print('All project checks passed.')
''')
    markdown('''
## 9. Findings
The findings below are filled from this run's MongoDB results.
''')
    markdown('''
## Submission and sources
Code and executed notebook: https://github.com/thinhnguyen2026/nyc-taxi-mongodb-final

For submission I will record a readable 5-6 minute screen walkthrough, upload it to YouTube as Unlisted, and put the video and repository links in Canvas. The video must show ingestion, counts, cleaning, aggregation, charts, and the reason for choosing MongoDB. The recording and Canvas submission are separate from completing the analysis.

- Assignment: FinalFall26.pdf, pages 1-2; Lecture 13, Medallion in Final Project.
- Dataset source: https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page
- Field definitions: https://www.nyc.gov/assets/tlc/downloads/pdf/data_dictionary_trip_records_yellow.pdf
- Sampling: https://duckdb.org/docs/stable/sql/samples
''')
    return nbf.v4.new_notebook(
        cells=cells,
        metadata={
            'kernelspec': {'display_name': 'Python 3', 'language': 'python', 'name': 'python3'},
            'language_info': {'name': 'python'},
        },
    )
