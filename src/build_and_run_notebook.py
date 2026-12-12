from pathlib import Path
import json
import sys
import time

import nbformat as nbf
from nbclient import NotebookClient
from jupyter_client import KernelManager

ROOT=Path(__file__).resolve().parents[1]
DEST=ROOT/'notebooks/Taxi_Final_Project_Pilot.ipynb'
cells=[]
def md(text):cells.append(nbf.v4.new_markdown_cell(text))
def code(text):cells.append(nbf.v4.new_code_cell(text))

md('''# NYC Taxi Fare Patterns: Distance and Pickup Time
Thinh Nguyen | CS02516 | Final Project Option 1

**Current stage: 100,000-row pilot, not the final submission.**

My question is: **How do recorded trip distance and pickup time relate to the metered fare?**
I use MongoDB for document storage and aggregation, Python for cleaning, and Matplotlib for charts.
I use ELT: keep the original data in Bronze, load the raw pilot into MongoDB, then build Silver and Gold.

The assignment requires at least 50,000 rows and 10 columns. The final repository and 5-6 minute presentation are still to be prepared.
''')
md('''## 1. Set up the project
The local pilot uses a separate MongoDB database. The source data remains unchanged.
The fallback driver path below reuses the MongoDB package already available from my earlier class work. On another computer, install `requirements.txt`.
''')
code('''from pathlib import Path
import importlib.util
import json
import sys
import pandas as pd
from IPython.display import display, Image

ROOT = Path.cwd()
if ROOT.name == 'notebooks':
    ROOT = ROOT.parent
sys.path.insert(0, str(ROOT))
existing_driver = ROOT.parent / 'MongoDB mini HW' / 'tools' / 'python'
if importlib.util.find_spec('pymongo') is None and existing_driver.exists():
    sys.path.insert(0, str(existing_driver))
from src.taxi_pipeline import (Config, inspect_source, prepare_bronze,
    connect_mongodb, load_bronze, clean_sample, load_silver, run_gold,
    make_figures, validate_pilot, HOURLY_PIPELINE, DISTANCE_PIPELINE)
config = Config(ROOT, ROOT.parent / 'yellow_tripdata_2025-01.parquet',
                mongo_uri='mongodb://127.0.0.1:27029')
print('Research question: distance, pickup time, and metered fare.')
print('MongoDB database:', config.database)
''')
md('''## 2. Check the full dataset against the assignment
I count the original data columns, not MongoDB's `_id` or my added lineage fields.
This local course copy has 19 source columns. The current TLC dictionary lists additional fields, so this project records its exact file hash and uses the schema actually present.
''')
code('''source = inspect_source(config)
display(pd.DataFrame([
    {'Requirement':'Rows','Required minimum':50000,'Actual':source['rows']},
    {'Requirement':'Columns','Required minimum':10,'Actual':source['columns']}
]))
display(pd.DataFrame(source['schema'])[['column_name','column_type']])
print('Dataset eligible:', source['dataset_eligible'])
print('Source SHA-256:', source['sha256'])
''')
md('''## 3. Bronze: preserve raw data and prepare the pilot
I keep a full raw copy. I select exactly 100,000 rows from the full file using reservoir sampling with seed 42 and one thread. The seed is only for repeatability; it is not a claim that the sample is perfectly representative.
100,000 rows is twice the assignment's minimum and lets me measure loading and storage before choosing the final load size.
''')
code('''sample = prepare_bronze(config, source)
display(pd.Series(sample, name='Pilot preparation'))
raw_preview = pd.read_json(config.raw_json, lines=True, nrows=3)
display(raw_preview)
''')
md('''## 4. Load raw records into MongoDB
The collection keeps all original source fields. A deterministic `_id` links each document to its original Parquet row, so rerunning an upsert does not create another copy.
The load time below is a measured local pilot result, not a cloud benchmark.
''')
code('''client, db = connect_mongodb(config)
bronze_metrics = load_bronze(config, db, source)
display(pd.Series(bronze_metrics, name='MongoDB Bronze pilot'))
print('MongoDB count:', db.bronze_trips.count_documents({}))
''')
md('''## 5. Silver: clean an explicit analysis cohort
For this first pilot, I study positive-distance trips with positive fare and total charge, a pickup in January 2025, and a drop-off after pickup.
Excluded rows stay in Bronze and are listed separately with reasons. Negative charges are outside this analysis scope; I am not claiming they are necessarily data errors.
Missing optional fields stay missing. Payment code 0 means Flex Fare in the TLC dictionary, so I do not treat it as missing.
Values above the sample's 99th percentile are flagged for review and retained. These flags are provisional; they do not prove an observation is wrong.
''')
code('''silver_frame, cleaning = clean_sample(config, source)
display(pd.Series({key:cleaning[key] for key in ['input_rows','retained_rows','excluded_rows','source_columns_preserved']}))
display(pd.Series(cleaning['exclusion_reasons_may_overlap'], name='Reason counts; overlaps are possible'))
display(pd.Series(cleaning['retained_optional_field_flags'], name='Retained review flags'))
silver_metrics = load_silver(config, db, silver_frame)
display(pd.Series(silver_metrics, name='MongoDB Silver pilot'))
''')
md('''## 6. Gold: MongoDB aggregation queries
These pipelines group trips by New York pickup hour and by recorded distance band. I also group by both hour and distance band to support comparisons at similar distances.
The original wall-clock strings remain in Bronze. Derived UTC timestamps and an explicit New York timezone keep the hour grouping consistent.
''')
code('''print('Hourly pipeline:')
print(json.dumps(HOURLY_PIPELINE, indent=2))
print('Distance pipeline:')
print(json.dumps(DISTANCE_PIPELINE, indent=2))
gold_outputs, gold_metrics = run_gold(config, db)
display(pd.DataFrame(gold_outputs['hourly']))
display(pd.DataFrame(gold_outputs['distance']))
display(pd.DataFrame(gold_metrics).T)
''')
md('''## 7. Visualize the pilot
These are exploratory charts from the cleaned pilot. They describe this sample and cohort. Means can be affected by extreme values, and these charts do not establish a causal effect of pickup time or distance.
''')
code('''figure_paths = make_figures(config, gold_outputs)
for path in figure_paths:
    display(Image(filename=path))
''')
md('''## 8. Verify counts and safe reruns
The cleaned and excluded counts must add up to the raw pilot count. Each Gold grouping must represent the same cleaned cohort. I also check that one repeated upsert leaves the raw document count unchanged.
''')
code('''validation = validate_pilot(config, db, source, sample, cleaning, gold_metrics)
display(pd.Series(validation, name='Validation checks'))
assert all(validation.values())
client.close()
print('Pilot completed. Review the cleaning rules and results before the final run.')
''')
md('''## What remains before submission
- Review flagged extreme values and justify the final analysis cohort.
- Decide the final sample/load size using the measured pilot results.
- Interpret the final query results and explain why MongoDB fits the application.
- Prepare the public GitHub repository and a readable 5-6 minute screen recording, or arrange the 15-minute Webex presentation.
- Submit the repository and unlisted YouTube links in the Canvas text box if using the recording option.

### Sources
- Course assignment: FinalFall26.pdf; Lecture 13, Medallion and ETL/ELT discussion.
- NYC TLC trip data: https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page
- Yellow taxi dictionary: https://www.nyc.gov/assets/tlc/downloads/pdf/data_dictionary_trip_records_yellow.pdf
- DuckDB sampling: https://duckdb.org/docs/stable/sql/samples
''')
nb=nbf.v4.new_notebook(cells=cells,metadata={'kernelspec':{'display_name':'Python 3','language':'python','name':'python3'},'language_info':{'name':'python','version':sys.version.split()[0]}})
nbf.write(nb,DEST)
print('Notebook created:',DEST,flush=True)
manager=KernelManager(kernel_name='python3')
manager.kernel_spec.argv[0]=sys.executable
def on_start(cell,cell_index,**kwargs):
    if cell.cell_type=='code':print(f'\nEXECUTING NOTEBOOK CELL {cell_index}:\n{cell.source}',flush=True)
def on_done(cell,cell_index,**kwargs):
    for output in cell.get('outputs',[]):
        if output.output_type=='stream':print(output.text,flush=True)
        elif 'text/plain' in output.get('data',{}):print(output.data['text/plain'],flush=True)
        elif 'image/png' in output.get('data',{}):print('[Figure rendered]',flush=True)
start=time.perf_counter()
try:
    NotebookClient(nb,km=manager,timeout=600,resources={'metadata':{'path':str(ROOT)}},on_cell_start=on_start,on_cell_executed=on_done).execute(cwd=str(ROOT))
finally:
    nbf.write(nb,DEST)
    if manager.has_kernel:manager.shutdown_kernel(now=True)
print(f'EXECUTED NOTEBOOK SAVED; wall time {time.perf_counter()-start:.2f} seconds.',flush=True)
from presentation_materials import finalize
finalize(ROOT)
