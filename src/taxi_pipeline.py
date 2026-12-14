"""Load, clean, and summarize the taxi sample for the final project."""
from __future__ import annotations

from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime, timezone
import hashlib
import json
import math
import os
from pathlib import Path
import shutil
import subprocess
import time
from zoneinfo import ZoneInfo

import pandas as pd
from pymongo import MongoClient, UpdateOne

NYC = ZoneInfo('America/New_York')
COHORT = 'positive_fare_v2'

@dataclass
class Config:
    root: Path
    source: Path
    sample_size: int = 100000
    seed: int = 42
    database: str = 'thinh_taxi_final_2025_01'
    mongo_uri: str | None = field(default=None, repr=False)

    def __post_init__(self):
        # These folders are created locally; generated data is not kept in Git.
        for folder in ['data/bronze', 'data/silver', 'data/gold', 'results', 'figures', 'tmp']:
            (self.root / folder).mkdir(parents=True, exist_ok=True)

    @property
    def raw_json(self):
        return self.root / 'data/bronze/pilot_100000.ndjson'

def save_json(path, value):
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    Path(path).write_text(json.dumps(value, indent=2, default=str, allow_nan=False), encoding='utf8')

def sha256(path):
    digest = hashlib.sha256()
    with Path(path).open('rb') as file:
        for chunk in iter(lambda: file.read(1024 * 1024), b''):
            digest.update(chunk)
    return digest.hexdigest()

def sql_path(path):
    return str(Path(path).resolve()).replace('\\', '/').replace("'", "''")

def sql(config, statement, expect_rows=True):
    """Use Python DuckDB when installed; otherwise use the existing CLI."""
    prefix = "SET threads=1; SET memory_limit='512MB'; SET temp_directory='" + sql_path(config.root/'tmp/duckdb') + "'; "
    (config.root/'tmp/duckdb').mkdir(parents=True, exist_ok=True)
    try:
        import duckdb
        if not hasattr(duckdb, 'connect'):
            raise ImportError('A local folder named duckdb is not the DuckDB package.')
    except ImportError:
        binary = shutil.which('duckdb')
        if binary is None:
            raise RuntimeError('Install the listed DuckDB dependency first.')
        result = subprocess.run([binary, '-json', '-batch', ':memory:', '-c', prefix+statement], capture_output=True, text=True)
        if result.returncode:
            raise RuntimeError(result.stderr)
        return json.loads(result.stdout) if expect_rows and result.stdout.strip() else []
    else:
        with duckdb.connect(':memory:') as connection:
            cursor = connection.execute(prefix+statement)
            keys = [column[0] for column in cursor.description] if cursor.description else []
            return [dict(zip(keys, row)) for row in cursor.fetchall()] if keys else []

def inspect_source(config):
    path = sql_path(config.source)
    schema = sql(config, f"DESCRIBE SELECT * FROM read_parquet('{path}');")
    fields = [column['column_name'] for column in schema]
    rows = sql(config, f"SELECT count(*) AS rows FROM read_parquet('{path}');")[0]['rows']
    required = {'tpep_pickup_datetime','tpep_dropoff_datetime','trip_distance','fare_amount','total_amount','payment_type'}
    assert required.issubset(fields), 'A required analysis field is missing.'
    assert rows >= 50000 and len(fields) >= 10, 'Dataset does not meet the assignment minimum.'
    fingerprint = sha256(config.source)
    manifest = {'file':config.source.name,'sha256':fingerprint,'bytes':config.source.stat().st_size,'rows':rows,'columns':len(fields),'fields':fields,'schema':schema,'minimum_rows':50000,'minimum_columns':10,'dataset_eligible':True,'source_page':'https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page','copy_note':'Existing local course copy; no claim of byte identity with the current online release.'}
    target = config.root/'results/source_manifest.json'
    if target.exists():
        assert json.loads(target.read_text())['sha256'] == fingerprint, 'Source changed; choose a new dataset version explicitly.'
    save_json(target, manifest)
    return manifest

def prepare_bronze(config, manifest):
    """Keep the full raw file and a repeatable 100,000-row sample."""
    start = time.perf_counter()
    bronze = config.root/'data/bronze'
    bronze.mkdir(parents=True, exist_ok=True)
    raw_copy = bronze/config.source.name
    if not raw_copy.exists():
        shutil.copy2(config.source, raw_copy)
    assert sha256(raw_copy) == manifest['sha256']
    parquet = bronze/'pilot_100000.parquet'
    sample_manifest = config.root/'results/sample_manifest.json'
    if sample_manifest.exists():
        previous = json.loads(sample_manifest.read_text())
        assert previous['source_sha256'] == manifest['sha256'] and previous['rows'] == config.sample_size and previous['seed'] == config.seed
        if parquet.exists() and config.raw_json.exists():
            assert sha256(parquet) == previous['sample_sha256'], 'Sample Parquet file changed.'
            assert sha256(config.raw_json) == previous['raw_json_sha256'], 'Sample JSON file changed.'
            return previous
        # Generated data is ignored by Git, so a fresh checkout must rebuild it.
        print('Rebuilding the saved sample because local data files are missing.', flush=True)
    statement = f"""
    CREATE TEMP TABLE sampled AS
    SELECT * EXCLUDE (file_row_number), file_row_number AS _source_row
    FROM read_parquet('{sql_path(raw_copy)}', file_row_number=true)
    USING SAMPLE reservoir({config.sample_size} ROWS) REPEATABLE ({config.seed});
    COPY (SELECT * FROM sampled ORDER BY _source_row)
      TO '{sql_path(parquet)}' (FORMAT PARQUET);
    COPY (SELECT * FROM sampled ORDER BY _source_row)
      TO '{sql_path(config.raw_json)}' (FORMAT JSON, ARRAY false);
    """
    sql(config, statement, expect_rows=False)
    rows = sql(config, f"SELECT count(*) AS rows FROM read_parquet('{sql_path(parquet)}');")[0]['rows']
    assert rows == config.sample_size
    result = {'rows':rows,'source_columns':manifest['columns'],'seed':config.seed,'threads':1,'method':'reservoir sampling of the full source; retained original Parquet row numbers','source_sha256':manifest['sha256'],'sample_sha256':sha256(parquet),'sample_bytes':parquet.stat().st_size,'raw_json_sha256':sha256(config.raw_json),'prepare_seconds':round(time.perf_counter()-start,3)}
    save_json(sample_manifest, result)
    return result

def connect_mongodb(config):
    # Credentials, if used in a future deployment, are read from the environment.
    client = MongoClient(config.mongo_uri or os.environ.get('MONGODB_URI','mongodb://127.0.0.1:27029'), serverSelectionTimeoutMS=3000, appname='ThinhTaxiFinal')
    client.admin.command('ping')
    return client, client[config.database]

def load_bronze(config, database, manifest):
    collection = database.bronze_trips
    start = time.perf_counter()
    inserted = matched = 0
    operations = []
    for line in config.raw_json.open(encoding='utf8'):
        document = json.loads(line)
        document['_id'] = manifest['sha256'][:16]+':'+str(document['_source_row'])
        document['_source_file'] = manifest['file']
        operations.append(UpdateOne({'_id':document['_id']},{'$setOnInsert':document},upsert=True))
        if len(operations) == 1000:
            result = collection.bulk_write(operations, ordered=False)
            inserted += result.upserted_count
            matched += result.matched_count
            operations = []
    if operations:
        result = collection.bulk_write(operations, ordered=False)
        inserted += result.upserted_count
        matched += result.matched_count
    count = collection.count_documents({})
    assert count == config.sample_size, 'Unexpected sample count; inspect the project collection.'
    stats = database.command('collStats','bronze_trips')
    elapsed = time.perf_counter()-start
    result = {'documents':count,'source_columns':manifest['columns'],'inserted_this_run':inserted,'matched_this_run':matched,'load_seconds':round(elapsed,3),'documents_per_second':round(config.sample_size/elapsed,1),'logical_data_bytes':stats['size'],'storage_bytes':stats['storageSize'],'index_bytes':stats['totalIndexSize'],'average_document_bytes':stats.get('avgObjSize'),'version':database.client.server_info()['version'],'database':config.database,'collection':'bronze_trips'}
    save_json(config.root/'results/bronze_load.json',result)
    return result

def clean_sample(config, manifest):
    """Make an explicit analysis cohort; leave every original Bronze row intact."""
    documents = [json.loads(line) for line in config.raw_json.open(encoding='utf8')]
    seen = set()
    clean, excluded = [], []
    reasons_count = Counter()
    for original in documents:
        doc = dict(original)
        doc['_id'] = manifest['sha256'][:16]+':'+str(doc['_source_row'])
        reasons, flags = [], []
        identity = json.dumps({name:doc.get(name) for name in manifest['fields']},sort_keys=True,allow_nan=False)
        if identity in seen:
            reasons.append('exact_duplicate_beyond_first')
        seen.add(identity)
        pickup = datetime.fromisoformat(doc['tpep_pickup_datetime']).replace(tzinfo=NYC)
        dropoff = datetime.fromisoformat(doc['tpep_dropoff_datetime']).replace(tzinfo=NYC)
        duration = (dropoff-pickup).total_seconds()/60
        if not (pickup.year == 2025 and pickup.month == 1): reasons.append('pickup_outside_january_2025')
        if duration <= 0: reasons.append('nonpositive_duration')
        # Conservative taxi plausibility screen, not a calibrated speed estimate.
        # It catches 62,964.56 recorded miles in 24 minutes (157,411.4 mph).
        if duration > 0 and doc.get('trip_distance') is not None and doc['trip_distance']/duration*60 > 1000:
            reasons.append('implausible_average_speed_above_1000_mph')
        for field in ['trip_distance','fare_amount','total_amount']:
            value = doc.get(field)
            if value is None or not math.isfinite(value): reasons.append('nonfinite_or_missing_'+field)
            elif value <= 0: reasons.append('outside_positive_'+field+'_cohort')
        if doc.get('passenger_count') is None: flags.append('passenger_count_missing_retained')
        elif doc['passenger_count'] == 0: flags.append('passenger_count_zero_retained')
        if doc.get('RatecodeID') in [None,99]: flags.append('rate_code_unknown_retained')
        if doc.get('payment_type') == 5: flags.append('payment_type_unknown_retained')
        # Payment code 0 is Flex Fare in the TLC dictionary, not a missing value.
        if reasons:
            reasons_count.update(reasons)
            excluded.append({'_id':doc['_id'],'_source_row':doc['_source_row'],'reasons':reasons})
            continue
        doc['pickup_at'] = pickup.astimezone(timezone.utc)
        doc['dropoff_at'] = dropoff.astimezone(timezone.utc)
        doc['duration_minutes'] = duration
        doc['quality_flags'] = flags
        doc['cohort_version'] = COHORT
        clean.append(doc)
    assert len(clean) >= 50000, 'The cleaned sample is below the assignment minimum.'
    frame = pd.DataFrame(clean)
    review_thresholds = {field:float(frame[field].quantile(.99)) for field in ['trip_distance','fare_amount','duration_minutes']}
    # These are review flags, not an instruction to delete the most expensive trips.
    for doc in clean:
        for field,limit in review_thresholds.items():
            if doc[field] > limit: doc['quality_flags'].append(field+'_above_sample_p99_review')
    frame = pd.DataFrame(clean)
    with (config.root/'data/silver/positive_fare_pilot.ndjson').open('w',encoding='utf8') as file:
        for doc in clean: file.write(json.dumps(doc,default=lambda value:value.isoformat(),allow_nan=False)+'\n')
    save_json(config.root/'data/silver/excluded_rows.json',excluded)
    summary = {'cohort':COHORT,'input_rows':len(documents),'retained_rows':len(clean),'excluded_rows':len(excluded),'exclusion_reasons_may_overlap':dict(reasons_count),'retained_optional_field_flags':dict(Counter(flag for doc in clean for flag in doc['quality_flags'])),'review_p99_thresholds':review_thresholds,'source_columns_preserved':manifest['columns'],'missing_optional_values':'Retained as missing; no invented passenger counts.','negative_amounts':'Kept in Bronze; excluded from this positive-fare analysis scope, not declared corrupt.','timestamps':'Source wall-clock strings preserved; derived UTC datetimes created from America/New_York for MongoDB.'}
    summary['exact_duplicate_rows_beyond_first'] = reasons_count.get('exact_duplicate_beyond_first',0)
    summary['input_missing_or_empty_per_field'] = {name:sum(doc.get(name) is None or doc.get(name)=='' for doc in documents) for name in manifest['fields']}
    summary['plausibility_screen_mph'] = 1000
    save_json(config.root/'results/cleaning_summary.json',summary)
    return frame, summary

def load_silver(config, database, frame):
    start = time.perf_counter()
    collection = database['silver_trips_'+COHORT]
    # pandas may represent nullable source integers as NaN; use the saved JSON instead.
    records = [json.loads(line) for line in (config.root/'data/silver/positive_fare_pilot.ndjson').open(encoding='utf8')]
    for doc in records:
        doc['pickup_at'] = datetime.fromisoformat(doc['pickup_at'])
        doc['dropoff_at'] = datetime.fromisoformat(doc['dropoff_at'])
    for offset in range(0,len(records),1000):
        collection.bulk_write([UpdateOne({'_id':doc['_id']},{'$set':{key:value for key,value in doc.items() if key!='_id'}},upsert=True) for doc in records[offset:offset+1000]],ordered=False)
    assert collection.count_documents({}) == len(records)
    stats = database.command('collStats',collection.name)
    result = {'documents':len(records),'load_seconds':round(time.perf_counter()-start,3),'logical_data_bytes':stats['size'],'storage_bytes':stats['storageSize'],'index_bytes':stats['totalIndexSize'],'collection':collection.name}
    save_json(config.root/'results/silver_load.json',result)
    return result

HOUR = {'$hour':{'date':'$pickup_at','timezone':'America/New_York'}}
HOURLY_PIPELINE = [
    {'$group':{'_id':HOUR,'trips':{'$sum':1},'average_fare':{'$avg':'$fare_amount'},'average_distance_miles':{'$avg':'$trip_distance'},'average_duration_minutes':{'$avg':'$duration_minutes'}}},
    {'$sort':{'_id':1}},
]
DISTANCE_ORDER = {'$switch':{'branches':[{'case':{'$lt':['$trip_distance',limit]},'then':index} for index,limit in enumerate([1,3,5,10])],'default':4}}
DISTANCE_PIPELINE = [
    {'$group':{'_id':DISTANCE_ORDER,'trips':{'$sum':1},'average_fare':{'$avg':'$fare_amount'},'minimum_fare':{'$min':'$fare_amount'},'maximum_fare':{'$max':'$fare_amount'}}},
    {'$sort':{'_id':1}},
]
HOUR_DISTANCE_PIPELINE = [
    {'$group':{'_id':{'hour':HOUR,'distance_band':DISTANCE_ORDER},'trips':{'$sum':1},'average_fare':{'$avg':'$fare_amount'}}},
    {'$sort':{'_id.distance_band':1,'_id.hour':1}},
]

def run_gold(config, database):
    collection = database['silver_trips_'+COHORT]
    outputs, metrics = {}, {}
    for name,pipeline in [('hourly',HOURLY_PIPELINE),('distance',DISTANCE_PIPELINE),('hour_distance',HOUR_DISTANCE_PIPELINE)]:
        start = time.perf_counter()
        rows = list(collection.aggregate(pipeline,allowDiskUse=True))
        outputs[name] = rows
        save_json(config.root/f'data/gold/{name}.json',rows)
        pd.json_normalize(rows).to_csv(config.root/f'data/gold/{name}.csv',index=False)
        gold = database['gold_'+name+'_'+COHORT]
        if rows:
            gold.bulk_write([UpdateOne({'_id':row['_id']},{'$set':{key:value for key,value in row.items() if key!='_id'}},upsert=True) for row in rows],ordered=False)
        metrics[name] = {'groups':len(rows),'represented_trips':sum(row['trips'] for row in rows),'seconds':round(time.perf_counter()-start,3),'collection':gold.name}
    save_json(config.root/'results/gold_queries.json',metrics)
    return outputs,metrics

def make_figures(config, outputs):
    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    figure_paths = []
    hourly = pd.DataFrame(outputs['hourly'])
    fig,ax = plt.subplots(figsize=(8,4))
    ax.bar(hourly['_id'],hourly['trips'],color='#426b93')
    ax.set(xlabel='Pickup hour (New York local time)',ylabel='Trips in the cleaned sample',title='Taxi pickups by hour - January 2025')
    ax.set_xticks(range(0,24,2))
    fig.tight_layout()
    path = config.root/'figures/pickups_by_hour.png'
    fig.savefig(path,dpi=160);plt.close(fig);figure_paths.append(str(path))
    distance = pd.DataFrame(outputs['distance'])
    labels = ['0 to <1','1 to <3','3 to <5','5 to <10','10 or more']
    fig,ax = plt.subplots(figsize=(8,4))
    ax.bar([labels[int(value)] for value in distance['_id']],distance['average_fare'],color='#427d64')
    ax.set(xlabel='Recorded trip distance (miles)',ylabel='Mean metered fare (USD)',title='Average fare by distance band')
    fig.text(.5,.015,'Positive-fare sample; averages can be affected by unusually high values.',ha='center',fontsize=8)
    fig.tight_layout(rect=(0,.04,1,1))
    path = config.root/'figures/fare_by_distance.png'
    fig.savefig(path,dpi=160);plt.close(fig);figure_paths.append(str(path))
    save_json(config.root/'results/figures.json',[Path(path).name for path in figure_paths])
    return figure_paths

def validate_project(config, database, manifest, sample, cleaning, gold):
    bronze = database.bronze_trips
    before = bronze.count_documents({})
    first = bronze.find_one({})
    repeat = bronze.update_one({'_id':first['_id']},{'$setOnInsert':first},upsert=True)
    after = bronze.count_documents({})
    checks = {
        'source_sha256_unchanged':sha256(config.source)==manifest['sha256'],
        'raw_database_count_matches_sample':before==sample['rows']==config.sample_size,
        'original_source_columns_at_least_10':manifest['columns']>=10,
        'raw_sample_at_least_50000_rows':before>=50000,
        'cleaned_sample_at_least_50000_rows':cleaning['retained_rows']>=50000,
        'cleaning_rows_reconcile':cleaning['retained_rows']+cleaning['excluded_rows']==sample['rows'],
        'silver_database_count_matches':database['silver_trips_'+COHORT].count_documents({})==cleaning['retained_rows'],
        'gold_counts_reconcile':all(value['represented_trips']==cleaning['retained_rows'] for value in gold.values()),
        'repeat_upsert_does_not_duplicate':repeat.upserted_id is None and before==after,
    }
    assert all(checks.values()),checks
    save_json(config.root/'results/validation.json',checks)
    return checks
