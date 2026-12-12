"""Small, reproducible MongoDB pilot for the Option 1 final project."""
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
    database: str = 'thinh_taxi_final_2025_01_pilot'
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
    """Keep the full raw file and a fixed-seed, single-threaded pilot."""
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
        assert parquet.exists() and config.raw_json.exists(), 'Pilot output is missing.'
        assert sha256(parquet) == previous['sample_sha256'], 'Pilot file changed.'
        return previous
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
    client = MongoClient(config.mongo_uri or os.environ.get('MONGODB_URI','mongodb://127.0.0.1:27029'), serverSelectionTimeoutMS=3000, appname='ThinhTaxiFinalPilot')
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
    assert count == config.sample_size, 'Unexpected pilot count; inspect the dedicated collection.'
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
    assert len(clean) >= 50000, 'The cleaned pilot is below the assignment minimum; revise the pilot size.'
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

