from pathlib import Path
import json
from collections import Counter
ROOT = Path(__file__).resolve().parents[1]
rows = [json.loads(line) for line in (ROOT/'data/bronze/pilot_100000.ndjson').open(encoding='utf8')]
fields = json.loads((ROOT/'results/source_manifest.json').read_text())['fields']
identities = Counter(json.dumps({f:r.get(f) for f in fields}, sort_keys=True) for r in rows)
missing = {f:sum(r.get(f) is None or r.get(f)=='' for r in rows) for f in fields}
top = sorted(rows, key=lambda r:r['trip_distance'], reverse=True)[:5]
review = {'sample_rows':len(rows),'exact_duplicate_rows_beyond_first':sum(n-1 for n in identities.values()),'missing_or_empty_per_field':missing,'largest_recorded_distances':[{f:r[f] for f in ['_source_row','trip_distance','fare_amount','tpep_pickup_datetime','tpep_dropoff_datetime']} for r in top]}
(ROOT/'results/quality_review.json').write_text(json.dumps(review,indent=2),encoding='utf8')
print(json.dumps(review,indent=2),flush=True)
