"""Package only reviewed project files, excluding raw data and local database files."""
from pathlib import Path
import json
import zipfile

ROOT = Path(__file__).resolve().parents[1]
files = [ROOT/name for name in ['.gitignore','README.md','requirements.txt','Recording Script.txt']]
for directory in ['src','notebooks','figures','results']:
    files += [p for p in (ROOT/directory).iterdir() if p.is_file() and p.name!='preflight.json']
assert all(json.loads((ROOT/'results/validation.json').read_text()).values())
target = ROOT/'output/Taxi_Final_Project_GitHub.zip'
target.parent.mkdir(exist_ok=True)
with zipfile.ZipFile(target,'w',zipfile.ZIP_DEFLATED) as archive:
    for path in sorted(files):
        archive.write(path,path.relative_to(ROOT).as_posix())
with zipfile.ZipFile(target) as archive:
    assert archive.testzip() is None
    assert not any(name.startswith(('data/','tmp/','logs/')) for name in archive.namelist())
    print('Local GitHub package verified:',target,flush=True)
    print('Files:',len(archive.namelist()),'Bytes:',target.stat().st_size,flush=True)
    print('No upload or publication performed.',flush=True)
