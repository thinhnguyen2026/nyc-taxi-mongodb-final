"""Add measured findings and write the recording script."""
from pathlib import Path
import json

import nbformat


def finalize(root):
    root = Path(root)

    def read(name):
        return json.loads((root / name).read_text(encoding='utf8'))

    cleaning = read('results/cleaning_summary.json')
    hours = read('data/gold/hourly.json')
    bands = read('data/gold/distance.json')
    peak = max(hours, key=lambda row: row['trips'])
    quiet = min(hours, key=lambda row: row['trips'])
    retained = cleaning['retained_rows']
    excluded = cleaning['excluded_rows']
    assert all(read('results/validation.json').values())

    findings = f'''## 9. Findings
The cleaned sample contains **{retained:,} trips**. I excluded **{excluded:,} rows**, while keeping the raw records in Bronze.

**Which pickup hours have the most trips?**
The busiest hour was **{peak['_id']:02d}:00**, with **{peak['trips']:,} trips**. The quietest was **{quiet['_id']:02d}:00**, with **{quiet['trips']:,} trips**. These counts combine each pickup hour across January; they are not counts for a single day.

**How does average fare change with distance?**

| Recorded distance | Trips | Average metered fare |
| --- | ---: | ---: |
| Below 1 mile | {bands[0]['trips']:,} | ${bands[0]['average_fare']:.2f} |
| 1 to below 3 miles | {bands[1]['trips']:,} | ${bands[1]['average_fare']:.2f} |
| 3 to below 5 miles | {bands[2]['trips']:,} | ${bands[2]['average_fare']:.2f} |
| 5 to below 10 miles | {bands[3]['trips']:,} | ${bands[3]['average_fare']:.2f} |
| 10 miles or more | {bands[4]['trips']:,} | ${bands[4]['average_fare']:.2f} |

Average fare increased across the distance bands. This is a comparison of groups, not an exact fare prediction for an individual trip.

**Limits:** The findings describe this 100,000-row sample and its positive-fare population. Missing optional values remain unknown, and retained high values can affect averages. Different hours also contain different types of trips, so I cannot conclude that pickup time alone causes a fare change.
'''
    path = root / 'notebooks' / 'Taxi_Final_Project.ipynb'
    notebook = nbformat.read(path, as_version=4)
    matches = [c for c in notebook.cells if c.cell_type == 'markdown' and c.source.startswith('## 9. Findings')]
    assert len(matches) == 1
    matches[0].source = findings
    nbformat.validate(notebook)
    nbformat.write(notebook, path)

    script = f'''RECORDING SCRIPT - Thinh Nguyen, CS02516
Aim for 5-6 minutes, including running cells and short pauses. Check the actual recording length before uploading. Bracketed lines describe what to show; do not read them aloud.

0:00-0:45 - Project and database choice
[Show the title and section 1.]
Hello, my name is Thinh Nguyen. My final project uses yellow taxi trips from January 2025. I want to answer two questions: which pickup hours have the most trips, and how average fare changes with trip distance. I chose this data because it includes the time, distance, and fare fields needed for those comparisons. I chose MongoDB because each trip can be stored as a document, and I can use its aggregation pipeline to calculate the summaries. MongoDB supports distributed deployments; this demonstration uses one local server.

0:45-1:30 - Dataset and Bronze
[Run the setup and dataset cells. Show the source schema and raw sample.]
The full file has 3,475,226 rows and 19 original columns. The assignment requires at least 50,000 rows and ten columns. I use a sample of 100,000 rows, which also meets the minimum. The sampling seed is 42, and I keep the full raw file unchanged. My findings refer to the sample. Bronze contains the raw records. Each document has an ID linked to its original row, so repeating an import does not create another copy.
[Run the MongoDB loading cell. Show inserted and matched counts and the stored document.]
This output shows the number of raw documents stored in MongoDB. It also separates new insertions from matches. If I run it again, it matches existing records instead of inserting duplicates.

1:30-2:45 - Silver and cleaning
[Show section 5. Run the cleaning cell and show all three output tables.]
I load the raw sample first, then use Python to clean the same saved sample and load the Silver collection. The Gold calculations run in MongoDB. This follows a load-first, ELT-style order, with cleaning performed in Python.
I checked exact duplicate rows and missing values in all 19 original fields. The sample had no exact duplicates. Five optional fields each had 15,695 missing values. I leave these values missing because I do not have evidence to fill them, and they are not needed for the two charts.
For this analysis, I keep positive-distance trips with positive fare and total charge, pickup in January, and drop-off after pickup. Negative charges remain in Bronze; I am not saying they are always errors. I also check recorded average speed. One record claimed over 62,000 miles in 24 minutes. I use a conservative screen above 1,000 miles per hour to exclude implausible records. Nine raw rows trigger it, and reasons can overlap. Silver contains {retained:,} trips. There are {excluded:,} excluded rows, with their IDs and reasons saved separately.

2:45-3:40 - Gold aggregation
[Run section 6. Point to the group, sum, average, and sort expressions.]
These are MongoDB aggregation pipelines. The first groups the cleaned trips by pickup hour in New York local time. It calculates trip counts and average fare. The second groups them into five distance bands and calculates counts and fare summaries. I also save a summary by both hour and distance. Python receives these database results and uses them for plotting. The Gold collections store the grouped results, so the calculations are not only done in a Python table.

3:40-4:50 - Charts and answers
[Run the chart cell and explain both charts.]
The first chart shows that the busiest pickup hour in this cleaned sample was {peak['_id']:02d}:00, with {peak['trips']:,} trips across the month. The quietest was {quiet['_id']:02d}:00, with {quiet['trips']:,} trips. The second chart compares average metered fare across distance bands. Trips below one mile average about {bands[0]['average_fare']:.2f} dollars, while trips of ten miles or more average about {bands[4]['average_fare']:.2f} dollars. Average fare increases across the distance bands. These are group averages, not predictions for an individual trip. The fare measure is the metered fare, rather than the total charge including extras.

4:50-5:45 - Validation, limits, and repository
[Run section 8, then show the findings and GitHub page.]
All nine validation checks pass. The cleaned and excluded rows add up to 100,000. The MongoDB counts match the saved data, every Gold grouping totals the same cleaned population, and the original file hash is unchanged. The limits are the sample, the positive-fare selection, and sensitivity of averages to remaining unusual values. The notebook shows Bronze ingestion, Silver cleaning, Gold summaries, and the charts. My public GitHub repository contains the notebook and scripts used for this project. Thank you.
'''
    (root / 'Recording Script.txt').write_text(script, encoding='utf8')
    print(f'Findings and recording script updated from {retained:,} cleaned trips.', flush=True)


if __name__ == '__main__':
    finalize(Path(__file__).resolve().parents[1])
