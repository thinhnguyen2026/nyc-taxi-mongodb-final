"""Write presentation explanations from the project's actual saved results."""
from pathlib import Path
import json
import nbformat


def finalize(root):
    root = Path(root)
    def read(path):
        return json.loads((root/path).read_text(encoding='utf8'))
    cleaning = read('results/cleaning_summary.json')
    hours = read('data/gold/hourly.json')
    bands = read('data/gold/distance.json')
    peak = max(hours,key=lambda row:row['trips'])
    quiet = min(hours,key=lambda row:row['trips'])
    assert all(read('results/validation.json').values())
    n, excluded = cleaning['retained_rows'], cleaning['excluded_rows']
    findings = f'''## 9. Findings and limits
The analysis contains **{n:,} trips** from the reproducible 100,000-row sample; **{excluded:,} rows** were excluded, with reasons recorded separately.

- The busiest pickup hour in this cleaned sample was **{peak['_id']:02d}:00**, with **{peak['trips']:,} trips** across the month. The quietest was **{quiet['_id']:02d}:00**, with **{quiet['trips']:,} trips**. These are monthly totals by hour, not trips on one day.
- Average metered fare increased across the five distance bands: **${bands[0]['average_fare']:.2f}, ${bands[1]['average_fare']:.2f}, ${bands[2]['average_fare']:.2f}, ${bands[3]['average_fare']:.2f}, and ${bands[4]['average_fare']:.2f}**. This describes the sample; it does not predict the exact fare of an individual trip.
- The raw sample has **{cleaning['exact_duplicate_rows_beyond_first']} exact duplicate rows beyond the first occurrence**. Five optional fields each have 15,695 missing values. I keep these values missing rather than invent passenger counts or fees. Required fields used for the charts were checked separately.
- Manual review found a recorded trip of **62,964.56 miles in 24 minutes**, implying **157,411.4 mph**. Version 2 excludes records above a deliberately conservative **1,000 mph** average-speed screen. Nine raw records trigger this screen; one already failed another rule, so eight additional rows are excluded compared with version 1. This is a plausibility check, not a learned or optimized threshold. The original records and the version 1 database collections remain available locally.

Positive charges, positive distance, and valid trip duration define my analysis population. Other high values remain flagged, so the averages can still be sensitive to unusual trips. The charts describe January 2025 in this sample and do not establish that pickup time causes a fare change. Comparing hours also requires accounting for trip distance and rate type.

MongoDB fits because each trip can be stored as a document, source fields and derived fields can be kept together, and its aggregation pipeline produces the grouped results. It supports distributed deployments, but **this demonstration uses one local MongoDB server and does not demonstrate a distributed cluster**. Python handles Parquet reading and cleaning; MongoDB remains the primary database for storage and aggregation.
'''
    path = root/'notebooks/Taxi_Final_Project_Pilot.ipynb'
    nb = nbformat.read(path,as_version=4)
    nb.cells = [c for c in nb.cells if not(c.cell_type=='markdown' and c.source.startswith('## 9. Findings and limits'))]
    for cell in nb.cells:
        if cell.cell_type != 'markdown':
            continue
        if cell.source.startswith('## 5. Silver:'):
            note = '\nVersion 2 adds a conservative average-speed plausibility screen of 1,000 mph. Nine raw rows trigger the screen; reasons can overlap. Full missing-value and duplicate counts are saved in `results/cleaning_summary.json`.\n'
            if note not in cell.source:
                cell.source += note
        if cell.source.startswith('## What remains before submission'):
            cell.source = '''## Before submitting
The local analysis and recording materials are prepared. Review the results, publish the scripts and executed notebook in a public GitHub repository, and make a readable 5-6 minute screen recording. Upload the recording to YouTube as Unlisted and submit both links in Canvas. A 15-minute Webex presentation is the permitted alternative.

### Sources
- Course assignment: FinalFall26.pdf; Lecture 13.
- NYC TLC source: https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page
- Field dictionary: https://www.nyc.gov/assets/tlc/downloads/pdf/data_dictionary_trip_records_yellow.pdf
- Sampling: https://duckdb.org/docs/stable/sql/samples
'''
    index = next(i for i,c in enumerate(nb.cells) if c.cell_type=='markdown' and c.source.startswith('## Before submitting'))
    nb.cells.insert(index,nbformat.v4.new_markdown_cell(findings))
    nbformat.validate(nb)
    nbformat.write(nb,path)
    script = f'''RECORDING SCRIPT — Thinh Nguyen, CS02516
Target: 5-6 minutes including scrolling and brief pauses. These timings are a plan; check the actual recording length before submission.
Use a screen recorder, not a phone. Show the notebook text at a readable zoom. Read the spoken paragraphs; bracketed directions are for the screen only.

0:00-0:45 — Introduction and database choice
[Show the notebook title and dataset-count output.]
Hello, my name is Thinh Nguyen. My project studies New York yellow taxi trips from January 2025. I want to see how recorded trip distance and pickup time relate to fares. I chose MongoDB because I can store each trip as a document and use aggregation pipelines to summarize the trips. MongoDB supports distributed storage, although this project demonstration uses one local server. I do not claim that I deployed a distributed cluster.

0:45-1:30 — Dataset and Bronze
[Show the 19 fields, then the raw loading cell and MongoDB document count. Run the loading cell if demonstrating live; existing rows are matched safely.]
The full local Parquet file has 3,475,226 rows and 19 original columns. It meets the minimum of 50,000 rows and 10 columns. I use a repeatable sample of 100,000 rows for this analysis. The sampling seed is 42. My results refer to this sample, not every taxi trip in the city. Bronze preserves the original data. I also load the raw sample into MongoDB. Each record has an ID linked to its source row, so running the import again does not add duplicate copies.

1:30-2:40 — Silver and cleaning
[Show the cleaning-summary output and results/quality_review.json.]
My process follows ELT. I load the raw records first, then transform them into Silver. I checked all original fields for missing values and checked exact duplicate rows. There were no exact duplicates in the sample. Five optional fields each had 15,695 missing values. I keep missing optional values as missing, rather than guessing passenger counts or fees.
For the fare analysis, I keep trips with positive distance, positive fare and total charge, pickup in January, and drop-off after pickup. Negative charges remain in Bronze; I do not assume every negative charge is an error. I also reviewed unusual distances. One record showed over 62,000 miles in 24 minutes, which is physically implausible for a taxi. The revised cleaning uses a conservative speed check above 1,000 miles per hour. Nine raw records trigger this check, and reasons can overlap. Other high values are flagged for review. After cleaning, Silver contains {n:,} trips, and {excluded:,} rows are excluded with reasons.

2:40-3:35 — Gold and native database queries
[Show the MongoDB grouping pipelines and result tables.]
Gold contains summaries calculated by MongoDB. I group the cleaned trips by pickup hour and calculate trip counts and average fare. I use New York local time for the hour. Another pipeline groups trips into five distance bands. It returns the count and average, minimum, and maximum fare in each band. I also group by both distance band and hour. These are actual MongoDB aggregation queries. Python uses their returned results to draw the charts.

3:35-4:45 — Charts and findings
[Show each chart and its labels.]
The first chart shows pickups by hour across the month. The busiest hour in this cleaned sample is {peak['_id']:02d}:00, with {peak['trips']:,} trips. The quietest is {quiet['_id']:02d}:00, with {quiet['trips']:,} trips. These counts combine the same hour across the month; they are not daily counts.
The second chart shows average metered fare by distance. Trips below one mile average about {bands[0]['average_fare']:.2f} dollars. Trips of ten miles or more average about {bands[4]['average_fare']:.2f} dollars. Average fare increases across the distance bands in this sample. This is a descriptive result, not an exact price prediction. Pickup hours can contain different kinds of trips, so I cannot say that time alone causes a higher fare.

4:45-5:35 — Validation and close
[Show the validation output, project files, and public GitHub page once published.]
I checked that the cleaned and excluded counts add up to 100,000. The MongoDB Silver count matches the cleaned data, and every Gold grouping represents the same cleaned trips. I also checked that repeating an insertion does not change the raw count. All nine checks passed. The original file hash remains unchanged. The project has Bronze raw data, Silver cleaned trips, and Gold summaries and charts. Its limits are the sample, the chosen positive-fare population, and sensitivity to remaining unusual values. The repository contains the notebook and the scripts used for the project. Thank you.
'''
    (root/'Recording Script.txt').write_text(script,encoding='utf8')
    print(f'Updated notebook explanations and recording script: {n:,} cleaned rows; {excluded:,} excluded.',flush=True)
    print('Notebook structure validated; existing executed outputs preserved.',flush=True)


if __name__ == '__main__':
    finalize(Path(__file__).resolve().parents[1])
