# Population Data Scraper

## Source URL
https://en.wikipedia.org/wiki/List_of_countries_and_dependencies_by_population

## Description of Data
This script scrapes the Wikipedia page containing the list of countries and dependencies by population. The main table includes:
- Rank (derived in the final step)
- Country/Territory
- Population
- Percentage of world population
- Date of estimate/projection
- Source

The data is based on official national estimates, censuses, and UN projections. As of late 2025, the world population is approximately 8.232 billion, with India recently surpassing China as the most populous country.

## Cleaning steps performed
The cleaning process involves the following explicit steps:
1.  **Rename columns** (e.g., `location` to `country`, `population` to `population_raw`).
2.  **Strip whitespace** from raw string columns.
3.  **Lowercase** country names.
4.  **Convert population to integer** (removes commas, bracketed footnotes, and extracts the first number).
5.  **Convert percent_world to float** (removes `%` sign and converts to decimal).
6.  **Parse date** into a date object where possible (`date_parsed`).
7.  **Drop rows with missing/invalid population** (`population` must be present and greater than 0).
8.  **Extract `year`** from the parsed date (defaults to current year if missing/invalid) and **calculate `rank`** (0-indexed).

Final columns submitted to Kafka/output files: `rank`, `country`, `population`, `percent_world`, `year`

## Kafka Topic
Messages are sent to topic: `bonus_22B030589`

## Sample Kafka Message (JSON)
```json
{
  "rank": 1,
  "country": "india",
  "population": 1417492000,
  "percent_world": 0.173,
  "year": 2025
}
```
## Screen Recording


https://github.com/user-attachments/assets/025c1d8a-0877-4036-ad9a-8449a7daf7bf



## Files submited
- `script.py` — the full pipeline (scrape, clean, kafka produce, save).
- `cleaned_data.csv` — final structured dataset.
- `cleaned_data.json` — final structured dataset in JSON.
- `README.md`
