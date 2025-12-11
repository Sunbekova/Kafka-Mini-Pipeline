import requests
from bs4 import BeautifulSoup
import pandas as pd
import json
from datetime import datetime
from kafka import KafkaProducer
import sys

#conf
url = "https://en.wikipedia.org/wiki/List_of_countries_and_dependencies_by_population"
student_id = "22B030589"
kafka_topic = f"bonus_{student_id}"
kafka_bootstrap = "localhost:9092"

def fetch_html(u):
    headers = {"user-agent": "Mozilla/5.0"}
    resp = requests.get(u, headers=headers, timeout=30)
    if resp.status_code != 200:
        print(f"e: failed to fetch page. status: {resp.status_code}")
        sys.exit(1)
    return resp.text

def parse_table(html, min_rows=20):
    soup = BeautifulSoup(html, "html.parser")
    tables = soup.select("table.wikitable")
    target = None
    for t in tables:
        if "Population" in t.get_text() and "World" in t.get_text():
            target = t
            break
    if not target:
        if tables:
            target = tables[0]
        else:
            print("e: cannot find wikitable")
            sys.exit(1)

    #remove <sup>[4]</sup>
    for sup in target.find_all('sup'):
        sup.decompose()

    rows = []
    for tr in target.find_all("tr")[1:]:
        cols = [td.get_text(separator=" ", strip=True) for td in tr.find_all(["th", "td"])]
        if not cols:
            continue
        while len(cols) < 6:
            cols.append("")
        rows.append(cols[:6])
        if len(rows) >= max(min_rows, 200):
            break

    df = pd.DataFrame(rows, columns=["location", "population", "percent_world", "date", "source_and_notes", "extra"])
    return df

def clean_df(df):
    #op1 = rename
    df = df.rename(columns={
        "location": "country",
        "population": "population_raw",
        "percent_world": "percent_world_raw",
        "date": "date_raw",
        "source_and_notes": "source_raw",
        "extra": "extra"
    })

    #op2 = strip
    for c in ["country", "population_raw", "percent_world_raw", "date_raw", "source_raw"]:
        df[c] = df[c].astype(str).str.strip()

    #op3 = lowercase country
    df["country"] = df["country"].str.lower()

    #op4 = population -> int
    df["population"] = (
        df["population_raw"]
        .str.replace(r"\[.*?\]", "", regex=True)
        .str.replace(",", "", regex=False)
        .str.extract(r"(\d+)", expand=False)
        .astype(pd.Int64Dtype())
    )

    #op5 = percent -> float
    df["percent_world"] = (
        df["percent_world_raw"]
        .str.replace("%", "", regex=False)
        .str.extract(r"([\d\.]+)", expand=False)
        .astype(float) / 100.0
    )

    #op6 = parse date
    df["date_parsed"] = pd.to_datetime(df["date_raw"], errors="coerce").dt.date

    #op7 dropna
    df = df.dropna(subset=["population"])
    df = df[df["population"] > 0]

    out = df.reset_index(drop=True)[
        ["country", "population", "percent_world", "date_parsed", "source_raw", "population_raw", "percent_world_raw", "date_raw"]
    ]
    out = out.rename(columns={"date_parsed": "date"})
    print("data cleaned. sample:")
    print(out.head().to_string(index=False))
    return out

def build_final_table(cleaned_df):
    #op8 = extract year
    def year_from_date(d):
        if pd.isna(d):
            return datetime.now().year
        if isinstance(d, str):
            parsed = pd.to_datetime(d, errors="coerce")
            return parsed.year if not pd.isna(parsed) else datetime.now().year
        try:
            return d.year
        except Exception:
            return datetime.now().year

    df = cleaned_df.copy()
    df["year"] = df["date"].apply(year_from_date)
    df = df.reset_index(drop=True)
    df["rank"] = (df.index).astype(int)

    final_cleaned = df[["rank", "country", "population", "percent_world", "year"]].copy()

    #ensure types
    final_cleaned["population"] = final_cleaned["population"].astype(pd.Int64Dtype())
    final_cleaned["percent_world"] = final_cleaned["percent_world"].astype(float)
    final_cleaned["rank"] = final_cleaned["rank"].astype(int)
    final_cleaned["year"] = final_cleaned["year"].astype(int)

    return final_cleaned

def produce_to_kafka_from_final(final_df, topic, bootstrap_servers):
    producer = KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        retries=5
    )
    print(f"attempting to send {len(final_df)} messages to kafka topic: {topic}")
    success = 0
    for _, row in final_df.iterrows():
        msg = {
            "rank": int(row["rank"]),
            "country": row["country"],
            "population": int(row["population"]) if pd.notna(row["population"]) else None,
            "percent_world": float(row["percent_world"]) if pd.notna(row["percent_world"]) else None,
            "year": int(row["year"]) if pd.notna(row["year"]) else None,
        }
        try:
            producer.send(topic, msg)
            success += 1
        except Exception as e:
            print("w: failed to send", row["country"], ":", e)
    producer.flush()
    print(f"sent {success} messages to {topic}")


def main():
    print("fetching", url)
    html = fetch_html(url)

    raw_df = parse_table(html, min_rows=20)
    print(f"extracted raw rows: {len(raw_df)}")

    cleaned = clean_df(raw_df)
    print(f"cleaned dataset contains rows: {len(cleaned)}")

    final_df = build_final_table(cleaned)
    print("final preview:")
    print(final_df.head().to_string(index=False))


    final_df.to_csv("cleaned_data.csv", index=False)
    final_df.to_json("cleaned_data.json", orient="records", indent=4)
    print("Saved cleaned_data.json and cleaned_data.csv successfully.")

    try:
        produce_to_kafka_from_final(final_df, kafka_topic, kafka_bootstrap)
    except Exception as e:
        print("w: kafka produce failed:", e)
        print("messages were NOT produced. to skip kafka, comment out the produce call.")
    print("done.")

if __name__ == "__main__":
    main()
