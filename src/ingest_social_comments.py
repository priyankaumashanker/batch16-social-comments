##################################################################################
#Script Name   : ingest_social_comments.py
#Objective     : Collect 50-100 public YouTube comments, clean the text,
#               quarantine invalid rows, load the valid rows into the
#                PostgreSQL table stg_social_comments and reconcile the counts.
#Created By    : Priyanka U
#Created Date  : 28.12.2026
#Modified By   : -
#Modified Date : -
#Comments      : Input files   : config/settings.ini (database, paths, video ID,
#                                API key, keywords)
#                                sql/create_social_comments_table.sql
#                Input data    : comments of the video given in target_id
#                Execution run : from the project folder,
#                                python src/ingest_social_comments.py
#                
##################################################################################

#PSEUDO CODE
#   1. Read settings.ini and set up logging.
#    2. Connect to PostgreSQL and create the table if it is missing.
#    3. Fetch comments from YouTube page by page and save the raw JSON.
#    4. Clean the text, author names and dates.
#    5. Remove duplicate comments.
#    6. Move empty or too short comments to the quarantine CSV.
#    7. Add char_count, word_count and keyword_flag.
#    8. Load the valid rows into the table in one transaction.
#   9. Check that fetched = loaded + quarantined + duplicates.

# ============================================================
# PART 0: IMPORTS AND CONSTANTS
# ============================================================
import configparser
import html
import json
import logging
import random
import re
import time
from datetime import datetime
from pathlib import Path

import pandas as pd
from googleapiclient.discovery import build
from googleapiclient.errors import HttpError
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL

SCRIPT_NAME = "ingest_social_comments.py"
# The script is inside src/, so the project folder is one level above it
BASE_DIR = Path(__file__).resolve().parent.parent
CONFIG_FILE = BASE_DIR / "config" / "settings.ini"
PAGE_SIZE = 25  # comments requested per API call

logger = logging.getLogger("social_ingestion")


# ============================================================
# PART A: CONFIGURATION, LOGGING AND SETUP
# ============================================================
def load_config():
    """Read every setting from config/settings.ini."""
    parser = configparser.ConfigParser(interpolation=None)  # allows % in passwords
    if not parser.read(CONFIG_FILE, encoding="utf-8"):
        raise FileNotFoundError(f"Config file not found: {CONFIG_FILE}")

    # Pick each section of the settings file
    paths = parser["paths"]
    extraction = parser["extraction"]
    preprocessing = parser["preprocessing"]

    # max_records is always kept between 50 and 100
    max_records = max(50, min(100, extraction.getint("max_records")))

    # Return all settings together as one dictionary
    return {
        "database": dict(parser["database"]),
        "raw_json_file": BASE_DIR / paths["raw_json_file"],
        "quarantine_csv": BASE_DIR / paths["quarantine_csv"],
        "sql_init_file": BASE_DIR / paths["sql_init_file"],
        "log_file": BASE_DIR / paths["log_file"],
        "source_platform": extraction["source_platform"],
        "target_id": extraction["target_id"],
        "max_records": max_records,
        "min_delay": extraction.getfloat("min_delay_sec"),
        "max_delay": extraction.getfloat("max_delay_sec"),
        "api_key": extraction["youtube_api_key"],
        "min_word_count": preprocessing.getint("min_word_count"),
        "keywords": [k.strip() for k in preprocessing["flag_keywords"].split(",") if k.strip()],
    }


def setup_logging(config):
    """Create the folders and send log messages to both console and file."""
    for key in ("log_file", "raw_json_file", "quarantine_csv"):
        config[key].parent.mkdir(parents=True, exist_ok=True)

    # Every log line shows: time | level | message
    formatter = logging.Formatter("%(asctime)s | %(levelname)s | %(message)s")
    logger.setLevel(logging.INFO)
    for handler in (logging.StreamHandler(),
                    logging.FileHandler(config["log_file"], encoding="utf-8")):
        handler.setFormatter(formatter)
        logger.addHandler(handler)


def log_script_status(status):
    """Write 'script name started/completed/failed at timestamp'."""
    timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    logger.info("%s %s at %s", SCRIPT_NAME, status, timestamp)


def run_step(number, description, function, *args):
    """Run one step and log when it starts and when it completes."""
    logger.info("Step %s: %s started", number, description)
    try:
        result = function(*args)
    except Exception:
        logger.error("Step %s: %s failed", number, description)
        raise
    logger.info("Step %s: %s successfully completed", number, description)
    return result


def check_settings(config):
    """Stop early if placeholders are still present in settings.ini."""
    values = {"password": config["database"]["password"],
              "youtube_api_key": config["api_key"],
              "target_id": config["target_id"]}
    for name, value in values.items():
        if not value or value.startswith("REPLACE_"):
            raise ValueError(f"Please fill in '{name}' in config/settings.ini")


def connect_database(config):
    """Connect to PostgreSQL and test the connection."""
    db = config["database"]
    url = URL.create(
        "postgresql+psycopg2",
        username=db["user"],
        password=db["password"],
        host=db["host"],
        port=int(db["port"]),
        database=db["dbname"],
    )
    engine = create_engine(url)
    with engine.connect() as conn:
        conn.execute(text("SELECT 1"))
    return engine


def create_table(engine, config):
    """Run the CREATE TABLE script (safe to run again)."""
    schema_sql = config["sql_init_file"].read_text(encoding="utf-8")
    with engine.begin() as conn:
        conn.execute(text(schema_sql))


# ============================================================
# PART B: EXTRACTION (TRACK A - YOUTUBE API)
# ============================================================
def create_youtube_client(config):
    """Create the YouTube API client using the API key."""
    return build("youtube", "v3", developerKey=config["api_key"], cache_discovery=False)


def extract_comments(youtube, config):
    """Fetch top-level comments page by page until max_records is reached."""
    items, raw_pages = [], []
    page_token = None

    # Keep requesting pages until we have enough comments
    while len(items) < config["max_records"]:
        request = youtube.commentThreads().list(
            part="snippet",
            videoId=config["target_id"],
            maxResults=min(PAGE_SIZE, config["max_records"] - len(items)),
            pageToken=page_token,
        )
        response = request.execute()
        raw_pages.append(response)
        items.extend(response.get("items", []))
        logger.info("API request %s done. Records so far: %s", len(raw_pages), len(items))

        # The token tells the API which page to send next
        page_token = response.get("nextPageToken")
        if not page_token:
            break  # no more comments on this video
        if len(items) < config["max_records"]:
            # Random pause between requests to respect API limits
            time.sleep(random.uniform(config["min_delay"], config["max_delay"]))

    logger.info("Fetched %s raw records across %s network requests", len(items), len(raw_pages))
    return items, raw_pages


def save_raw_json(raw_pages, config):
    """Keep an untouched copy of what the API returned."""
    with open(config["raw_json_file"], "w", encoding="utf-8") as file:
        json.dump(raw_pages, file, ensure_ascii=False, indent=2)


def to_dataframe(items, config):
    """Turn the nested JSON into a flat table."""
    # Pick only the fields we need from each comment
    rows = []
    for item in items:
        comment = item["snippet"]["topLevelComment"]
        snippet = comment["snippet"]
        rows.append({
            "comment_id": comment["id"],
            "source_platform": config["source_platform"],
            "source_target_id": config["target_id"],
            "author_name": snippet.get("authorDisplayName"),
            "rating": None,  # YouTube comments have no star rating
            "comment_date": snippet.get("publishedAt"),
            "raw_text": snippet.get("textDisplay", ""),
        })
    columns = ["comment_id", "source_platform", "source_target_id",
               "author_name", "rating", "comment_date", "raw_text"]
    return pd.DataFrame(rows, columns=columns)


# ============================================================
# PART C: CLEANSING, DEDUPLICATION AND QUARANTINE
# ============================================================
def clean_text(series):
    """Remove HTML, URLs, control characters and extra spaces."""
    html_tag = r"</?[a-zA-Z][^>]*>"
    return (
        series.fillna("")
        .str.replace(html_tag, " ", regex=True)
        .map(html.unescape)                      # &amp; -> &, &#39; -> '
        .str.replace(html_tag, " ", regex=True)  # tags that were escaped
        .str.replace(r"https?://\S+|www\.\S+", " ", regex=True)
        .str.replace(r"[\x00-\x08\x0b-\x1f\x7f-\x9f]", " ", regex=True)
        .str.replace(r"\s+", " ", regex=True)
        .str.strip()
    )


def clean_comment_text(df):
    """Add the cleaned_text column."""
    # Work on a copy so the original data is not changed
    df = df.copy()
    df["cleaned_text"] = clean_text(df["raw_text"])
    return df


def clean_author_names(df):
    """Trim spaces and replace empty names with ANONYMOUS."""
    df = df.copy()
    df["author_name"] = (df["author_name"].fillna("").str.strip()
                         .replace("", "ANONYMOUS").str.slice(0, 150))
    return df


def standardize_dates_and_ratings(df):
    """Make dates YYYY-MM-DD and keep missing ratings as NULL."""
    df = df.copy()
    # Convert every date to YYYY-MM-DD; bad dates become empty
    dates = pd.to_datetime(df["comment_date"], format="mixed", errors="coerce", utc=True)
    df["comment_date"] = dates.dt.date.astype(object).where(dates.notna(), None)
    df["rating"] = pd.to_numeric(df["rating"], errors="coerce")
    return df


def remove_duplicates(df):
    """Keep the first copy of each comment_id and count the rest."""
    unique = df.drop_duplicates(subset="comment_id", keep="first").copy()
    duplicate_count = len(df) - len(unique)
    logger.info("Duplicates dropped: %s", duplicate_count)
    return unique, duplicate_count


def quarantine(df, config):
    """Split invalid rows into a CSV file with the reason for rejection."""
    # Count the words, then mark each bad row with a reason
    words = df["cleaned_text"].str.split().str.len()
    reason = pd.Series("", index=df.index, dtype=object)
    reason[words < config["min_word_count"]] = "TOO_SHORT_SPAM"
    reason[df["cleaned_text"] == ""] = "EMPTY_TEXT"  # takes priority

    # Separate the rejected rows from the valid rows
    rejected = df[reason != ""].assign(rejection_reason=reason[reason != ""])
    valid = df[reason == ""].copy()

    columns = ["comment_id", "source_platform", "author_name", "raw_text", "rejection_reason"]
    rejected[columns].to_csv(config["quarantine_csv"], index=False, encoding="utf-8")
    logger.info("Records routed to quarantine: %s", len(rejected))
    return valid, len(rejected)


# ============================================================
# PART D: FEATURES, LOAD AND RECONCILIATION
# ============================================================
def add_features(df, config):
    """Create char_count, word_count and keyword_flag."""
    df = df.copy()
    df["char_count"] = df["cleaned_text"].str.len().astype(int)
    df["word_count"] = df["cleaned_text"].str.split().str.len().astype(int)
    if config["keywords"]:
        # Join the keywords into one search pattern, e.g. great|love|bad
        pattern = "|".join(re.escape(word) for word in config["keywords"])
        df["keyword_flag"] = df["cleaned_text"].str.contains(pattern, case=False, regex=True).astype(bool)
    else:
        df["keyword_flag"] = False
    return df


def load_to_database(df, engine, config):
    """Delete the old rows for this video and insert the new ones in ONE transaction."""
    columns = ["comment_id", "source_platform", "source_target_id", "author_name",
               "rating", "comment_date", "cleaned_text", "char_count",
               "word_count", "keyword_flag"]
    with engine.begin() as conn:  # commits on success, rolls back on error
        conn.execute(
            text("DELETE FROM stg_social_comments "
                 "WHERE source_platform = :platform AND source_target_id = :target"),
            {"platform": config["source_platform"], "target": config["target_id"]},
        )
        # Insert the new rows
        df[columns].to_sql("stg_social_comments", conn, if_exists="append", index=False)
    logger.info("Loaded %s cleansed records into stg_social_comments", len(df))
    return len(df)


def reconcile(fetched, loaded, quarantined, duplicates):
    """Check that no record was lost on the way."""
    # Every fetched record must be in exactly one of the three groups
    balanced = fetched == loaded + quarantined + duplicates
    logger.info(
        "Audit Reconciliation: Fetched (%s) == Loaded (%s) + Quarantined (%s) "
        "+ Duplicates (%s). Status: %s",
        fetched, loaded, quarantined, duplicates,
        "BALANCED" if balanced else "UNBALANCED",
    )
    if not balanced:
        raise ValueError("Reconciliation failed: record counts do not match")


# ============================================================
# MAIN PROGRAM
# ============================================================
def main():
    # Read settings first, because logging needs the log file path
    config = load_config()
    setup_logging(config)
    log_script_status("started")
    # Steps 1 and 2 have already run, so their messages are written now
    logger.info("Step 1: Read configuration file successfully completed")
    logger.info("Step 2: Set up folders and logging successfully completed")

    # Run the steps in order; any error is logged and stops the script
    try:
        run_step(3, "Check settings", check_settings, config)
        engine = run_step(4, "Database connection", connect_database, config)
        run_step(5, "Staging table creation", create_table, engine, config)

        logger.info("Target: %s | Target ID: %s | Max cap: %s",
                    config["source_platform"], config["target_id"], config["max_records"])
        youtube = run_step(6, "YouTube API client creation", create_youtube_client, config)
        items, raw_pages = run_step(7, "Comment extraction", extract_comments, youtube, config)
        if not items:
            raise ValueError("No comments returned. Try a different video ID.")
        if len(items) < 50:
            logger.warning("Only %s comments available (task expects 50-100)", len(items))

        run_step(8, "Raw JSON snapshot", save_raw_json, raw_pages, config)
        df = run_step(9, "DataFrame creation", to_dataframe, items, config)
        df = run_step(10, "Comment text cleansing", clean_comment_text, df)
        df = run_step(11, "Author name cleansing", clean_author_names, df)
        df = run_step(12, "Date and rating standardization", standardize_dates_and_ratings, df)
        df, duplicates = run_step(13, "Deduplication", remove_duplicates, df)
        df, quarantined = run_step(14, "Quality check and quarantine", quarantine, df, config)
        df = run_step(15, "Feature engineering", add_features, df, config)
        loaded = run_step(16, "Database load", load_to_database, df, engine, config)
        run_step(17, "Reconciliation audit", reconcile,
                 len(items), loaded, quarantined, duplicates)

    except HttpError as error:
        # The full error text contains the API key, so log only status and reason
        logger.error("YouTube API error %s: %s", error.resp.status, error.reason)
        log_script_status("failed")
        raise SystemExit(1)
    except Exception:
        logger.exception("Error details")
        log_script_status("failed")
        raise SystemExit(1)

    log_script_status("completed")


if __name__ == "__main__":
    main()
