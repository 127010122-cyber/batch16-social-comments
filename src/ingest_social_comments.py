
# =====================================================================
# BATCH 16 - TASK 9
# SOCIAL SENTIMENT INGESTION & TEXT PREPROCESSING
# =====================================================================

# ---------------------------------------------------------------------
# 1. OBJECTIVE
# ---------------------------------------------------------------------
#
# To extract comments from YouTube using YouTube Data API v3,
# store the original data in JSON format, clean and preprocess
# comment text, validate records, quarantine invalid comments,
# calculate text metrics, identify keywords and load valid
# comments into PostgreSQL.
#
# The pipeline also maintains execution logs and performs
# reconciliation to account for fetched, loaded, quarantined
# and duplicate records.
#
#
# ---------------------------------------------------------------------
# 2. FLOWER BOX DIAGRAM
# ---------------------------------------------------------------------
#
# +--------------------------------------------------------------+
# |                 BATCH 16 - TASK 9                            |
# |              SOCIAL SENTIMENT INGESTION                      |
# +--------------------------------------------------------------+
# |                                                              |
# |  INPUT                                                       |
# |    - YouTube Data API                                        |
# |    - settings.ini                                            |
# |                                                              |
# |                         |                                    |
# |                         v                                    |
# |  1. EXTRACT YOUTUBE COMMENTS                                 |
# |    - Connect to YouTube API                                  |
# |    - Fetch comments                                          |
# |    - Handle pagination                                       |
# |                                                              |
# |                         |                                    |
# |                         v                                    |
# |  2. RAW DATA STORAGE                                         |
# |    - Save original comments                                  |
# |    - Store in raw_comments.json                              |
# |                                                              |
# |                         |                                    |
# |                         v                                    |
# |  3. TEXT PREPROCESSING                                       |
# |    - Remove HTML tags                                        |
# |    - Remove URLs                                             |
# |    - Remove unwanted characters                              |
# |    - Normalize whitespace                                    |
# |                                                              |
# |                         |                                    |
# |                         v                                    |
# |  4. DATA VALIDATION                                          |
# |    - Handle missing authors                                  |
# |    - Remove duplicate comments                               |
# |    - Check minimum word count                                |
# |                                                              |
# |                 +-----------+-----------+                    |
# |                 |                       |                    |
# |                 v                       v                    |
# |          VALID COMMENTS          QUARANTINED COMMENTS        |
# |                 |                       |                    |
# |                 |                       v                    |
# |                 |              quarantined_comments.csv     |
# |                 |                                            |
# |                 v                                            |
# |  5. DATA ENRICHMENT                                          |
# |    - Calculate character count                               |
# |    - Calculate word count                                    |
# |    - Identify configured keywords                            |
# |                                                              |
# |                         |                                    |
# |                         v                                    |
# |  6. POSTGRESQL DATABASE                                      |
# |    - Load valid comments                                     |
# |    - Store in stg_social_comments                            |
# |                                                              |
# |                         |                                    |
# |                         v                                    |
# |  7. LOGGING & RECONCILIATION                                 |
# |    - Record execution details                                |
# |    - Compare fetched, loaded, quarantined and duplicates     |
# |                                                              |
# +--------------------------------------------------------------+
# |                          END                                 |
# +--------------------------------------------------------------+
#
#
# ---------------------------------------------------------------------
# 3. PSEUDOCODE
# ---------------------------------------------------------------------
#
# START
#
# 1. Import all required Python libraries.
#
# 2. Read database, YouTube API and preprocessing
#    settings from settings.ini.
#
# 3. Connect to YouTube Data API.
#
# 4. Fetch comments from the selected YouTube video.
#    Repeat using nextPageToken until the record limit
#    is reached or no more pages are available.
#
# 5. Save the original comments in raw_comments.json.
#
# 6. For every comment:
#       a. Extract comment ID.
#       b. Extract author name.
#       c. Extract comment text.
#       d. Extract published date.
#       e. Remove HTML tags.
#       f. Remove URLs.
#       g. Remove unwanted characters.
#       h. Normalize whitespace.
#       i. Replace missing author with ANONYMOUS.
#
# 7. Remove duplicate comment IDs.
#
# 8. Validate each comment:
#       IF comment text is empty:
#           Move it to quarantine.
#
#       ELSE IF word count is below minimum:
#           Move it to quarantine.
#
#       ELSE:
#           Keep it as a valid comment.
#
# 9. For every valid comment:
#       a. Calculate character count.
#       b. Calculate word count.
#       c. Identify configured keywords.
#       d. Keep rating as NULL when unavailable.
#
# 10. Save quarantined comments in CSV.
#
# 11. Connect to PostgreSQL database.
#
# 12. Create the required table if it does not exist.
#
# 13. Load valid comments into stg_social_comments.
#
# 14. Avoid duplicate database records using
#     an idempotent loading operation.
#
# 15. Generate execution logs.
#
# 16. Reconcile fetched, loaded, quarantined
#     and duplicate records.
#
# END
#
#
# =====================================================================
# 4. PYTHON SOURCE CODE
# =====================================================================


# ---------------------------------------------------------------------
# STEP 1: IMPORT REQUIRED LIBRARIES
# ---------------------------------------------------------------------

import os
import json
import time
import random
import logging
import re
import configparser
import html

import pandas as pd
from bs4 import BeautifulSoup
from googleapiclient.discovery import build
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL


# ---------------------------------------------------------------------
# STEP 2: READ CONFIGURATION
# ---------------------------------------------------------------------

config = configparser.ConfigParser()

config.read("config/settings.ini")

if not config.sections():
    raise FileNotFoundError("config/settings.ini not found.")

# Database configuration

DB_HOST = config["database"]["host"]
DB_PORT = config.getint("database", "port")
DB_NAME = config["database"]["dbname"]
DB_USER = config["database"]["user"]
DB_PASSWORD = config["database"]["password"]

# File paths

RAW_JSON_FILE = config["paths"]["raw_json_file"]
QUARANTINE_CSV = config["paths"]["quarantine_csv"]
SQL_INIT_FILE = config["paths"]["sql_init_file"]
LOG_FILE = config["paths"]["log_file"]

# YouTube configuration

SOURCE_PLATFORM = config["extraction"]["source_platform"]
TARGET_ID = config["extraction"]["target_id"]
MAX_RECORDS = config.getint("extraction", "max_records")
MIN_DELAY = config.getfloat("extraction", "min_delay_sec")
MAX_DELAY = config.getfloat("extraction", "max_delay_sec")
YOUTUBE_API_KEY = config["extraction"]["youtube_api_key"]

# Preprocessing configuration

MIN_WORD_COUNT = config.getint("preprocessing", "min_word_count")

KEYWORDS = [
    word.strip().lower()
    for word in config["preprocessing"]["flag_keywords"].split(",")
    if word.strip()
]


# ---------------------------------------------------------------------
# STEP 3: CREATE OUTPUT FOLDERS AND CONFIGURE LOGGING
# ---------------------------------------------------------------------

for file_path in [RAW_JSON_FILE, QUARANTINE_CSV, LOG_FILE]:

    folder = os.path.dirname(file_path)

    if folder:
        os.makedirs(folder, exist_ok=True)

logging.basicConfig(
    filename=LOG_FILE,
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
    force=True
)

logging.info("Social sentiment ingestion started.")


# ---------------------------------------------------------------------
# STEP 4: CONNECT TO YOUTUBE DATA API
# ---------------------------------------------------------------------

def connect_youtube():

    youtube = build(
        "youtube",
        "v3",
        developerKey=YOUTUBE_API_KEY,
        cache_discovery=False
    )

    logging.info("Connected to YouTube Data API.")

    return youtube


# ---------------------------------------------------------------------
# STEP 5: EXTRACT YOUTUBE COMMENTS WITH PAGINATION
# ---------------------------------------------------------------------

def fetch_comments(youtube):

    comments = []
    next_page_token = None

    while len(comments) < MAX_RECORDS:

        remaining = MAX_RECORDS - len(comments)

        response = youtube.commentThreads().list(
            part="snippet",
            videoId=TARGET_ID,
            maxResults=min(100, remaining),
            pageToken=next_page_token,
            textFormat="plainText"
        ).execute()

        for item in response.get("items", []):

            snippet = item["snippet"]["topLevelComment"]
            comment_data = snippet["snippet"]

            comments.append({
                "comment_id": snippet["id"],
                "source_platform": SOURCE_PLATFORM,
                "source_target_id": TARGET_ID,
                "author_name": comment_data.get("authorDisplayName"),
                "rating": None,
                "comment_date": comment_data.get("publishedAt"),
                "original_text": (
                    comment_data.get("textDisplay")
                    or comment_data.get("textOriginal")
                    or ""
                )
            })

            if len(comments) >= MAX_RECORDS:
                break

        next_page_token = response.get("nextPageToken")

        if not next_page_token:
            break

        time.sleep(random.uniform(MIN_DELAY, MAX_DELAY))

    logging.info("Comments fetched: %s", len(comments))

    return comments


# ---------------------------------------------------------------------
# STEP 6: SAVE RAW COMMENTS AS JSON
# ---------------------------------------------------------------------

def save_raw_comments(comments):

    with open(RAW_JSON_FILE, "w", encoding="utf-8") as file:

        json.dump(
            comments,
            file,
            indent=4,
            ensure_ascii=False
        )

    logging.info("Raw comments saved to JSON.")


# ---------------------------------------------------------------------
# STEP 7: CLEAN COMMENT TEXT
# ---------------------------------------------------------------------

def clean_text(comment_text):

    comment_text = html.unescape(str(comment_text))

    # Remove HTML tags

    comment_text = BeautifulSoup(
        comment_text,
        "html.parser"
    ).get_text(separator=" ")

    # Remove URLs

    comment_text = re.sub(
        r"https?://\S+|www\.\S+",
        "",
        comment_text
    )

    # Remove unwanted control characters

    comment_text = re.sub(
        r"[\x00-\x08\x0b\x0c\x0e-\x1f\x7f]",
        "",
        comment_text
    )

    # Normalize whitespace

    comment_text = re.sub(
        r"\s+",
        " ",
        comment_text
    )

    return comment_text.strip()


# ---------------------------------------------------------------------
# STEP 8: PREPROCESS AND VALIDATE COMMENTS
# ---------------------------------------------------------------------

def preprocess_comments(raw_comments):

    valid_comments = []
    quarantined_comments = []

    seen_ids = set()
    duplicate_count = 0

    for comment in raw_comments:

        comment_id = comment["comment_id"]

        # Check duplicate comment IDs

        if comment_id in seen_ids:

            duplicate_count += 1
            continue

        seen_ids.add(comment_id)

        # Handle missing author names

        author = comment.get("author_name") or "ANONYMOUS"

        # Clean comment text

        cleaned = clean_text(
            comment.get("original_text", "")
        )

        words = cleaned.split()
        word_count = len(words)

        # Validate empty comments

        if not cleaned:

            reason = "EMPTY_TEXT"

        # Validate minimum word count

        elif word_count < MIN_WORD_COUNT:

            reason = "TOO_SHORT_SPAM"

        else:

            reason = None

        # Move rejected records to quarantine

        if reason:

            quarantined_comments.append({
                "comment_id": comment_id,
                "author_name": author,
                "original_text": comment.get("original_text", ""),
                "cleaned_text": cleaned,
                "word_count": word_count,
                "rejection_reason": reason
            })

            continue

        # Identify configured keywords

        keyword_flag = any(
            keyword in cleaned.lower()
            for keyword in KEYWORDS
        )

        # Convert date into PostgreSQL-compatible timestamp

        comment_date = pd.to_datetime(
            comment.get("comment_date"),
            utc=True,
            errors="coerce"
        )

        if pd.isna(comment_date):

            comment_date = None

        else:

            comment_date = comment_date.to_pydatetime().replace(
                tzinfo=None
            )

        # Prepare valid comment record

        valid_comments.append({
            "comment_id": comment_id,
            "source_platform": comment["source_platform"],
            "source_target_id": comment["source_target_id"],
            "author_name": author,
            "rating": None,
            "comment_date": comment_date,
            "cleaned_text": cleaned,
            "char_count": len(cleaned),
            "word_count": word_count,
            "keyword_flag": keyword_flag
        })

    logging.info("Duplicate comments: %s", duplicate_count)
    logging.info("Valid comments: %s", len(valid_comments))
    logging.info("Quarantined comments: %s", len(quarantined_comments))

    return (
        valid_comments,
        quarantined_comments,
        duplicate_count
    )


# ---------------------------------------------------------------------
# STEP 9: SAVE QUARANTINED COMMENTS AS CSV
# ---------------------------------------------------------------------

def save_quarantine(quarantined_comments):

    columns = [
        "comment_id",
        "author_name",
        "original_text",
        "cleaned_text",
        "word_count",
        "rejection_reason"
    ]

    df = pd.DataFrame(
        quarantined_comments,
        columns=columns
    )

    df.to_csv(
        QUARANTINE_CSV,
        index=False,
        encoding="utf-8"
    )

    logging.info("Quarantined comments saved to CSV.")


# ---------------------------------------------------------------------
# STEP 10: CONNECT TO POSTGRESQL DATABASE
# ---------------------------------------------------------------------

def connect_database():

    database_url = URL.create(
        drivername="postgresql+psycopg2",
        username=DB_USER,
        password=DB_PASSWORD,
        host=DB_HOST,
        port=DB_PORT,
        database=DB_NAME
    )

    engine = create_engine(database_url)

    logging.info("PostgreSQL connection created.")

    return engine


# ---------------------------------------------------------------------
# STEP 11: CREATE DATABASE TABLE
# ---------------------------------------------------------------------

def create_table(engine):

    with open(SQL_INIT_FILE, "r", encoding="utf-8") as file:

        sql_query = file.read()

    with engine.begin() as connection:

        connection.execute(text(sql_query))

    logging.info("PostgreSQL table checked/created.")


# ---------------------------------------------------------------------
# STEP 12: LOAD VALID COMMENTS INTO POSTGRESQL
# ---------------------------------------------------------------------

def load_comments(engine, valid_comments):

    if not valid_comments:

        logging.info("No valid comments available for loading.")

        return 0

    insert_query = text("""
        INSERT INTO stg_social_comments (
            comment_id,
            source_platform,
            source_target_id,
            author_name,
            rating,
            comment_date,
            cleaned_text,
            char_count,
            word_count,
            keyword_flag
        )
        VALUES (
            :comment_id,
            :source_platform,
            :source_target_id,
            :author_name,
            :rating,
            :comment_date,
            :cleaned_text,
            :char_count,
            :word_count,
            :keyword_flag
        )
        ON CONFLICT (comment_id)
        DO UPDATE SET
            source_platform = EXCLUDED.source_platform,
            source_target_id = EXCLUDED.source_target_id,
            author_name = EXCLUDED.author_name,
            rating = EXCLUDED.rating,
            comment_date = EXCLUDED.comment_date,
            cleaned_text = EXCLUDED.cleaned_text,
            char_count = EXCLUDED.char_count,
            word_count = EXCLUDED.word_count,
            keyword_flag = EXCLUDED.keyword_flag,
            loaded_at = CURRENT_TIMESTAMP
    """)

    with engine.begin() as connection:

        connection.execute(
            insert_query,
            valid_comments
        )

    logging.info(
        "Valid comments successfully loaded or updated: %s",
        len(valid_comments)
    )

    return len(valid_comments)


# ---------------------------------------------------------------------
# STEP 13: RECONCILIATION
# ---------------------------------------------------------------------

def reconcile(fetched, loaded, quarantined, duplicates):

    accounted = loaded + quarantined + duplicates

    logging.info("========== RECONCILIATION ==========")
    logging.info("Fetched comments: %s", fetched)
    logging.info("Loaded or updated comments: %s", loaded)
    logging.info("Quarantined comments: %s", quarantined)
    logging.info("Duplicate comments: %s", duplicates)
    logging.info("Total accounted comments: %s", accounted)

    if fetched == accounted:

        logging.info("RECONCILIATION SUCCESSFUL.")

        print("Reconciliation: SUCCESS")

    else:

        logging.warning("RECONCILIATION MISMATCH.")

        print("Reconciliation: MISMATCH")


# ---------------------------------------------------------------------
# STEP 14: MAIN EXECUTION
# ---------------------------------------------------------------------

def main():

    print("Social Sentiment Ingestion Started")

    # Connect to YouTube

    youtube = connect_youtube()

    # Fetch comments

    raw_comments = fetch_comments(youtube)

    # Save original comments

    save_raw_comments(raw_comments)

    # Preprocess and validate comments

    (
        valid_comments,
        quarantined_comments,
        duplicate_count
    ) = preprocess_comments(raw_comments)

    # Save rejected comments

    save_quarantine(quarantined_comments)

    # Connect to PostgreSQL

    engine = connect_database()

    try:

        # Create table

        create_table(engine)

        # Load valid comments

        loaded_count = load_comments(
            engine,
            valid_comments
        )

        # Reconcile records

        reconcile(
            fetched=len(raw_comments),
            loaded=loaded_count,
            quarantined=len(quarantined_comments),
            duplicates=duplicate_count
        )

    finally:

        engine.dispose()

    print("Social Sentiment Ingestion Completed")


# ---------------------------------------------------------------------
# STEP 15: PROGRAM ENTRY POINT
# ---------------------------------------------------------------------

if __name__ == "__main__":

    try:

        main()

    except Exception:

        logging.exception("Social ingestion pipeline failed.")

        print(
            "Pipeline failed. "
            "Check logs/social_ingestion.log"
        )
