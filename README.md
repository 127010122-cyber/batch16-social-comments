
# Batch 16 - Social Sentiment Ingestion

## Project Overview
This project extracts YouTube comments using the YouTube Data API v3, cleans and preprocesses comment text, identifies keyword matches, quarantines invalid comments, and stores valid records in PostgreSQL.

## Technology Stack
- Python
- YouTube Data API v3
- PostgreSQL
- SQLAlchemy
- Pandas
- BeautifulSoup

## Project Structure
- config/ - Configuration files
- output/ - Raw JSON and quarantined CSV files
- sql/ - Database table creation script
- logs/ - Execution logs
- src/ - Python source code

## Configuration
Update config/settings.ini with your PostgreSQL credentials, YouTube API key, and target video ID.

## Execution
Run the ingestion script using:

python src/ingest_social_comments.py

## Output
- Raw YouTube comments in JSON format
- Quarantined comments in CSV format
- Valid cleaned comments in PostgreSQL
- Execution details in the log file
