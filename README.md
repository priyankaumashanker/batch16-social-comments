# Batch 16 - Python Task 9: Social Sentiment Ingestion

Collects 50-100 YouTube comments (Track A), cleans the text, quarantines bad rows,
loads `stg_social_comments` in PostgreSQL and logs a reconciliation audit.

## Setup

1. Get an API key: Google Cloud Console -> create a project -> enable
   **YouTube Data API v3** -> Credentials -> Create API key.
2. Install the packages:

       python -m venv venv
       venv\Scripts\activate          (Mac/Linux: source venv/bin/activate)
       pip install -r requirements.txt

3. Copy the settings file and edit the copy:

       copy config\settings.example.ini config\settings.ini
       (Mac/Linux: cp config/settings.example.ini config/settings.ini)

   Fill in the database password, the API key and `target_id`
   (the part after `v=` in the video link).

4. Make sure PostgreSQL is running and the database `pharma_ops_db` exists.

## Run

    python src/ingest_social_comments.py

## Verify

    SELECT * FROM stg_social_comments LIMIT 5;
    SELECT COUNT(*), SUM(keyword_flag::int) FROM stg_social_comments;

## Notes

- Only top-level comments are fetched (no replies).
- Running again replaces the rows for the same video, so nothing is duplicated.
- Keyword matching is a substring search, so `bad` also matches `badge`.

## Git

    git init
    git add README.md .gitignore
    git commit -m "Initial commit"
    git branch -M main
    git remote add origin <YOUR_REPO_URL>
    git push -u origin main

    git checkout -b feature/social-comments-ingestion
    git add .
    git status        (settings.ini, .csv, .json and .log must NOT be listed)
    git commit -m "Add social comments ingestion pipeline"
    git push -u origin feature/social-comments-ingestion

Then open a Pull Request from the feature branch into `main` on GitHub.
If your repository already has a `main` branch, clone it first and copy these files in.
