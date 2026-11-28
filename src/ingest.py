import logging
import time
from datetime import datetime, timezone
from pathlib import Path

import duckdb
from google_play_scraper import Sort, reviews

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)
logger = logging.getLogger(__name__)

APPS = {
    "inpost": "pl.inpost.inmobile",
    "mbank": "pl.mbank",
    "zappka": "pl.zabka.apb2c",
}

DATA_PATH = Path("data/raw_reviews.parquet")
REVIEWS_PER_RUN = 200  # przy pierwszym uruchomieniu możesz zwiększyć np. do 1000


def fetch_app_reviews(app_name: str, app_id: str, count: int, retries: int = 3) -> list[tuple]:
    """Pobiera najnowsze recenzje z prostym mechanizmem retry."""
    for attempt in range(1, retries + 1):
        try:
            result, _ = reviews(
                app_id,
                lang="pl",
                country="pl",
                sort=Sort.NEWEST,
                count=count,
            )
            ingested_at = datetime.now(timezone.utc)
            rows = [
                (
                    r["reviewId"],
                    app_name,
                    app_id,
                    r.get("content") or "",
                    r.get("score"),
                    r.get("thumbsUpCount", 0),
                    r.get("reviewCreatedVersion"),
                    r.get("at"),
                    ingested_at,
                )
                for r in result
            ]
            logger.info("Pobrano %d recenzji dla %s", len(rows), app_name)
            return rows
        except Exception as exc:
            logger.warning(
                "Błąd pobierania dla %s (próba %d/%d): %s",
                app_name,
                attempt,
                retries,
                exc,
            )
            if attempt < retries:
                time.sleep(5 * attempt)
    logger.error("Nie udało się pobrać danych dla %s po %d próbach.", app_name, retries)
    return []


def run_ingestion() -> None:
    DATA_PATH.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(":memory:")

    con.execute("""
        CREATE TABLE raw_reviews (
            review_id VARCHAR PRIMARY KEY,
            app_name VARCHAR NOT NULL,
            app_id VARCHAR NOT NULL,
            content VARCHAR,
            score TINYINT,
            thumbs_up INTEGER,
            app_version VARCHAR,
            review_at TIMESTAMP,
            ingested_at TIMESTAMPTZ
        )
    """)

    # Załaduj dotychczasową historię, jeśli plik już istnieje
    if DATA_PATH.exists():
        con.execute(
            f"INSERT OR IGNORE INTO raw_reviews SELECT * FROM read_parquet('{DATA_PATH}')"
        )

    before_count = con.execute("SELECT COUNT(*) FROM raw_reviews").fetchone()[0]

    all_rows = []
    for app_name, app_id in APPS.items():
        all_rows.extend(fetch_app_reviews(app_name, app_id, REVIEWS_PER_RUN))
        time.sleep(2)  # grzeczna przerwa między zapytaniami

    if all_rows:
        con.executemany(
            """
            INSERT OR IGNORE INTO raw_reviews
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            all_rows,
        )

    after_count = con.execute("SELECT COUNT(*) FROM raw_reviews").fetchone()[0]
    added = after_count - before_count

    con.execute(
        f"""
        COPY (SELECT * FROM raw_reviews ORDER BY review_at DESC)
        TO '{DATA_PATH}' (FORMAT PARQUET, COMPRESSION ZSTD)
        """
    )

    logger.info(
        "Zakończono. Poprzednio: %d | Dodano nowych: %d | Łącznie: %d",
        before_count,
        added,
        after_count,
    )
    con.close()


if __name__ == "__main__":
    run_ingestion()
