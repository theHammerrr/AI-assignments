"""
תרגיל כיתה - שלב 1: Extract & Load של ביקורות לקוחות עם dlt
=============================================================
המשימה: לטעון את data/raw/reviews.json לסכמה raw ב-warehouse.duckdb, לטבלה בשם reviews.

רמזים:
  * הסתכלו איך customers() בנוי ב-pipelines/02_dlt_pipeline.py
  * הקובץ הוא snapshot מלא - איזה write_disposition מתאים?
  * אל תנקו כאן כלום! כפילויות ולכלוך נשארים ב-raw. ניקוי = dbt.

הרצה:     python pipelines/04_reviews_pipeline.py
בדיקה:    python exercises/check_exercise.py 1
"""
import json
from pathlib import Path

import dlt

ROOT = Path(__file__).resolve().parent.parent
RAW = ROOT / "data" / "raw"
WAREHOUSE = ROOT / "warehouse.duckdb"


@dlt.resource(name="reviews", write_disposition="replace")
def reviews():
    # Keep the complete snapshot, including duplicates, for dbt to clean.
    with (RAW / "reviews.json").open(encoding="utf-8") as source:
        yield from json.load(source)


def main() -> None:
    pipeline = dlt.pipeline(
        pipeline_name="shop_il_reviews",
        destination=dlt.destinations.duckdb(str(WAREHOUSE)),
        dataset_name="raw",
        pipelines_dir=str(ROOT / ".dlt" / "pipelines"),
    )
    print(pipeline.run(reviews()))


if __name__ == "__main__":
    main()
