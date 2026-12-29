.PHONY: batch check
batch:
	python pipelines/02_dlt_pipeline.py --offline
	python pipelines/04_reviews_pipeline.py
	cd dbt_project && dbt build --profiles-dir .
	$(MAKE) check

check:
	python exercises/check_exercise.py 1 2 3
	python exercises/verify_batch.py
