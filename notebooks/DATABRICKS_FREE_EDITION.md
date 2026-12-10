# Optional Databricks Free Edition run guide

1. Sign up for Databricks Free Edition from the official signup page.
2. Create a notebook using Python.
3. Upload the seven CSV files into a Unity Catalog Volume or workspace-supported file location available in your account.
4. Adapt `--input-dir` / local paths to the path where you uploaded the files. The local script uses command-line arguments and `local[*]`; a Databricks notebook uses the notebook's existing Spark session instead.
5. In a notebook, copy the transformations from `src/pipeline.py` and replace `make_spark()` with the built-in `spark` session. Set `output-dir` to a writable Volume path.
6. Run the notebook and inspect the Delta outputs and JSON report.

Important: Free Edition is quota-limited, serverless-only, and has restrictions. It is intended for personal learning, not commercial/production use. Outbound internet is restricted, so upload dataset files through the UI if Kaggle download from the notebook is blocked. The local project remains the reproducible baseline.
