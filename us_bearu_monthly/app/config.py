"""Which Google Cloud resources the pipeline uses. Set through environment variables."""

import os


def project_id():
    value = os.environ.get("GCP_PROJECT_ID")
    if not value:
        raise RuntimeError("Set the GCP_PROJECT_ID environment variable")
    return value


def bucket_name():
    """Bucket for the monthly CSV files. Bucket names are global, hence the project prefix."""
    return os.environ.get("GCS_BUCKET") or f"{project_id()}-aero-data"
