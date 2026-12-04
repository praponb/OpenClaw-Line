"""Google Cloud Secret Manager helper replacing Databricks `dbutils.secrets.get`.

Relies strictly on Application Default Credentials (ADC) or the Dataproc Serverless
batch runtime Service Account — no hardcoded credentials.
"""

from __future__ import annotations

from typing import Any


def get_secret(project_id: str, secret_id: str, version: str = "latest", client: Any | None = None) -> str:
    """Fetch a UTF-8 secret payload from Google Cloud Secret Manager."""
    if client is None:
        from google.cloud import secretmanager  # lazy import so tests run without GCP SDK

        client = secretmanager.SecretManagerServiceClient()
    name = f"projects/{project_id}/secrets/{secret_id}/versions/{version}"
    response = client.access_secret_version(request={"name": name})
    return response.payload.data.decode("utf-8")
