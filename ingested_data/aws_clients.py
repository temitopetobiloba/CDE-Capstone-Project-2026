"""AWS session helpers shared by all extractors.

The pipeline session uses the least-privilege pipeline role (a local profile,
or the container's default credential chain). Source-account credentials are
read from SSM at run time and never written to disk.
"""

import json
import os
from functools import lru_cache

import boto3
from botocore.config import Config

AWS_REGION = os.getenv("AWS_REGION", "eu-central-1")
PIPELINE_AWS_PROFILE = os.getenv("PIPELINE_AWS_PROFILE")  # None -> default chain
SSM_PREFIX = os.getenv("SSM_PREFIX", "/cde-bites/prod")

# Automatic retries with backoff on throttling and transient network errors.
BOTO_CONFIG = Config(retries={"mode": "standard", "max_attempts": 5})


@lru_cache(maxsize=1)
def pipeline_session() -> boto3.Session:
    return boto3.Session(profile_name=PIPELINE_AWS_PROFILE, region_name=AWS_REGION)


def get_secret(name: str) -> dict:
    """Return a JSON SecureString from SSM, e.g. get_secret("source/aws")."""
    ssm = pipeline_session().client("ssm", config=BOTO_CONFIG)
    response = ssm.get_parameter(Name=f"{SSM_PREFIX}/{name}", WithDecryption=True)
    return json.loads(response["Parameter"]["Value"])


@lru_cache(maxsize=1)
def source_session() -> boto3.Session:
    creds = get_secret("source/aws")
    return boto3.Session(
        aws_access_key_id=creds["aws_access_key_id"],
        aws_secret_access_key=creds["aws_secret_access_key"],
        region_name=creds.get("region", AWS_REGION),
    )
