"""Private Backblaze B2 storage. Credentials stay on the server."""
import os
from functools import lru_cache
import boto3
from botocore.config import Config
from dotenv import dotenv_values
from pathlib import Path


@lru_cache(maxsize=2)
def client(capture=False):
    values = dict(os.environ)
    if capture:
        # Local capture credentials are never shipped to the browser.
        local = dotenv_values(Path(__file__).resolve().parent.parent / "scrapper" / ".env")
        values.update({k: v for k, v in local.items() if v})
    required = ("B2_ENDPOINT", "B2_KEY_ID", "B2_APPLICATION_KEY", "B2_BUCKET")
    if any(not values.get(k) for k in required):
        raise RuntimeError("Configure B2_ENDPOINT, B2_KEY_ID, B2_APPLICATION_KEY and B2_BUCKET")
    endpoint = values["B2_ENDPOINT"].rstrip("/")
    if not endpoint.startswith("https://s3.") or not endpoint.endswith(".backblazeb2.com"):
        raise RuntimeError("B2_ENDPOINT must be the Backblaze S3 endpoint")
    s3 = boto3.client("s3", endpoint_url=endpoint,
        aws_access_key_id=values["B2_KEY_ID"],
        aws_secret_access_key=values["B2_APPLICATION_KEY"],
        region_name=endpoint.split(".")[1],
        config=Config(signature_version="s3v4", s3={"addressing_style": "path"}))
    return s3, values["B2_BUCKET"]


def signed_url(key):
    s3, bucket = client()
    return s3.generate_presigned_url("get_object", Params={"Bucket": bucket, "Key": key}, ExpiresIn=3600)


def put_file(path, key, content_type):
    s3, bucket = client(True)
    s3.upload_file(str(path), bucket, key, ExtraArgs={"ContentType": content_type})
    return "b2:" + key
