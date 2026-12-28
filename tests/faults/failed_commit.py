"""What another program leaves in S3 whose commit fails once its metadata is written.

usage: python3 -I failed_commit.py ENDPOINT BUCKET PREFIX

That is the metadata of a next version of the table below PREFIX, and the manifests that it
names are gone. It prints the key of the file.
"""

import re
import sys
import uuid

import boto3

endpoint, bucket, prefix = sys.argv[1:]
s3 = boto3.client(
    "s3", endpoint_url=endpoint, region_name="us-east-1", aws_access_key_id="test", aws_secret_access_key="test"
)
keys = [found["Key"] for found in s3.list_objects_v2(Bucket=bucket, Prefix=prefix)["Contents"]]
newest = max(key for key in keys if key.endswith(".metadata.json"))
directory, version = re.match("(.*/)([0-9]+)-[^/]*$", newest).groups()
key = "%s%05d-%s.metadata.json" % (directory, int(version) + 1, uuid.uuid4())
text = s3.get_object(Bucket=bucket, Key=newest)["Body"].read().decode()
s3.put_object(Bucket=bucket, Key=key, Body=text.replace("/snap-", "/gone-").encode())
print(key)
