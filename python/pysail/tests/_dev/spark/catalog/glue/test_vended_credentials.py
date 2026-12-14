# SPDX-License-Identifier: Apache-2.0

"""Verify Lake Formation vending against a local Glue endpoint and Moto S3."""

import io
import json
import time
from http.server import BaseHTTPRequestHandler
from urllib.parse import urlsplit

import boto3
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from pysail.testing._dev.containers.cloud_storage import forward_http_request, read_request_body, serve_local_http
from pysail.testing._dev.isolated_server import isolated_spark_connect_server
from pysail.testing.spark.session import spark_session_factory

BUCKET = "glue-vending"
ACCOUNT = "123456789012"
TABLE_ARN = f"arn:aws:glue:us-east-1:{ACCOUNT}:table/test_db/items"


@pytest.fixture(scope="module")
def storage(moto_endpoint):
    s3 = boto3.client("s3", region_name="us-east-1", endpoint_url=moto_endpoint)
    s3.create_bucket(Bucket=BUCKET)
    data = io.BytesIO()
    pq.write_table(pa.table({"id": [1]}), data)
    for mode in ("local", "local-cluster"):
        for name in ("items", "ordinary", "disabled", "denied", "filtered", "mismatch", "expired", "refresh"):
            s3.put_object(Bucket=BUCKET, Key=f"{mode}/{name}/data.parquet", Body=data.getvalue())
    return urlsplit(moto_endpoint)


@pytest.mark.parametrize("mode", ["local", "local-cluster"])
def test_lake_formation_vending(storage, mode):
    requests = []
    signatures = []
    lookups = []
    refresh_keys = []

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            if self.path.startswith(f"/{BUCKET}/"):
                self.forward()
                return
            body = json.loads(read_request_body(self))
            if self.headers.get("X-Amz-Target") == "AWSGlue.GetTable":
                name = body["Name"]
                lookups.append(name)
                self.respond(
                    {
                        "Table": {
                            "Name": name,
                            "DatabaseName": "test_db",
                            "CatalogId": ACCOUNT,
                            "IsRegisteredWithLakeFormation": name != "ordinary",
                            "Parameters": {"spark.sql.sources.provider": "parquet"},
                            "StorageDescriptor": {
                                "Location": f"s3://{BUCKET}/{mode}/{name}",
                                "Columns": [{"Name": "id", "Type": "bigint"}],
                            },
                        }
                    }
                )
            elif self.path == "/GetTemporaryGlueTableCredentials":
                requests.append(body)
                name = body["TableArn"].rsplit("/", 1)[1]
                if name == "denied":
                    self.respond({"__type": "AccessDeniedException"}, 403)
                    return
                if name == "filtered":
                    self.respond({"__type": "PermissionTypeMismatchException", "Message": "filtered"}, 400)
                    return
                key = body["Permissions"][0]
                lifetime = -1 if name == "expired" else 3600
                if name == "refresh":
                    key = f"temporary-{len(refresh_keys)}"
                    refresh_keys.append(key)
                    if len(refresh_keys) == 1:
                        lifetime = 2
                prefix = "items" if name == "mismatch" else name
                self.respond(
                    {
                        "AccessKeyId": key,
                        "SecretAccessKey": "secret",
                        "SessionToken": f"token-{key}",
                        "Expiration": time.time() + lifetime,
                        "VendedS3Path": [f"s3://{BUCKET}/{mode}/{prefix}/"],
                    }
                )
            else:
                self.send_error(404)

        def respond(self, response, status=200):
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps(response).encode())

        def forward(self):
            key = self.headers["Authorization"].split("Credential=")[1].split("/")[0]
            signatures.append((self.command, key, self.headers.get("x-amz-security-token")))
            forward_http_request(self, storage.hostname, storage.port, read_request_body(self))

        do_GET = do_HEAD = do_PUT = forward  # noqa: N815

    with serve_local_http(Handler) as endpoint:
        envs = {
            "SAIL_CATALOG__DEFAULT_CATALOG": "sail",
            "SAIL_CATALOG__LIST": (
                f'[{{type="glue", name="sail", endpoint_url="{endpoint}", vended_credentials=true}}, '
                f'{{type="glue", name="plain", endpoint_url="{endpoint}"}}]'
            ),
            "AWS_ACCESS_KEY_ID": "ambient",
            "AWS_SECRET_ACCESS_KEY": "ambient-secret",
            "AWS_REGION": "us-east-1",
            "AWS_ENDPOINT_URL_S3": endpoint,
            "AWS_ALLOW_HTTP": "true",
        }
        with (
            isolated_spark_connect_server(mode=mode, envs=envs) as server,
            spark_session_factory(server.remote) as sessions,
        ):
            spark = sessions.create()
            for _ in range(2):
                assert spark.table("sail.test_db.items").first().id == 1
            assert lookups == ["items", "items"]
            assert requests == [{"TableArn": TABLE_ARN, "Permissions": ["SELECT"]}]
            assert ("GET", "SELECT", "token-SELECT") in signatures

            spark.sql("INSERT INTO sail.test_db.items VALUES (2)")
            assert requests[-1] == {"TableArn": TABLE_ARN, "Permissions": ["ALL"]}
            assert ("PUT", "ALL", "token-ALL") in signatures

            signatures.clear()
            assert spark.table("sail.test_db.ordinary").first().id == 1
            assert spark.table("plain.test_db.disabled").first().id == 1
            assert len(requests) == 2
            assert spark.table("sail.test_db.denied").first().id == 1
            assert requests[-1]["TableArn"].endswith("/denied")
            assert signatures
            assert all(s[1:] == ("ambient", None) for s in signatures)

            with pytest.raises(Exception, match="fine-grained"):
                spark.table("sail.test_db.filtered").collect()
            with pytest.raises(Exception, match="do not cover"):
                spark.table("sail.test_db.mismatch").collect()
            with pytest.raises(Exception, match="expired table credentials"):
                spark.table("sail.test_db.expired").collect()

            assert spark.table("sail.test_db.refresh").first().id == 1
            time.sleep(2.1)
            signatures.clear()
            assert spark.table("sail.test_db.refresh").first().id == 1
            assert ("GET", "temporary-1", "token-temporary-1") in signatures
