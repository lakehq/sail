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
from pyiceberg.partitioning import PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.table.metadata import new_table_metadata
from pyiceberg.table.sorting import SortOrder
from pyiceberg.types import LongType, NestedField

from pysail.testing._dev.containers.cloud_storage import forward_http_request, read_request_body, serve_local_http
from pysail.testing._dev.isolated_server import isolated_spark_connect_server
from pysail.testing.spark.session import spark_session_factory

BUCKET = "glue-vending"
ACCOUNT = "123456789012"
TABLE_ARN = "arn:aws:glue:eu-west-1:888888888888:table/producer_db/items"


@pytest.fixture(scope="module")
def storage(moto_endpoint):
    s3 = boto3.client("s3", region_name="us-east-1", endpoint_url=moto_endpoint)
    s3.create_bucket(Bucket=BUCKET)
    data = io.BytesIO()
    pq.write_table(pa.table({"id": [1]}), data)
    for mode in ("local", "local-cluster"):
        for name in ("items", "ordinary", "disabled", "denied", "filtered", "mismatch", "expired", "refresh", "acl"):
            s3.put_object(Bucket=BUCKET, Key=f"{mode}/{name}/data.parquet", Body=data.getvalue())
        metadata = new_table_metadata(
            Schema(NestedField(1, "id", LongType())),
            PartitionSpec(),
            SortOrder(),
            f"s3://{BUCKET}/{mode}/listed%2F",
            {"comment": "from Iceberg metadata"},
        )
        s3.put_object(
            Bucket=BUCKET, Key=f"{mode}/listed%2F/metadata/v1.metadata.json", Body=metadata.model_dump_json().encode()
        )
    return urlsplit(moto_endpoint)


@pytest.mark.parametrize("mode", ["local", "local-cluster"])
def test_lake_formation_vending(storage, mode, capfd):
    requests = []
    signatures = []
    signing_regions = []
    lookups = []
    database_lookups = []
    refresh_keys = []
    alias_target = "refresh"
    denied = {"denied"}

    listed = {
        "Name": "listed",
        "DatabaseName": "test_db",
        "CatalogId": ACCOUNT,
        "Parameters": {
            "table_type": "ICEBERG",
            "metadata_location": f"s3://{BUCKET}/{mode}/listed%2F/metadata/v1.metadata.json",
        },
        "StorageDescriptor": {"Location": f"s3://{BUCKET}/{mode}/listed%2F"},
    }
    listing = listed
    created = []

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            if self.path.startswith(f"/{BUCKET}/"):
                self.forward()
                return
            body = json.loads(read_request_body(self))
            target = self.headers.get("X-Amz-Target")
            if target == "AWSGlue.GetDatabase":
                database_lookups.append(body["Name"])
                database = {"Name": body["Name"]}
                if body["Name"] == "shared_db":
                    database["TargetDatabase"] = {
                        "CatalogId": "888888888888",
                        "DatabaseName": "producer_db",
                        "Region": "eu-west-1",
                    }
                self.respond({"Database": database})
            elif target == "AWSGlue.GetTables":
                self.respond({"TableList": [{**listing, "IsRegisteredWithLakeFormation": False}]})
            elif target == "AWSGlue.CreateTable":
                created.append(body["TableInput"]["Name"])
                self.respond({})
            elif target == "AWSGlue.GetTable":
                name = body["Name"]
                lookups.append(name)
                if name == "listed":
                    self.respond({"Table": {**listed, "IsRegisteredWithLakeFormation": True}})
                    return
                if name == "created" and name not in created:
                    self.respond({"__type": "EntityNotFoundException"}, 400)
                    return
                table = {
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
                if name == "alias":
                    table["StorageDescriptor"]["Location"] = f"s3://{BUCKET}/{mode}/refresh"
                    table["TargetTable"] = {
                        "CatalogId": "999999999999:ns/child",
                        "DatabaseName": "producer",
                        "Name": alias_target,
                        "Region": "us-west-2",
                    }
                self.respond({"Table": table})
            elif self.path == "/GetTemporaryGlueTableCredentials":
                signing_regions.append(self.headers["Authorization"].split("Credential=")[1].split("/")[2])
                requests.append(body)
                name = body["TableArn"].rsplit("/", 1)[1]
                if name in denied:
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
                if name == "resumed":
                    key = "resumed"
                prefix = {"mismatch": "items", "resumed": "refresh", "listed": "listed%2F"}.get(name, name)
                self.respond(
                    {
                        "AccessKeyId": key,
                        "SecretAccessKey": "lake-formation-secret-canary",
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
                f'{{type="glue", name="checked", endpoint_url="{endpoint}", revalidate_credentials=true}}, '
                f'{{type="glue", name="plain", endpoint_url="{endpoint}"}}]'
            ),
            "AWS_ACCESS_KEY_ID": "ambient",
            "AWS_SECRET_ACCESS_KEY": "ambient-secret",
            "AWS_REGION": "us-east-1",
            "RUST_LOG": "aws_smithy_runtime=trace",
            "AWS_ENDPOINT_URL_S3": endpoint,
            "AWS_ALLOW_HTTP": "true",
        }
        with (
            isolated_spark_connect_server(mode=mode, envs=envs) as server,
            spark_session_factory(server.remote) as sessions,
        ):
            spark = sessions.create()
            # Only GetDatabase identifies the cross-region target of the database link.
            for _ in range(2):
                assert spark.table("sail.shared_db.items").first().id == 1
            assert lookups == ["items", "items"]
            assert "shared_db" in database_lookups
            assert requests == [{"TableArn": TABLE_ARN, "Permissions": ["SELECT"]}]
            assert signing_regions == ["eu-west-1"]
            assert ("GET", "SELECT", "token-SELECT") in signatures
            logs = capfd.readouterr().err
            assert "aws_smithy_runtime" in logs
            assert "lake-formation-secret-canary" not in logs
            assert "token-SELECT" not in logs

            spark.sql("INSERT INTO sail.shared_db.items VALUES (2)")
            assert requests[-1] == {"TableArn": TABLE_ARN, "Permissions": ["ALL"]}
            assert signing_regions[-1] == "eu-west-1"
            assert ("PUT", "ALL", "token-ALL") in signatures

            signatures.clear()
            assert spark.table("sail.test_db.ordinary").first().id == 1
            assert spark.table("plain.test_db.disabled").first().id == 1
            assert len(requests) == 2
            assert spark.table("sail.test_db.denied").first().id == 1
            assert requests[-1]["TableArn"].endswith("/denied")
            assert signing_regions[-1] == "us-east-1"
            assert signatures
            assert all(s[1:] == ("ambient", None) for s in signatures)

            with pytest.raises(Exception, match="fine-grained"):
                spark.table("sail.test_db.filtered").collect()
            with pytest.raises(Exception, match="do not cover"):
                spark.table("sail.test_db.mismatch").collect()
            with pytest.raises(Exception, match="expired table credentials"):
                spark.table("sail.test_db.expired").collect()

            assert spark.table("sail.test_db.alias").first().id == 1
            time.sleep(2.1)
            signatures.clear()
            assert spark.table("sail.test_db.alias").first().id == 1
            assert ("GET", "temporary-1", "token-temporary-1") in signatures
            assert requests[-1]["TableArn"] == "arn:aws:glue:us-west-2:999999999999:table/ns/child/producer/refresh"
            assert signing_regions[-1] == "us-west-2"

            # Retarget the link twice without moving the data. Neither the old credentials
            # nor the subsequent refusal should be reused for a different table ARN.
            alias_target = "denied"
            signatures.clear()
            assert spark.table("sail.test_db.alias").first().id == 1
            assert requests[-1]["TableArn"].endswith("/producer/denied")
            assert ("GET", "ambient", None) in signatures

            alias_target = "resumed"
            signatures.clear()
            assert spark.table("sail.test_db.alias").first().id == 1
            assert requests[-1]["TableArn"].endswith("/producer/resumed")
            assert ("GET", "resumed", "token-resumed") in signatures

            lookups.clear()
            signatures.clear()
            assert spark.sql("SHOW TABLES IN sail.test_db").first().tableName == "listed"
            assert not lookups
            assert spark.catalog.listTables("sail.test_db")[0].description == "from Iceberg metadata"
            assert lookups == ["listed"]
            assert requests[-1]["TableArn"].endswith("/listed")
            assert ("GET", "SELECT", "token-SELECT") in signatures

            # A cached listing must not combine its old path with the current Iceberg schema.
            listing = {**listed, "StorageDescriptor": {"Location": f"s3://{BUCKET}/{mode}/previous"}}
            signatures.clear()
            with pytest.raises(Exception, match="changed location or format"):
                spark.sql("SHOW TABLE EXTENDED IN sail.test_db LIKE 'listed'").collect()
            assert not signatures
            listing = listed

            # The URL parser would strip the fragment and hit the cached route for the old key.
            listed["StorageDescriptor"]["Location"] += "#v1"
            with pytest.raises(Exception, match="does not match the storage route"):
                spark.table("sail.test_db.listed").collect()

            listed["StorageDescriptor"]["Location"] = f"s3://{BUCKET}/{mode}/tenant/../listed%2F"
            lookups.clear()
            signatures.clear()
            # listTables returns partial metadata on resolution errors, without accessing S3.
            assert spark.catalog.listTables("sail.test_db")[0].name == "listed"
            assert lookups == ["listed"]
            assert not signatures
            with pytest.raises(Exception, match="Invalid registered Glue S3 location"):
                spark.table("sail.test_db.listed").collect()

            signatures.clear()
            spark.sql(
                f"CREATE TABLE sail.test_db.created USING parquet LOCATION 's3://{BUCKET}/{mode}/created' AS SELECT 1L AS id"
            )
            assert created == ["created"]
            assert requests[-1]["TableArn"].endswith("/created")
            assert ("PUT", "ALL", "token-ALL") in signatures

            # GetTable still succeeds after SELECT is revoked. Neither a warm grant nor
            # the ambient credentials (which can read this bucket) should be used.
            assert spark.table("checked.test_db.acl").first().id == 1
            denied.add("acl")
            signatures.clear()
            with pytest.raises(Exception, match="Lake Formation denied table access"):
                spark.table("checked.test_db.acl").collect()
            assert requests[-1]["TableArn"].endswith("/acl")
            assert not signatures
            denied.remove("acl")
            assert spark.table("checked.test_db.acl").first().id == 1
            assert ("GET", "SELECT", "token-SELECT") in signatures
