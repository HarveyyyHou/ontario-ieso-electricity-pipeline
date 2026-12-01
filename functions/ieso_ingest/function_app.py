import json
import logging
import os
import re
import time
from contextlib import ExitStack

import azure.functions as func
from azure.data.tables import TableClient
from azure.identity import ManagedIdentityCredential
from azure.storage.blob import BlobServiceClient

from collector import BlobArchive, IngestionRecords, collect, request_options
import totals
import hourly
import publisher
import batches

app = func.FunctionApp(http_auth_level=func.AuthLevel.FUNCTION)
logging.getLogger("azure").setLevel(logging.WARNING)


@app.function_name(name="collect_ieso")
@app.route(route="collect_ieso", methods=["POST"])
def collect_ieso(req: func.HttpRequest) -> func.HttpResponse:
    request_deadline = time.monotonic() + 110
    try:
        body = req.get_json()
        source = body.get("source") if isinstance(body, dict) else None
        if source == "m7_control":
            batches.validate(body)
        elif source == "rt_totals":
            totals.request_options(body)
        elif source == "rt_lmp":
            request_options(body)
        elif source in ("da_lmp", "generator"):
            hourly.request_options(body)
        else:
            raise ValueError("source must be rt_lmp, rt_totals, da_lmp, or generator")
    except (ValueError, TypeError) as exc:
        return func.HttpResponse(json.dumps({"status": "failed", "stage": "request", "error": str(exc)}),
                                 status_code=400, mimetype="application/json")
    try:
        account = os.environ["IESO_STORAGE_ACCOUNT"]
        container = os.environ["IESO_RAW_CONTAINER"]
        table_name = os.environ["IESO_TABLE"]
        adf_run_id = req.headers.get("x-adf-run-id", "")
        if adf_run_id and not re.fullmatch(r"[A-Za-z0-9-]{1,80}", adf_run_id):
            raise ValueError("Invalid x-adf-run-id")
        publishing = source == "m7_control" and body["action"] == "publish_group"
        retries = 0 if publishing else 1
        with ExitStack() as stack:
            credential = stack.enter_context(ManagedIdentityCredential(
                retry_total=0, connection_timeout=5, read_timeout=10) if publishing else ManagedIdentityCredential())
            blobs = stack.enter_context(BlobServiceClient(
                account_url=f"https://{account}.blob.core.windows.net", credential=credential,
                retry_total=retries, initial_backoff=1, increment_base=1, random_jitter_range=0,
                connection_timeout=5, read_timeout=10))
            table = stack.enter_context(TableClient(
                endpoint=f"https://{account}.table.core.windows.net", table_name=table_name,
                credential=credential, retry_total=retries, retry_backoff_factor=1,
                connection_timeout=5, read_timeout=10))
            collect_source = {"rt_totals": totals.collect, "da_lmp": hourly.collect,
                              "generator": hourly.collect}.get(source, collect)
            if source == "m7_control":
                try:
                    result, code = batches.dispatch(body, blobs.get_container_client(container),
                                                    table, credential, adf_run_id,
                                                    publish_deadline=request_deadline if publishing else None)
                except ValueError as exc:
                    result, code = {"status": "failed", "stage": body["action"], "error": str(exc)}, 400
            else:
                result, code = collect_source(body, BlobArchive(blobs.get_container_client(container)),
                                              IngestionRecords(table, source=source), adf_run_id=adf_run_id)
            result["container"] = container
        return func.HttpResponse(json.dumps(result), status_code=code, mimetype="application/json")
    except Exception:
        logging.exception("ieso_configuration_or_client_failure")
        return func.HttpResponse(json.dumps({"status": "failed", "stage": "configuration",
                                             "error": "Inspect Function settings, identity permissions, and Application Insights"}),
                                 status_code=500, mimetype="application/json")


@app.function_name(name="publish_ieso")
@app.route(route="publish_ieso", methods=["POST"])
def publish_ieso(req: func.HttpRequest) -> func.HttpResponse:
    try:
        body = req.get_json()
        source, _, _ = publisher.request_options(body)
        adf_run_id = req.headers.get("x-adf-run-id", "")
        if adf_run_id and not re.fullmatch(r"[A-Za-z0-9-]{1,80}", adf_run_id):
            raise ValueError("Invalid x-adf-run-id")
    except (ValueError, TypeError) as exc:
        return func.HttpResponse(json.dumps({"status": "failed", "complete": False,
                                             "stage": "request", "error": str(exc)}),
                                 status_code=400, mimetype="application/json")
    if os.environ.get("IESO_PUBLISH_ENABLED", "false").lower() != "true":
        return func.HttpResponse(json.dumps({"status": "disabled", "complete": False,
                                             "error": "Set IESO_PUBLISH_ENABLED=true after configuring Event Hubs and identity access"}),
                                 status_code=503, mimetype="application/json")
    try:
        namespace = os.environ["IESO_EVENTHUB_NAMESPACE"]
        topic = os.environ.get("IESO_EVENTHUB_" + source.upper(), publisher.DEFAULT_TOPICS[source])
        publisher.validate_destination(namespace, topic)
        account, container = os.environ["IESO_STORAGE_ACCOUNT"], os.environ["IESO_RAW_CONTAINER"]
        with ExitStack() as stack:
            credential = stack.enter_context(ManagedIdentityCredential(
                retry_total=1, connection_timeout=5, read_timeout=10))
            blobs = stack.enter_context(BlobServiceClient(
                account_url=f"https://{account}.blob.core.windows.net", credential=credential,
                retry_total=0, connection_timeout=5, read_timeout=10))
            table = stack.enter_context(TableClient(
                endpoint=f"https://{account}.table.core.windows.net", table_name=os.environ["IESO_TABLE"],
                credential=credential, retry_total=0, connection_timeout=5, read_timeout=10))
            sender = lambda run_id: publisher.KafkaBatchSender(credential, namespace, topic, run_id)
            result, code = publisher.publish(body, BlobArchive(blobs.get_container_client(container)),
                                             publisher.PublicationRecords(table), sender, namespace, topic, adf_run_id)
        return func.HttpResponse(json.dumps(result), status_code=code, mimetype="application/json")
    except Exception:
        logging.exception("ieso_publish_configuration_failure")
        return func.HttpResponse(json.dumps({"status": "failed", "complete": False, "stage": "configuration",
                                             "error": "Inspect publisher settings, identity permissions, and Application Insights"}),
                                 status_code=500, mimetype="application/json")
