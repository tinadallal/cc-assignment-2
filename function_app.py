"""Assignment 2 - event-driven sales pipeline on Azure Functions (Flex Consumption).

    uploads/<file>.csv  --BlobCreated (Event Grid)-->  on_upload            (client)
                                                         |
                                                         v
                                                      pipeline             (orchestrator)
                                     split ----------> [process_chunk x N]  (activities, in parallel)
                                                         |
                                                         v  fan-in: merge
                                                      write_summary  -->  summaries/<file>.json

Configuration is read from application settings (local.settings.json on a laptop), never
from code: INPUT_CONTAINER, SUMMARY_CONTAINER, CHUNK_ROWS, DATA_CONNECTION.
"""
import csv
import hashlib
import io
import json
import logging
import os
import re
import time
from datetime import date

import azure.durable_functions as df
import azure.functions as func

app = df.DFApp(http_auth_level=func.AuthLevel.FUNCTION)

INPUT_CONTAINER = os.environ.get("INPUT_CONTAINER", "uploads")
SUMMARY_CONTAINER = os.environ.get("SUMMARY_CONTAINER", "summaries")
CHUNK_ROWS = int(os.environ.get("CHUNK_ROWS", "500"))
# Name of the *setting* that holds the storage connection, not the connection itself.
DATA_CONNECTION = os.environ.get("DATA_CONNECTION", "AzureWebJobsStorage")


# --------------------------------------------------------------------------- storage

def blob_service():
    """A BlobServiceClient built from app settings.

    Accepts either a connection string in <DATA_CONNECTION> (local Azurite, or the
    default Flex setup) or an identity-based connection (<DATA_CONNECTION>__accountName /
    __blobServiceUri), in which case the app's managed identity is used.
    """
    from azure.storage.blob import BlobServiceClient

    conn = os.environ.get(DATA_CONNECTION)
    if conn:
        return BlobServiceClient.from_connection_string(conn)
    uri = os.environ.get(f"{DATA_CONNECTION}__blobServiceUri") or \
        f"https://{os.environ[f'{DATA_CONNECTION}__accountName']}.blob.core.windows.net"
    from azure.identity import DefaultAzureCredential
    return BlobServiceClient(uri, credential=DefaultAzureCredential())


def instance_id_for(blob_name: str, size: int) -> str:
    """Deterministic orchestration id: a duplicate Event Grid delivery of the same blob
    maps to the same instance, so it is not processed twice."""
    digest = hashlib.sha1(f"{blob_name}:{size}".encode()).hexdigest()[:12]
    return f"{re.sub(r'[^A-Za-z0-9-]', '-', blob_name)[:60]}-{digest}"


async def start_pipeline(client, blob_name: str, size: int) -> str:
    instance_id = instance_id_for(blob_name, size)
    existing = await client.get_status(instance_id)
    if existing and existing.runtime_status and existing.runtime_status.name in (
            "Running", "Pending"):
        logging.warning("pipeline %s already running for %s - duplicate event ignored",
                        instance_id, blob_name)
        return instance_id
    await client.start_new("pipeline", instance_id,
                           {"container": INPUT_CONTAINER, "blob": blob_name})
    logging.info("started pipeline %s for %s/%s", instance_id, INPUT_CONTAINER, blob_name)
    return instance_id


# --------------------------------------------------------------------------- clients

@app.blob_trigger(arg_name="blob", path="%INPUT_CONTAINER%/{name}",
                  connection="AzureWebJobsStorage", source=func.BlobSource.EVENT_GRID)
@app.durable_client_input(client_name="client")
async def on_upload(blob: func.InputStream, client) -> None:
    """Part A: fires when a file lands in the uploads container (via Event Grid)."""
    name = blob.name.split("/", 1)[1] if "/" in blob.name else blob.name
    if not name.lower().endswith(".csv"):
        logging.info("ignoring %s: not a .csv", name)
        return
    await start_pipeline(client, name, blob.length or 0)


@app.route(route="process/{name}", methods=["POST"])
@app.durable_client_input(client_name="client")
async def process_http(req: func.HttpRequest, client) -> func.HttpResponse:
    """HTTP starter: runs the same orchestration for a blob that is already uploaded.
    Event Grid cannot reach a laptop, so this is how the pipeline is tested locally."""
    name = req.route_params["name"]
    props = blob_service().get_blob_client(INPUT_CONTAINER, name).get_blob_properties()
    instance_id = await start_pipeline(client, name, props.size)
    return client.create_check_status_response(req, instance_id)


@app.route(route="ping", methods=["GET"])
def ping(req: func.HttpRequest) -> func.HttpResponse:
    """Does nothing - used to measure cold start (Part C.2)."""
    return func.HttpResponse("pong\n")


# --------------------------------------------------------------------------- orchestrator

@app.orchestration_trigger(context_name="context")
def pipeline(context: df.DurableOrchestrationContext):
    """Part B: fan-out / fan-in.

    Every call_activity is *created* in the list comprehension and awaited once, with
    task_all - so all chunks are scheduled at the same time. A `yield` inside the loop
    would be chaining. The orchestrator itself does no I/O and reads no clock except
    context.current_utc_datetime, because it is replayed from history.
    """
    job = context.get_input()
    plan = yield context.call_activity("split", job)

    tasks = [context.call_activity("process_chunk", {**job, "header": plan["header"],
                                                     "index": i, "offset": off,
                                                     "length": length})
             for i, (off, length) in enumerate(plan["ranges"])]
    results = yield context.task_all(tasks)                       # fan-in

    summary = merge(results)
    summary.update(source=f"{job['container']}/{job['blob']}", chunks=len(results),
                   chunk_rows=plan["chunk_rows"], bytes=plan["bytes"],
                   instance_id=context.instance_id,
                   finished_at=context.current_utc_datetime.isoformat())
    summary["summary_blob"] = yield context.call_activity(
        "write_summary", {"blob": job["blob"], "summary": summary})
    return summary


# --------------------------------------------------------------------------- activities

@app.activity_trigger(input_name="job")
def split(job: dict) -> dict:
    """Read the file once, streaming, and cut it into byte ranges of CHUNK_ROWS lines.

    Returning ranges rather than the rows keeps the orchestration history small: each
    process_chunk downloads only its own slice. Assumes no newlines inside quoted fields,
    which holds for this dataset.
    """
    t0 = time.perf_counter()
    downloader = blob_service().get_blob_client(job["container"], job["blob"]).download_blob()
    header, ranges = None, []
    pos, chunk_start, lines_in_chunk, buf_tail = 0, None, 0, b""
    for block in downloader.chunks():
        data = buf_tail + block
        base = pos - len(buf_tail)
        start = 0
        while True:
            nl = data.find(b"\n", start)
            if nl == -1:
                break
            line_end = base + nl + 1
            if header is None:
                header = data[start:nl].decode("utf-8-sig").rstrip("\r")
                chunk_start = line_end
            else:
                lines_in_chunk += 1
                if lines_in_chunk == CHUNK_ROWS:
                    ranges.append([chunk_start, line_end - chunk_start])
                    chunk_start, lines_in_chunk = line_end, 0
            start = nl + 1
        buf_tail = data[start:]
        pos += len(block)
    if header is None:
        raise ValueError(f"{job['blob']} is empty")
    if chunk_start is not None and pos > chunk_start:            # last, partial chunk
        ranges.append([chunk_start, pos - chunk_start])
    logging.info("split %s: %d bytes -> %d chunks of <=%d rows in %.0f ms", job["blob"], pos,
                 len(ranges), CHUNK_ROWS, (time.perf_counter() - t0) * 1000)
    return {"header": header, "ranges": ranges, "bytes": pos, "chunk_rows": CHUNK_ROWS}


@app.activity_trigger(input_name="task")
def process_chunk(task: dict) -> dict:
    """Validate and aggregate one slice of the file. Independent of every other chunk."""
    t0 = time.perf_counter()
    raw = blob_service().get_blob_client(task["container"], task["blob"]).download_blob(
        offset=task["offset"], length=task["length"]).readall().decode("utf-8")
    fields = next(csv.reader([task["header"]]))
    agg = empty_aggregate()
    for row in csv.DictReader(io.StringIO(raw), fieldnames=fields):
        agg["rows"] += 1
        try:
            qty = int(row["quantity"])
            price = float(row["unit_price"])
            month = date.fromisoformat(row["order_date"]).strftime("%Y-%m")
            if qty <= 0 or price <= 0 or not row["region"] or not row["product"]:
                raise ValueError("missing or non-positive field")
        except (TypeError, ValueError, KeyError):
            agg["invalid"] += 1
            if len(agg["invalid_examples"]) < 3:
                agg["invalid_examples"].append(row.get("order_id"))
            continue
        revenue = qty * price
        agg["valid"] += 1
        agg["units"] += qty
        agg["revenue"] += revenue
        for key, value in (("by_region", row["region"]), ("by_category", row["category"]),
                           ("by_month", month), ("by_channel", row["channel"]),
                           ("by_product", row["product"])):
            bucket = agg[key].setdefault(value, {"orders": 0, "revenue": 0.0})
            bucket["orders"] += 1
            bucket["revenue"] += revenue
    agg["activity_ms"] = round((time.perf_counter() - t0) * 1000, 1)
    logging.info("chunk %d: %d rows (%d invalid) in %.0f ms", task["index"], agg["rows"],
                 agg["invalid"], agg["activity_ms"])
    return agg


@app.activity_trigger(input_name="payload")
def write_summary(payload: dict) -> str:
    """Write the summary next to the data. overwrite=True makes a retry harmless."""
    name = f"{payload['blob'].rsplit('.', 1)[0]}.summary.json"
    client = blob_service().get_container_client(SUMMARY_CONTAINER)
    try:
        client.create_container()
    except Exception:                                   # already exists
        pass
    client.upload_blob(name, json.dumps(payload["summary"], indent=2), overwrite=True)
    logging.info("summary written to %s/%s", SUMMARY_CONTAINER, name)
    return f"{SUMMARY_CONTAINER}/{name}"


# --------------------------------------------------------------------------- pure helpers

def empty_aggregate() -> dict:
    return {"rows": 0, "valid": 0, "invalid": 0, "invalid_examples": [], "units": 0,
            "revenue": 0.0, "by_region": {}, "by_category": {}, "by_month": {},
            "by_channel": {}, "by_product": {}, "activity_ms": 0.0}


def merge(results: list[dict]) -> dict:
    """Fan-in: combine per-chunk aggregates. Pure and deterministic - safe on replay."""
    total = empty_aggregate()
    total["activity_ms_max"] = 0.0
    for r in results:
        for k in ("rows", "valid", "invalid", "units", "revenue", "activity_ms"):
            total[k] += r[k]
        total["activity_ms_max"] = max(total["activity_ms_max"], r["activity_ms"])
        total["invalid_examples"] = (total["invalid_examples"] + r["invalid_examples"])[:10]
        for key in ("by_region", "by_category", "by_month", "by_channel", "by_product"):
            for value, b in r[key].items():
                t = total[key].setdefault(value, {"orders": 0, "revenue": 0.0})
                t["orders"] += b["orders"]
                t["revenue"] += b["revenue"]
    total["revenue"] = round(total["revenue"], 2)
    total["activity_ms_total"] = round(total.pop("activity_ms"), 1)
    for key in ("by_region", "by_category", "by_month", "by_channel", "by_product"):
        total[key] = {k: {"orders": v["orders"], "revenue": round(v["revenue"], 2)}
                      for k, v in sorted(total[key].items(),
                                         key=lambda kv: -kv[1]["revenue"])}
    return total
