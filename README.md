# Assignment 2 — Event-driven processing

**Name:** Tina Dallal · **Campus:** Segovia

When a sales CSV lands in a storage container, Event Grid fires an Azure Function. A
Durable Functions orchestration cuts the file into chunks, processes the chunks in
parallel (fan-out), merges the results (fan-in) and writes a JSON summary next to the data.
The function app runs on **Flex Consumption** (Python 3.12, 2048 MB) and costs nothing while
nobody uploads. Idle *storage polling* does cost a little; see Part C.1.

```
uploads/sales.csv ──BlobCreated──▶ Event Grid ──webhook──▶ on_upload (blob trigger, client)
                                                               │ start_new(instance id = hash(name, size))
                                                               ▼
                                                         pipeline (orchestrator)
                                    split ─▶ [ process_chunk × N ]  ◀── fan-out: all scheduled at once
                                                               │ task_all ── fan-in: merge()
                                                               ▼
                                               write_summary ─▶ summaries/sales.summary.json
     POST /api/process/{name} (HTTP starter, same orchestration: local testing)
     GET  /api/ping           (does nothing: cold-start measurement)
```

## The data

[`data/generate.py`](data/generate.py) writes a synthetic sales file: 5,000 rows by default
(order id, date, region, country, category, product, unit price, quantity, channel). It is
seeded, so `python3 data/generate.py` always produces the same file. About 0.5 % of rows are
deliberately malformed (empty quantity, `n/a` price, missing region) so the validation has
something to catch. The CSV itself is not committed; regenerate it. A second file,
`--rows 100000`, tests scale.

## How it works

| Function | Trigger | Role |
|:--|:--|:--|
| `on_upload` | Blob, `source=EVENT_GRID`, path `%INPUT_CONTAINER%/{name}` | Starts one orchestration per uploaded `.csv` |
| `process_http` | HTTP `POST /api/process/{name}` | Same, for a blob already uploaded: local testing |
| `pipeline` | Orchestration | `split` → fan-out `process_chunk` → `task_all` → `merge` → `write_summary` |
| `split` | Activity | Streams the blob once and returns **byte ranges** of `CHUNK_ROWS` lines each |
| `process_chunk` | Activity | Downloads only its own byte range, validates and aggregates it |
| `write_summary` | Activity | Writes `summaries/<name>.summary.json` (`overwrite=True`) |

Design decisions, and why:

- **Fan-out, not chaining.** The orchestrator builds every `call_activity` in a list
  comprehension and `yield`s once, on `context.task_all(tasks)`. The Azure history shows all
  10 `process_chunk` tasks scheduled within the same 0.4 ms (12:03:53.2936 → .2940,
  [`evidence/azure-orchestration.txt`](evidence/azure-orchestration.txt)).
- **Ranges, not rows, in the history.** `split` returns `[offset, length]` pairs, not the rows
  themselves, and each activity downloads its slice with `download_blob(offset, length)`.
  The orchestration history stays a few hundred bytes per chunk whatever the file size,
  which matters because the orchestrator is *replayed* from that history.
- **Deterministic orchestrator.** It does no I/O and reads the time only through
  `context.current_utc_datetime`. `merge()` is a pure function. Replays therefore produce the
  same decisions.
- **Duplicate events are harmless.** Event Grid delivers *at least once*. The instance ID is
  a hash of the blob name and size, so a duplicate delivery finds the running instance and is
  ignored. `write_summary` overwrites, so a retried activity cannot produce two summaries.
- **Configuration from app settings only.** `INPUT_CONTAINER`, `SUMMARY_CONTAINER`, `CHUNK_ROWS`
  and `DATA_CONNECTION` (the *name* of the setting holding the storage connection) are read
  from the environment. The trigger path uses the `%INPUT_CONTAINER%` binding expression.
  `blob_service()` also accepts an identity-based connection
  (`<setting>__accountName`), so the same code works with a managed identity.
  `local.settings.json` is git-ignored; only `local.settings.example.json` (which says
  `UseDevelopmentStorage=true`) is committed.

## Run it locally

Needs Python 3.12, Azure Functions Core Tools v4, Docker (for Azurite) and the Azure CLI.

```bash
python3.12 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
cp local.settings.example.json local.settings.json
python3 data/generate.py                                     # data/sales.csv, 5,000 rows

# terminal 1 - the storage emulator
docker run --rm -p 10000:10000 -p 10001:10001 -p 10002:10002 \
  mcr.microsoft.com/azure-storage/azurite

# terminal 2 - the Functions host
func start

# terminal 3 - upload, then run the orchestration through the HTTP starter
export AZURE_STORAGE_CONNECTION_STRING="UseDevelopmentStorage=true"   # the emulator, not a secret
az storage container create -n uploads
az storage blob upload -c uploads -f data/sales.csv -n sales.csv --overwrite
python3 tools/run.py sales.csv
```

Event Grid cannot reach a laptop, so locally the blob trigger never fires. `tools/run.py`
calls `POST /api/process/sales.csv`, which starts the same orchestration, polls the status
URL and prints the result. Local result ([`evidence/local-orchestration.txt`](evidence/local-orchestration.txt)):
5,000 rows → 10 chunks → 4,976 valid, 24 invalid, revenue 1,801,501.76. A plain-Python pass
over the same CSV gives exactly the same three numbers. The 100,000-row file ran as 200
parallel chunks in 1.7 s.

## Deploy to Azure

These are the commands I ran (13 Dec 2026, France Central, group `rg-cc-a2-tinadallal`):

```bash
export RG=rg-cc-a2-tinadallal REGION=francecentral ST=stcca2tinadallal APP=func-cc-a2-tinadallal

az group create -n $RG -l $REGION --tags course=cloud-computing owner=tinadallal assignment=2
az storage account create -g $RG -n $ST -l $REGION --sku Standard_LRS --allow-blob-public-access false
az functionapp create -g $RG -n $APP --storage-account $ST \
  --flexconsumption-location $REGION --runtime python --runtime-version 3.12 \
  --instance-memory 2048 --disable-app-insights
az functionapp config appsettings set -g $RG -n $APP --settings \
  INPUT_CONTAINER=uploads SUMMARY_CONTAINER=summaries CHUNK_ROWS=500 DATA_CONNECTION=AzureWebJobsStorage

func azure functionapp publish $APP --python               # remote build on Linux

# Event Grid -> blob trigger (the webhook key exists only after the deploy)
KEY=$(az functionapp keys list -g $RG -n $APP --query systemKeys.blobs_extension -o tsv)
az eventgrid event-subscription create --name uploads \
  --source-resource-id $(az storage account show -g $RG -n $ST --query id -o tsv) \
  --endpoint "https://$APP.azurewebsites.net/runtime/webhooks/blobs?functionName=Host.Functions.on_upload&code=$KEY" \
  --included-event-types Microsoft.Storage.BlobCreated \
  --subject-begins-with /blobServices/default/containers/uploads/

# upload with my Entra ID login, not the account key
az role assignment create --assignee-object-id $(az ad signed-in-user show --query id -o tsv) \
  --assignee-principal-type User --role "Storage Blob Data Contributor" \
  --scope $(az storage account show -g $RG -n $ST --query id -o tsv)
az storage container create --account-name $ST -n uploads --auth-mode login
az storage blob upload --account-name $ST -c uploads -f data/sales.csv -n sales.csv --auth-mode login

az group delete -n $RG --yes --no-wait                     # after capturing evidence
```

**Blob trigger log** ([`evidence/azure-blobtrigger-log.txt`](evidence/azure-blobtrigger-log.txt)):
the 13 Dec deploy had `--disable-app-insights`, so on 14 Dec I redeployed with the same commands
but without that flag, uploaded `sales.csv` again, and queried the function's own log:
`Executing 'Functions.on_upload' (Reason='New blob detected(EventGrid): uploads/sales.csv')`,
then `started pipeline sales-csv-410fef52abc6`, 10 `process_chunk` executions overlapping within
0.8 s, and `summary written to summaries/sales.summary.json`. I deleted the group afterwards.

**Result in Azure** ([`evidence/azure-orchestration.txt`](evidence/azure-orchestration.txt),
[`evidence/azure-summary.json`](evidence/azure-summary.json)): blob uploaded at 12:03:46,
orchestration created 12:03:51, completed 12:03:54, summary written. That is about 8 s from
upload to summary, of which about 5 s is Event Grid delivery plus the trigger. Same numbers
as locally. The 100,000-row file ran as **200 chunks in 13 s**.

## Part C

### C.1 Cost

**Pricing source:** Azure Retail Prices API, `serviceName eq 'Functions'` / `'Storage'` /
`'Event Grid'`, France Central, **fetched 13 Dec 2026 12:37 UTC**, USD
([`evidence/prices.txt`](evidence/prices.txt)).

| Meter (Flex Consumption, on demand) | Price | Free per month |
|:--|--:|--:|
| Executions | $0.40 per million ($0.000004 per 10) | 250,000 |
| Execution time | $0.000026 per GB-s | 100,000 GB-s |
| Queue operations (LRS) | $0.004 per 10,000 | — |
| Table operations | $0.00036 per 10,000 | — |
| Blob writes / reads (Hot LRS) | $0.059 / $0.0047 per 10,000 | — |
| Blob storage (Hot LRS) | $0.0192 per GB-month | — |
| Event Grid operations | $0.60 per million | first 100,000 |

**What one 5,000-row file costs, measured:**

- **Executions ≈ 20.** One `on_upload`, one `split`, 10 `process_chunk`, one `write_summary`,
  and about 7 orchestrator episodes. The orchestrator is replayed each time a batch of
  results arrives; the history shows 6 distinct completion batches plus the start.
- **Execution time ≈ 7 GB-s.** From the orchestration history, the file is in flight
  for 3.32 s from `ExecutionStarted` 12:03:51.549 to `ExecutionCompleted` 12:03:54.868
  ([`evidence/azure-orchestration.txt`](evidence/azure-orchestration.txt)), on one 2 GB instance.
  I rounded that up to 3.5 s to cover the `on_upload` execution that runs before
  `ExecutionStarted`. A second Azure run on 14 Dec, logged with Application Insights
  ([`evidence/azure-blobtrigger-log.txt`](evidence/azure-blobtrigger-log.txt)), measured that
  part: `on_upload` took 615 ms, and the file was in flight for **4.04 s** from `Executing
  'Functions.on_upload'` (21:52:15.331) to the last orchestrator episode (21:52:19.368). So
  3.5 s is *not* conservative: at 4.04 s a file costs 8.07 GB-s, and the 1M-file compute line
  below becomes (8.07 M − 0.1 M) × $0.000026 ≈ **$207** instead of $179.40, a total of
  **≈ $290** instead of ≈ $262. The table keeps the first run's figure, so read it as about
  10 % low. Flex bills an *instance* while at least one execution runs on it, so ten activities running
  side by side on one instance are billed once: 3.5 s × 2 GB = 7 GB-s. Billing every activity
  as if alone would give 4.1 s of summed activity time × 2 GB ≈ 8.2 GB-s, so 7 is the right
  order.
- **Storage transactions ≈ 135.** This is the cost people forget: Durable Functions *is*
  storage traffic. Every activity is a message on a work-item queue, every result a message
  on a control queue, and the history is written to a table. From Azure Monitor
  ([`evidence/storage-transactions.txt`](evidence/storage-transactions.txt)), the minutes
  of my two runs (210 chunks in total) were about 1,500 queue, 220 table and 450 blob
  transactions above baseline. That is about 7 queue, 1 table and 2 blob operations per
  chunk, plus a fixed ~30 per file. For 10 chunks: ~90 queue + ~15 table + ~30 blob (~3 of
  them writes).
- **Idle polling, not per file.** With **no traffic at all**, the account still served
  66 queue + 12 table transactions per minute (12:16–12:36, after the instance scaled to
  zero): the platform watching the Durable task hub's queues for work. That is
  66 × 43,200 min = 2.85 M queue ops ($1.14) + 0.52 M table ops ($0.02) a month, before a
  single file arrives.

| | 100 files / month | 1,000,000 files / month |
|:--|--:|--:|
| Executions | 2,000 → free | 20 M − 0.25 M = 19.75 M × $0.40/M = **$7.90** |
| Execution time | 700 GB-s → free | 7 M − 0.1 M = 6.9 M GB-s × $0.000026 = **$179.40** |
| Queue ops | 9,000 → $0.004 | 90 M × $0.004/10K = **$36.00** |
| Table ops | 1,500 → ~$0 | 15 M × $0.00036/10K = **$0.54** |
| Blob writes / reads | 300 / 2,700 → $0.003 | 3 M → $17.70; 27 M → $12.69 = **$30.39** |
| Blob storage (input 384 KB + summary 3 KB per file, kept a month) | 0.04 GB → $0.001 | 387 GB × $0.0192 = **$7.43** |
| Event Grid events | 100 → free | 1 M − 0.1 M = 0.9 M × $0.60/M = **$0.54** |
| Idle task-hub polling | **$1.16** | (absorbed: instances are busy) |
| **Total per month** | **≈ $1.17** | **≈ $262** |

At 100 files a month the pipeline is effectively free, and **99 % of what it does cost is
idle polling, not work**. At a million files, compute time is 68 % of the bill, at about
$0.00026 per file.

### C.2 Cold start

**How I measured.** `GET /api/ping` does nothing but return `pong`, so its latency is pure
platform plus network. I timed requests with `curl -w` ([`tools/coldstart.sh`](tools/coldstart.sh))
after the app had been **idle for at least 35 minutes**, then again immediately. My laptop
sits behind the IE campus proxy, which already intercepted traffic in Assignments 1 and 3.
So I also measured **from inside Azure**: a throwaway container in the same region
([`tools/probe-from-azure.sh`](tools/probe-from-azure.sh), function key passed as a secure
environment variable). Every raw number is in [`evidence/coldstart.txt`](evidence/coldstart.txt).

| Round (UTC) | From | Idle before | First request | The rest |
|:--|:--|--:|--:|:--|
| 12:40 | Campus laptop | 35 min | **3.42 s** | 3.65 s, 3.93 s |
| 13:21 | **Azure (same region)** | 36 min | **3.51 s** | requests 2–5: 3.46, 3.35, 3.88, 3.14 s; 8 of 10 slow, only #6 and #10 fast |
| 13:21:59 | Campus laptop, right after | 0 | **0.20 s** | 0.16 s, 0.19 s |
| 13:57 | Campus laptop (the Azure probe failed: Docker Hub refused the pull) | 36 min | **3.54 s** | 3.66 s, 3.25 s |
| 12:44 (warm reference) | Azure | 4 min | 0.13 s | 8 of 10 between **0.05 and 0.13 s**; 2 at ~3 s |

**Result:** a cold request takes **3.4–3.5 s** (three independent rounds, one measured from
inside Azure), and a warm one **0.05–0.2 s**. The cold start costs about **3.3 s**.

**Why.** My code is a single `return`, so practically none of those 3.3 s is mine. On the first
request after idle, Flex Consumption has to:

1. take a worker from its pool and attach it to my app;
2. download and mount my deployment package from the app's blob container;
3. start the Functions host and load the extension bundle (here Durable Task *and* the blob
   extension, which also connect to the storage account);
4. start the Python worker and import my module, including `azure.durable_functions` and
   `azure.storage.blob`.

The pattern after waking is interesting. The 3-second responses do not stop after the first
request: for a minute or two, a fraction of requests still take about 3 s, even from inside
Azure (2 of 10 at 12:44, 8 of 10 at 13:21), while others take 50 ms. I read that as Flex
bringing up **more than one instance** as the app wakes. The HTTP, blob and Durable trigger
groups scale independently, and each new instance pays its own cold start, so some requests
land on an instance that is still starting. From the campus network the slow fraction was
higher (6 of 10 at 12:43), so the proxy may add variance of its own, but it is not the cause:
the same 3-second band appears in Azure-to-Azure traffic.

**An architectural change that removes it: always-ready instances.** Flex Consumption can keep
*n* instances per trigger group warm (`az functionapp scale config always-ready set
--settings blob=1 durable=1`). Their cost, at the prices in `evidence/prices.txt`:

- **Baseline:** $0.000004 per GB-s while idle. For one 2,048 MB instance that is
  2 GB × 2,592,000 s × $0.000004 = **$20.74 a month per group**. This pipeline's path needs two
  groups (blob trigger, Durable), so **$41.47 a month**. Executions on a warm instance are then
  billed at the lower always-ready rate ($0.000016 instead of $0.000026 per GB-s).
- **Cheaper variant:** at 512 MB per instance it would be $5.18 per group a month.

For *this* pipeline I would not buy it. Nobody waits on the response: a file's summary
appears about 8 s after upload, and 3.3 s of cold start is noise for a batch job whose input
arrives at unpredictable times. At 100 files a month it would multiply the bill about
36-fold ($1.17 → $42.64). It is worth paying for only where a person waits on the response, for
example the HTTP starter if it backed an interactive UI.

### C.3 Breaking point

**The first limit this design hits is cost, at about 0.9 million files a month, long before
any technical limit.**

Flex Consumption charges about $0.00019 of compute per file (20 executions × $0.0000004 +
7 GB-s × $0.000026). An always-on **Elastic Premium EP1** instance (1 vCPU, 3.5 GiB) costs
$0.185 + 3.5 × $0.0132 = $0.231 per hour = **$169 a month** at the prices in
`evidence/prices.txt`. The crossover is $169 / $0.00019 ≈ **890,000 files a month**,
about 0.34 files a second averaged over the month. Above that, paying per GB-second costs
more than renting the instance, and the work fits on one or two of them: each file keeps one
instance busy for about 3.5 s. The 1,000,000-files scenario is already past the line. Storage
costs are identical on both plans, so they don't move the crossover.

The first **technical** limit is the storage account behind the Durable task hub.

- A standard storage account is designed for about **20,000 requests per second**. Each file
  costs about 135 storage transactions, so the account saturates at 20,000 / 135 ≈
  **150 files/s** (about 390 M files a month if perfectly even; bursts hit it much sooner).
- Within that, every activity of every file goes through **one** work-item queue. A single
  queue is designed for about **2,000 messages/s**, which is 2,000 activities/s, or **200
  files/s** at 10 chunks each.
- Compute is not the constraint. Flex scales to 100 instances by default (up to 1,000), at
  `maxConcurrentActivityFunctions = 16` each. That is 1,600 activities in flight at a
  measured 0.45 s each in Azure ≈ 3,500 activities/s.

**Per file**, the design breaks on very large files rather than many files. My 5,000-row file
is 383,670 bytes (≈ 77 bytes a row), so a 1 GB file is about 1,000,000,000 / 77 ≈ 13 M rows,
which is about 26,000 chunks of 500 rows in **one** orchestration. Its history grows with
every chunk, and the orchestrator replays the whole history after every batch of results, so
the work grows quadratically. At that size I would fan out to sub-orchestrations of about
500 chunks each, or switch to a batch service.

### C.4 The same pipeline on AWS

Files land in an **S3** bucket, and an `ObjectCreated` notification goes to **Amazon
EventBridge**, the equivalent of Event Grid. An EventBridge rule starts an **AWS Step
Functions** state machine, which plays the Durable orchestrator. Its first step is a **Lambda**
that reads the object and returns byte ranges. A **Map** state then fans out one Lambda
invocation per range (Distributed Map, which reads the S3 object directly, scales to
thousands of parallel children). A final Lambda merges the per-chunk results and writes the
summary JSON back to S3. Configuration goes in Lambda environment variables or **SSM
Parameter Store**, and access is granted by IAM execution roles, not keys. Step Functions
keeps the orchestration state itself, so there is no equivalent of the task-hub storage
traffic; instead it charges per state transition.

## Evidence

| File | What it shows |
|:--|:--|
| `local-orchestration.txt` | Local runs (Azurite + `func start`): 5,000 and 100,000 rows; host log with overlapping chunk activities |
| `local-summary.json` | The summary written locally |
| `azure-orchestration.txt` | Azure: Event Grid-triggered runs, Durable history with all chunks scheduled at once, the event subscription |
| `azure-summary.json` | The summary written in Azure |
| `azure-blobtrigger-log.txt` | Second Azure run (14 Dec, with Application Insights): the blob-triggered `on_upload` log fired by Event Grid, every activity, the summary |
| `coldstart.txt` | Every latency measurement, from the campus laptop and from inside Azure |
| `prices.txt` | Retail prices used in C.1, with the fetch date |
| `storage-transactions.txt` | Azure Monitor transactions per minute: per-file cost and idle polling |

## AI use

I used Claude (Anthropic) through Claude Code as an assistant. It helped write the
function code and tooling, ran the local and Azure tests with me, and helped plan and structure this README. 
I reviewed the code, the design (fan-out pattern, byte-range splitting, idempotency) and the calculations.
Every number in Part C comes from my own measurements and the price fetch recorded in `evidence/`.
A final audit/fix pass of README and evidence consistency was done with an AI coding agent (Claude Code) on 14 Dec 2026.

## Sources

- Course labs: `session-07` (Flex Consumption setup, pricing formula) and `session-08`
  (Durable `fan_out` pattern, `run.py`, which `tools/run.py` adapts).
- Microsoft Learn: *Durable Functions fan-out/fan-in*; *Flex Consumption plan billing*;
  *Scalability targets for standard storage accounts* and *for Queue Storage*;
  *Blob trigger with Event Grid source*.
- AWS documentation: *Step Functions Distributed Map*, *S3 event notifications with
  EventBridge*.
