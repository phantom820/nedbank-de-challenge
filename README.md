# Nedbank DE Challenge — Pipeline

A PySpark + Delta Lake pipeline that ingests, transforms, and provisions customer, account, and transaction data across Bronze, Silver, and Gold layers.

---

## Pipeline Architecture

```
Bronze          Silver                    Gold
──────          ──────                    ────
Raw ingest  →   Type cast             →   dim_customers
+ timestamp     Dedup                     dim_accounts
                Normalise keys            fact_transactions
                Referential integrity
```

### Layer responsibilities

| Layer | Module | What it does |
|---|---|---|
| Bronze | `pipeline/ingest.py` | Reads raw CSV/JSONL, adds `ingested_at` timestamp, writes Delta |
| Silver | `pipeline/transform.py` | Type casts dates, deduplicates, normalises keys, validates referential integrity |
| Gold | `pipeline/provision.py` | Builds star schema with surrogate keys, derived fields, and final field selection |

---

## Repository Layout

```
nedbank-de-challenge/
├── Dockerfile
├── requirements.txt
├── pipeline/
│   ├── __init__.py
│   ├── run_all.py              # Entry point — do not rename
│   ├── ingest.py               # Bronze layer
│   ├── transform.py            # Silver layer
│   ├── provision.py            # Gold layer
│   └── stream_ingest.py        # Stage 3 only
├── schema/
│   └── v1/
│       ├── customers.json      # Schema definitions loaded at runtime
│       ├── accounts.json
│       └── transactions.json
├── config/
│   ├── pipeline_config.yaml
│   └── dq_rules.yaml           # Stage 2+
├── stream/
│   ├── .gitkeep
│   └── README.md
├── adr/
│   └── stage3_adr.md           # Stage 3 only
└── README.md
```

---

## Local Development

### 1. Place sample data

```bash
mkdir -p /tmp/test-data/input /tmp/test-data/config
cp ../sample_data/accounts_sample.csv        /tmp/test-data/input/accounts.csv
cp ../sample_data/transactions_sample.jsonl  /tmp/test-data/input/transactions.jsonl
cp ../sample_data/customers_sample.csv       /tmp/test-data/input/customers.csv
cp config/pipeline_config.yaml               /tmp/test-data/config/
```

### 2. Build the image

```bash
docker build -t my-submission:test .
```

### 3. Run the pipeline

```bash
docker run --rm \
  --network=none \
  --memory=2g --memory-swap=2g \
  --cpus=2 \
  --read-only \
  --tmpfs /tmp:rw,size=512m \
  -v /tmp/test-data:/data \
  my-submission:test

echo "Exit code: $?"
```

Exit code must be `0` for the scoring system to read your output.

### 4. Verify output

```bash
ls /tmp/test-data/output/bronze/
ls /tmp/test-data/output/silver/
ls /tmp/test-data/output/gold/
```

### 5. Run the test harness

```bash
bash run_tests.sh --stage 1 --data-dir /tmp/test-data --image my-submission:test
```

All 7 checks must pass before submitting.

---

## Schema Management

Schemas are externalised as JSON files under `schema/v1/`. The pipeline loads them at runtime via `load_schema(path)` which returns a PySpark `StructType`. No schemas are hardcoded in pipeline code.

When Stage 2 introduces data quality issues and new fields, schemas are versioned to `schema/v2/`.

---

## Key Design Decisions

- **Surrogate keys** use `xxhash64` — deterministic, collision-resistant at all data volumes, native PySpark function, no truncation.
- **Date fields** kept as `StringType` at Bronze to absorb Stage 2 mixed format injection. Parsed to `DateType` in Silver.
- **`amount`** kept as `StringType` at Bronze to absorb Stage 2 type mismatch injection. Cast to `DecimalType(18,2)` in Silver.
- **`merchant_subcategory`** absent from Stage 1 source — handled via `get_column_or_null()` helper so pipeline never fails on missing keys.
- **Referential integrity** checked in Silver — accounts with no matching customer are dropped before Gold provisioning.

---

## Resource Limits

| Resource | Limit |
|---|---|
| RAM | 2 GB hard ceiling |
| CPU | 2 vCPU — Spark runs on `local[2]` |
| Wall-clock time | 30 minutes |
| Network | None during execution |
| Writable paths | `/data/output/` and `/tmp` (512 MB, noexec) |

---

## Submission

```bash
git tag -a stage1-submission -m "Stage 1 submission"
git push origin stage1-submission
```

| Stage | Tag | Deadline |
|---|---|---|
| Stage 1 | `stage1-submission` | End of Day 7 |
| Stage 2 | `stage2-submission` | End of Day 14 |
| Stage 3 | `stage3-submission` | End of Day 21 |