# NetGuard Lead Qualification Pipeline

Enriches MDRP manufacturer contacts with drug portfolio data, therapeutic area classifications,
and Medicare Part D formulary presence — then scores and prioritizes each manufacturer by
their likely value as a formulary validation software prospect.

---

## What It Does

| Step | Action |
|------|--------|
| 0 | Load & filter `4Q2025-LabelerContacts.csv` (drops 13 terminated members → 826 active) |
| 1 | Query OpenFDA NDC directory for each manufacturer's active prescription drug portfolio |
| 2 | Classify each drug by ATC therapeutic area via RxNorm + RxClass APIs |
| 3 | Check CMS Medicare Part D formulary coverage for each drug |
| 4 | Score each manufacturer 0–100 across four dimensions |
| 5 | Output `netguard_leads_scored.csv` sorted by score descending |

---

## Prerequisites

```bash
pip install -r requirements.txt
```

**Python 3.10+** required (uses `X | Y` union type hints).

---

## API Keys & Data Files

### 1. OpenFDA API Key (Required)
Get a **free** key at: https://open.fda.gov/apis/authentication/

Without a key: 40 req/min, 1,000/day — not enough for 826 manufacturers.
With a key: 240 req/min, 120,000/day — sufficient.

### 2. CMS Part D Formulary File (Strongly Recommended)

Download the most recent quarterly Formulary file from:
https://www.cms.gov/research-statistics-data-and-systems/files-for-order/nonidentifiabledatafiles/prescriptiondrugplanformularypharmacynetworkandpricinginformationfiles

Look for the **"Formulary"** sub-file (not the pricing or pharmacy files).
It is a large CSV or pipe-delimited text file — download it once. The pipeline loads it into
a local SQLite database on first run, then reuses the DB on subsequent runs.

If you skip the CMS file, Part D scores will be 0 and `score_part_d` + `score_restrictions`
columns will always be 0 (total score capped at 50).

---

## Running the Pipeline

```bash
# Minimum — no CMS file (Part D scores will be 0):
python pipeline.py --api-key YOUR_KEY_HERE

# Full run with Part D data:
python pipeline.py --api-key YOUR_KEY_HERE --cms-file /path/to/formulary_file.csv

# Skip Part D entirely for a fast test run:
python pipeline.py --api-key YOUR_KEY_HERE --skip-cms

# Custom input file:
python pipeline.py --api-key YOUR_KEY_HERE --input /path/to/other_file.csv
```

---

## Outputs

| File | Description |
|------|-------------|
| `netguard_leads_scored.csv` | Final scored output, one row per manufacturer, sorted by `total_score` desc |
| `pipeline_log.txt` | API errors, no-match manufacturers, drugs with no RxNorm result |
| `cache/openfda_cache.json` | OpenFDA results cache (keyed by labeler name) |
| `cache/rxnorm_cache.json` | RxNorm RxCUI cache (keyed by generic drug name) |
| `cache/rxclass_cache.json` | RxClass ATC cache (keyed by RxCUI) |
| `cache/cms_formulary.db` | SQLite database of CMS formulary data |

**The pipeline is fully resumable.** All API results are cached to disk after every call.
If it crashes or is interrupted, re-run the same command and it picks up where it left off.

---

## Scoring Model

| Component | Max Pts | Signal |
|-----------|---------|--------|
| A — Active Rx Drug Count | 20 | Portfolio size |
| B — High-Value ATC Presence | 30 | Therapeutic area (oncology, GLP-1s, HIV antivirals, asthma biologics score highest) |
| C — Part D Formulary Presence | 30 | Formulary penetration → PBM rebate exposure |
| D — Restriction Complexity | 20 | Prior auth + step therapy → formulary compliance complexity |

**Priority Tiers:**
- **High** ≥ 70 pts
- **Medium** 40–69 pts
- **Low** < 40 pts
- **No Rx Products** — zero active prescription drugs found

---

## Output Columns

| Column | Description |
|--------|-------------|
| `labeler_code` | MDRP internal ID |
| `labeler_name` | Company name |
| `openfda_match_status` | Matched / Fuzzy matched / No match found |
| `active_rx_drug_count` | Active prescription drug count |
| `drug_brand_names` | Pipe-separated brand names |
| `drug_generic_names` | Pipe-separated generic names |
| `atc_level1_codes` | Pipe-separated ATC Level 1 codes (e.g. `L`, `A`) |
| `atc_level3_codes` | Pipe-separated ATC Level 3 codes (e.g. `L04A`) |
| `therapeutic_areas` | Pipe-separated human-readable ATC class names |
| `part_d_drug_count` | Drugs appearing in ≥1 Part D plan |
| `avg_tier_level` | Average formulary tier (1=preferred generic … 5=specialty) |
| `has_prior_auth` | True if any drug has prior authorization requirement |
| `has_step_therapy` | True if any drug has step therapy requirement |
| `has_quantity_limit` | True if any drug has quantity limits |
| `score_drug_count` | Component A (0–20) |
| `score_atc` | Component B (0–30) |
| `score_part_d` | Component C (0–30) |
| `score_restrictions` | Component D (0–20) |
| `total_score` | Sum (0–100) |
| `priority_tier` | High / Medium / Low / No Rx Products |
| `legal_contact_name` | From input file |
| `legal_contact_email` | From input file |
| `invoice_contact_name` | From input file |
| `invoice_contact_email` | From input file |
| `technical_contact_name` | From input file |
| `technical_contact_email` | From input file |

---

## Runtime Estimates

| Step | Estimated Time |
|------|---------------|
| Step 1 (OpenFDA) | ~45–90 min for 826 manufacturers (with API key, cold cache) |
| Step 2 (RxNorm) | ~20–40 min for unique generics (cold cache) |
| Step 3 (CMS SQLite) | ~5 min (after initial CSV → SQLite import, ~10–20 min first time) |
| **Total (cold)** | **~90–150 min** |
| **Total (warm cache)** | **~2–5 min** |

Both APIs are rate-limited. The pipeline sleeps between calls and backs off on errors automatically.

---

## Troubleshooting

**"No match found" manufacturers:** Check `pipeline_log.txt`. These need manual verification — the company may use a DBA name or be a holding company with no direct FDA registrations.

**CMS column mapping failed:** The CMS formulary file format changes quarterly. Check the log for the detected column mapping and open a GitHub issue with the header row if it fails to detect.

**RxNorm timeouts:** The NLM API occasionally has outages. Re-run the same command — the cache means you won't re-fetch what was already retrieved.
