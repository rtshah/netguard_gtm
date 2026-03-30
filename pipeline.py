#!/usr/bin/env python3
"""
NetGuard Lead Qualification Pipeline
Enriches MDRP manufacturer contacts with drug portfolio data, therapeutic areas,
and Medicare Part D formulary presence, then scores and prioritizes them.

Usage:
    python pipeline.py --api-key YOUR_OPENFDA_KEY [--cms-file path/to/formulary.csv]

Get a free OpenFDA API key at: https://open.fda.gov/apis/authentication/
"""

import argparse
import csv
import json
import logging
import os
import re
import sqlite3
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime
from pathlib import Path

import pandas as pd
import requests
from tqdm import tqdm

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
BASE_DIR = Path(__file__).parent
CACHE_DIR = BASE_DIR / "cache"
CACHE_DIR.mkdir(exist_ok=True)

OPENFDA_CACHE_FILE = CACHE_DIR / "openfda_cache.json"
RXNORM_CACHE_FILE = CACHE_DIR / "rxnorm_cache.json"
RXCLASS_CACHE_FILE = CACHE_DIR / "rxclass_cache.json"
CMS_DB_FILE = CACHE_DIR / "cms_formulary.db"
LOG_FILE = BASE_DIR / "pipeline_log.txt"
OUTPUT_FILE = BASE_DIR / "netguard_leads_scored.csv"

OPENFDA_BASE = "https://api.fda.gov/drug/ndc.json"
RXNORM_BASE = "https://rxnav.nlm.nih.gov/REST"

# Thread safety for concurrent cache writes in Step 2
_rxnorm_lock = threading.Lock()
_rxclass_lock = threading.Lock()

# Number of parallel workers for RxNorm/RxClass lookups (NLM has no rate limit)
RXNORM_WORKERS = 8

# Rate-limit buffers.
# Unauthenticated OpenFDA: 40 req/min → 1.5 s minimum; we use 2.0 s for safety.
# Authenticated OpenFDA:   240 req/min → 0.25 s; we use 0.35 s.
# RxNorm/RxClass: NLM has no published rate limit; 0.1 s is polite and fast.
OPENFDA_SLEEP_UNAUTH = 2.0
OPENFDA_SLEEP_AUTH = 0.35
RXNORM_SLEEP = 0.1

LEGAL_SUFFIXES = [
    r"\bLLC\b", r"\bINC\b", r"\bCORP\b", r"\bLTD\b", r"\bCO\b",
    r"\bAND SONS\b", r"\bCOMPANY\b", r"\bINCORPORATED\b", r"\bLIMITED\b",
    r"\bPHARMACEUTICALS\b", r"\bPHARMACEUTICAL\b", r"\bLABORATORIES\b",
    r"\bLABORATORY\b", r"\bLABS\b",
    # trailing conjunctions/prepositions left after suffix removal
    r"\bAND\b$", r"\bTHE\b$", r"\bOF\b$",
]

SKIP_WORDS = {"THE", "AND", "OF", "A", "AN"}

# ATC Level 1 scoring tiers
HIGH_VALUE_ATC = {"L", "A", "J", "R"}
MEDIUM_VALUE_ATC = {"C", "N", "B"}
LOW_VALUE_ATC = {"D", "M", "G", "H"}

# ---------------------------------------------------------------------------
# Logging setup
# ---------------------------------------------------------------------------
def setup_logging():
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(message)s",
        handlers=[
            logging.FileHandler(LOG_FILE, mode="a"),
            logging.StreamHandler(sys.stdout),
        ],
    )
    return logging.getLogger(__name__)


logger = setup_logging()


# ---------------------------------------------------------------------------
# Cache helpers
# ---------------------------------------------------------------------------
def load_cache(path: Path) -> dict:
    if path.exists():
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f)
    return {}


def save_cache(path: Path, data: dict):
    with open(path, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)


# ---------------------------------------------------------------------------
# HTTP retry helper
# ---------------------------------------------------------------------------
def get_with_retry(url: str, params: dict = None, max_retries: int = 3,
                   initial_wait: float = 2.0) -> dict | None:
    wait = initial_wait
    for attempt in range(max_retries + 1):
        try:
            resp = requests.get(url, params=params, timeout=30)
            if resp.status_code == 200:
                return resp.json()
            elif resp.status_code == 429:
                retry_after = float(resp.headers.get("Retry-After", wait))
                logger.warning(f"Rate limited on {url}. Waiting {retry_after}s")
                time.sleep(retry_after)
                wait = retry_after * 2
                continue
            elif resp.status_code in (500, 502, 503, 504):
                if attempt < max_retries:
                    logger.warning(f"HTTP {resp.status_code} on {url}, retry {attempt+1} in {wait}s")
                    time.sleep(wait)
                    wait *= 2
                    continue
                else:
                    logger.error(f"HTTP {resp.status_code} after {max_retries} retries: {url}")
                    return None
            elif resp.status_code == 404:
                return None
            else:
                logger.warning(f"HTTP {resp.status_code} on {url}")
                return None
        except requests.RequestException as e:
            if attempt < max_retries:
                logger.warning(f"Request error on {url}: {e}. Retry {attempt+1} in {wait}s")
                time.sleep(wait)
                wait *= 2
            else:
                logger.error(f"Request failed after {max_retries} retries: {url} — {e}")
                return None
    return None


# ---------------------------------------------------------------------------
# NDC normalization
# ---------------------------------------------------------------------------
def normalize_ndc(ndc: str) -> str | None:
    """
    Convert any NDC format to 11-digit zero-padded (5-4-2 = labeler-product-package).
    Handles: hyphens, 10-digit, 11-digit, leading-zero-stripped variants.
    """
    if not ndc:
        return None
    raw = str(ndc).strip()
    parts = raw.split("-")
    if len(parts) == 3:
        labeler, product, package = parts
        return labeler.zfill(5) + product.zfill(4) + package.zfill(2)
    elif len(parts) == 2:
        # Could be 5-4, 4-4-2, etc. — ambiguous; try common 5-4 + package stripped
        labeler, product = parts
        return labeler.zfill(5) + product.zfill(4) + "00"
    else:
        digits = re.sub(r"\D", "", raw)
        if len(digits) == 11:
            return digits
        elif len(digits) == 10:
            # FDA format: could be 4-4-2 or 5-3-2 or 5-4-1
            # Most common conversion: pad labeler segment to 5 digits
            return "0" + digits
        elif len(digits) == 9:
            return "00" + digits
        else:
            return digits.zfill(11)


# ---------------------------------------------------------------------------
# Step 0 — Load and filter CSV
# ---------------------------------------------------------------------------
def load_manufacturers(csv_path: str) -> pd.DataFrame:
    logger.info(f"Loading {csv_path}")
    df = pd.read_csv(csv_path, encoding="latin1", dtype=str)
    original_count = len(df)

    # Filter out terminated members
    terminated_mask = df["Termination Date"].notna() & (df["Termination Date"].str.strip() != "")
    terminated_count = terminated_mask.sum()
    df = df[~terminated_mask].copy()
    logger.info(f"Loaded {original_count} rows. Removed {terminated_count} terminated. {len(df)} active.")

    df = df.reset_index(drop=True)
    return df


def extract_contacts(row: pd.Series) -> dict:
    return {
        "legal_contact_name": str(row.get("Legal Contact Name", "") or "").strip(),
        "legal_contact_email": str(row.get("Legal Email", "") or "").strip(),
        "invoice_contact_name": str(row.get("Invoice Contact", "") or "").strip(),
        "invoice_contact_email": str(row.get("Invoice Email", "") or "").strip(),
        "technical_contact_name": str(row.get("Technical Name", "") or "").strip(),
        "technical_contact_email": str(row.get("Technical Email", "") or "").strip(),
    }


# ---------------------------------------------------------------------------
# Step 1 — OpenFDA drug portfolio lookup
# ---------------------------------------------------------------------------
def strip_legal_suffixes(name: str) -> str:
    cleaned = name.upper()
    cleaned = re.sub(r"[.,;:!?\"'()\[\]{}]", " ", cleaned)
    for pattern in LEGAL_SUFFIXES:
        cleaned = re.sub(pattern, "", cleaned, flags=re.IGNORECASE)
    return re.sub(r"\s+", " ", cleaned).strip()


def first_words_query(name: str, n: int = 3) -> str:
    words = re.sub(r"[^A-Za-z0-9 ]", " ", name).split()
    significant = [w for w in words if w.upper() not in SKIP_WORDS]
    return " ".join(significant[:n])


def query_openfda(name: str, api_key: str) -> tuple[list[dict], str]:
    """
    Returns (list_of_drug_records, match_status).
    match_status: 'Matched' | 'Fuzzy matched' | 'No match found'
    """
    sleep_interval = OPENFDA_SLEEP_AUTH if api_key else OPENFDA_SLEEP_UNAUTH

    def fetch_all(search_name: str) -> list[dict]:
        products = []
        skip = 0
        limit = 100
        # Do NOT pre-encode the name — requests handles URL encoding,
        # and double-encoding breaks phrase searches.
        while True:
            params = {
                "search": f'labeler_name:"{search_name}"',
                "limit": limit,
                "skip": skip,
            }
            if api_key:
                params["api_key"] = api_key
            data = get_with_retry(OPENFDA_BASE, params=params)
            if not data or "results" not in data:
                break
            batch = data["results"]
            products.extend(batch)
            total = data.get("meta", {}).get("results", {}).get("total", 0)
            skip += limit
            if skip >= total or len(batch) == 0:
                break
            time.sleep(sleep_interval)   # respect rate limit on pagination too
        return products

    # Tier 1: exact
    results = fetch_all(name)
    if results:
        return results, "Matched"

    # Tier 2: stripped
    stripped = strip_legal_suffixes(name)
    if stripped and stripped.upper() != name.upper():
        results = fetch_all(stripped)
        if results:
            return results, "Fuzzy matched"

    # Tier 3: first 3 significant words
    first_words = first_words_query(name)
    if first_words and first_words.upper() != stripped.upper():
        results = fetch_all(first_words)
        if results:
            return results, "Fuzzy matched"

    return [], "No match found"


def filter_drug_products(products: list[dict]) -> list[dict]:
    """Remove discontinued and OTC products."""
    filtered = []
    for p in products:
        mkt_status = (p.get("marketing_status") or "").upper()
        prod_type = (p.get("product_type") or "").upper()
        if "DISCONTINUED" in mkt_status:
            continue
        if prod_type == "OTC" or "OVER THE COUNTER" in prod_type:
            continue
        filtered.append(p)
    return filtered


def extract_drug_fields(product: dict) -> dict:
    openfda = product.get("openfda", {})
    brand_names = openfda.get("brand_name", []) or product.get("brand_name", []) or []
    if isinstance(brand_names, str):
        brand_names = [brand_names]
    brand_name = brand_names[0] if brand_names else (product.get("brand_name") or "")

    generic_name = (product.get("generic_name") or "").strip()

    ndc_raw = product.get("product_ndc") or ""
    ndc_normalized = normalize_ndc(ndc_raw)

    pharm_class = product.get("pharm_class") or openfda.get("pharm_class", [])
    if isinstance(pharm_class, list):
        pharm_class = "; ".join(pharm_class)

    route = product.get("route") or openfda.get("route", [])
    if isinstance(route, list):
        route = ", ".join(route)

    return {
        "brand_name": brand_name,
        "generic_name": generic_name,
        "product_ndc_raw": ndc_raw,
        "product_ndc": ndc_normalized,
        "product_type": product.get("product_type", ""),
        "marketing_status": product.get("marketing_status", ""),
        "pharm_class": pharm_class,
        "route": route,
    }


def fetch_manufacturer_drugs(labeler_name: str, api_key: str,
                              cache: dict) -> tuple[list[dict], str]:
    cache_key = labeler_name.upper().strip()
    if cache_key in cache:
        cached = cache[cache_key]
        return cached["drugs"], cached["status"]

    raw_products, status = query_openfda(labeler_name, api_key)
    filtered = filter_drug_products(raw_products)
    drugs = [extract_drug_fields(p) for p in filtered]

    cache[cache_key] = {"drugs": drugs, "status": status}
    save_cache(OPENFDA_CACHE_FILE, cache)
    return drugs, status


# ---------------------------------------------------------------------------
# Step 2 — RxNorm / RxClass ATC classification
# ---------------------------------------------------------------------------
def get_rxcui(drug_name: str, cache: dict) -> str | None:
    key = drug_name.strip().lower()
    with _rxnorm_lock:
        if key in cache:
            return cache[key]

    # Primary lookup
    params = {"name": drug_name, "search": "1"}
    data = get_with_retry(f"{RXNORM_BASE}/rxcui.json", params=params)
    time.sleep(RXNORM_SLEEP)

    rxcui = None
    if data:
        id_group = data.get("idGroup", {})
        rxcui_list = id_group.get("rxnormId", [])
        if rxcui_list:
            rxcui = rxcui_list[0]

    if not rxcui:
        # Fallback: approximate match
        params2 = {"term": drug_name, "maxEntries": "1"}
        data2 = get_with_retry(f"{RXNORM_BASE}/approximateTerm.json", params=params2)
        time.sleep(RXNORM_SLEEP)
        if data2:
            candidates = data2.get("approximateGroup", {}).get("candidate", [])
            if candidates:
                rxcui = candidates[0].get("rxcui")

    if not rxcui:
        logger.warning(f"RxNorm: No match for drug '{drug_name}'")

    with _rxnorm_lock:
        cache[key] = rxcui
        save_cache(RXNORM_CACHE_FILE, cache)
    return rxcui


def _atc_level_from_length(n: int) -> int:
    """Map ATC code length to ATC hierarchy level (1-5)."""
    return {1: 1, 3: 2, 4: 3, 5: 4, 7: 5}.get(n, 0)


def get_atc_classes(rxcui: str, cache: dict) -> list[dict]:
    with _rxclass_lock:
        if rxcui in cache:
            return cache[rxcui]

    params = {"rxcui": rxcui, "relaSource": "ATC"}
    data = get_with_retry(f"{RXNORM_BASE}/rxclass/class/byRxcui.json", params=params)
    time.sleep(RXNORM_SLEEP)

    classes = []
    seen_codes = set()
    if data:
        drug_class_list = data.get("rxclassDrugInfoList", {}).get("rxclassDrugInfo", [])
        for entry in drug_class_list:
            rxclass_info = entry.get("rxclassMinConceptItem", {})
            class_id = rxclass_info.get("classId", "")
            class_name = rxclass_info.get("className", "")
            if not class_id:
                continue

            # RxClass usually returns only the most-specific ATC code (e.g. L01FF).
            # We derive all parent levels from it so scoring can reference Level 1 and 3.
            # ATC structure: 1 char (L1), 3 chars (L2), 4 chars (L3), 5 chars (L4), 7 chars (L5)
            full_code = class_id
            segment_lengths = [n for n in [1, 3, 4, 5, 7] if n <= len(full_code)]
            for seg_len in segment_lengths:
                parent_code = full_code[:seg_len]
                if parent_code not in seen_codes:
                    seen_codes.add(parent_code)
                    atc_level = _atc_level_from_length(seg_len)
                    entry_name = class_name if seg_len == len(full_code) else parent_code
                    classes.append({
                        "classId": parent_code,
                        "className": entry_name,
                        "atcLevel": atc_level,
                    })

    with _rxclass_lock:
        cache[rxcui] = classes
        save_cache(RXCLASS_CACHE_FILE, cache)
    return classes


def classify_drugs(drug_list: list[dict], rxnorm_cache: dict,
                   rxclass_cache: dict) -> dict:
    """Return aggregated ATC info across all drugs for a manufacturer."""
    atc_level1 = set()
    atc_level3 = set()
    therapeutic_areas = set()

    unique_generics = {d["generic_name"] for d in drug_list if d["generic_name"]}

    for generic_name in unique_generics:
        rxcui = get_rxcui(generic_name, rxnorm_cache)
        if not rxcui:
            continue
        atc_list = get_atc_classes(rxcui, rxclass_cache)
        for entry in atc_list:
            code = entry["classId"]
            name = entry["className"]
            lvl = entry["atcLevel"]
            if lvl == 1:
                atc_level1.add(code)
                therapeutic_areas.add(name)
            elif lvl == 3:
                atc_level3.add(code)
                therapeutic_areas.add(name)

    return {
        "atc_level1_codes": sorted(atc_level1),
        "atc_level3_codes": sorted(atc_level3),
        "therapeutic_areas": sorted(therapeutic_areas),
    }


# ---------------------------------------------------------------------------
# Step 3 — CMS Medicare Part D Formulary
# ---------------------------------------------------------------------------
def setup_cms_db(cms_file_path: str) -> sqlite3.Connection:
    """Load CMS formulary CSV into SQLite with NDC index."""
    logger.info(f"Loading CMS formulary file: {cms_file_path}")
    conn = sqlite3.connect(str(CMS_DB_FILE))
    cur = conn.cursor()

    cur.execute("SELECT count(*) FROM sqlite_master WHERE type='table' AND name='formulary'")
    if cur.fetchone()[0] > 0:
        logger.info("CMS formulary already loaded in SQLite — skipping import.")
        return conn

    logger.info("Importing CMS formulary into SQLite (this may take a few minutes)...")

    # Detect delimiter and relevant columns
    with open(cms_file_path, "r", encoding="latin1") as f:
        sample = f.read(4096)
    delimiter = "," if sample.count(",") > sample.count("|") else "|"

    cur.execute("""
        CREATE TABLE IF NOT EXISTS formulary (
            ndc TEXT,
            tier_level_value INTEGER,
            prior_auth INTEGER,
            step_therapy INTEGER,
            quantity_limit INTEGER
        )
    """)

    col_map = {
        "ndc": None,
        "tier_level_value": None,
        "prior_auth": None,
        "step_therapy": None,
        "quantity_limit": None,
    }

    inserted = 0
    with open(cms_file_path, "r", encoding="latin1") as f:
        reader = csv.DictReader(f, delimiter=delimiter)
        headers_lower = {h.lower().strip(): h for h in (reader.fieldnames or [])}

        # Map column names flexibly
        for our_col in col_map:
            for variant in [our_col, our_col.replace("_", ""), our_col.upper()]:
                if variant.lower() in headers_lower:
                    col_map[our_col] = headers_lower[variant.lower()]
                    break

        # Fallback: search for partial matches
        if not col_map["ndc"]:
            for h in headers_lower:
                if "ndc" in h:
                    col_map["ndc"] = headers_lower[h]
                    break
        if not col_map["tier_level_value"]:
            for h in headers_lower:
                if "tier" in h:
                    col_map["tier_level_value"] = headers_lower[h]
                    break
        if not col_map["prior_auth"]:
            for h in headers_lower:
                if "prior" in h or "pa" == h.strip():
                    col_map["prior_auth"] = headers_lower[h]
                    break
        if not col_map["step_therapy"]:
            for h in headers_lower:
                if "step" in h:
                    col_map["step_therapy"] = headers_lower[h]
                    break
        if not col_map["quantity_limit"]:
            for h in headers_lower:
                if "quantity" in h or "ql" == h.strip():
                    col_map["quantity_limit"] = headers_lower[h]
                    break

        logger.info(f"CMS column mapping: {col_map}")
        if not col_map["ndc"]:
            raise ValueError("Could not find NDC column in CMS formulary file.")

        batch = []
        for row in reader:
            raw_ndc = row.get(col_map["ndc"], "") or ""
            ndc = normalize_ndc(raw_ndc.strip())
            if not ndc:
                continue

            def safe_int(col_name):
                if not col_name or not col_map.get(col_name):
                    return 0
                val = (row.get(col_map[col_name]) or "").strip().upper()
                if val in ("Y", "YES", "TRUE", "1"):
                    return 1
                try:
                    return int(float(val))
                except (ValueError, TypeError):
                    return 0

            tier = safe_int("tier_level_value")
            pa = safe_int("prior_auth")
            st = safe_int("step_therapy")
            ql = safe_int("quantity_limit")

            batch.append((ndc, tier, pa, st, ql))
            inserted += 1
            if len(batch) >= 50000:
                cur.executemany("INSERT INTO formulary VALUES (?,?,?,?,?)", batch)
                conn.commit()
                batch = []
                logger.info(f"  Imported {inserted:,} rows...")

        if batch:
            cur.executemany("INSERT INTO formulary VALUES (?,?,?,?,?)", batch)
            conn.commit()

    logger.info(f"CMS import complete: {inserted:,} rows. Creating index...")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_formulary_ndc ON formulary(ndc)")
    conn.commit()
    logger.info("Index created.")
    return conn


def query_formulary(ndc: str, conn: sqlite3.Connection) -> list[tuple]:
    if not ndc:
        return []
    cur = conn.cursor()
    cur.execute(
        "SELECT tier_level_value, prior_auth, step_therapy, quantity_limit FROM formulary WHERE ndc=?",
        (ndc,),
    )
    return cur.fetchall()


def compute_part_d_stats(drug_list: list[dict], conn: sqlite3.Connection) -> dict:
    """Aggregate Part D formulary stats across all drugs for a manufacturer."""
    part_d_drug_count = 0
    specialty_tier_drug_count = 0
    tier_levels = []
    any_prior_auth = False
    any_step_therapy = False
    any_quantity_limit = False

    seen_ndcs = set()
    for drug in drug_list:
        ndc = drug.get("product_ndc")
        if not ndc or ndc in seen_ndcs:
            continue
        seen_ndcs.add(ndc)

        rows = query_formulary(ndc, conn)
        if rows:
            part_d_drug_count += 1
            ndc_has_specialty = False
            for tier, pa, st, ql in rows:
                if tier and tier > 0:
                    tier_levels.append(tier)
                if tier == 5:
                    ndc_has_specialty = True
                if pa:
                    any_prior_auth = True
                if st:
                    any_step_therapy = True
                if ql:
                    any_quantity_limit = True
            if ndc_has_specialty:
                specialty_tier_drug_count += 1

    avg_tier = round(sum(tier_levels) / len(tier_levels), 2) if tier_levels else 0.0

    return {
        "part_d_drug_count": part_d_drug_count,
        "specialty_tier_drug_count": specialty_tier_drug_count,
        "avg_tier_level": avg_tier,
        "has_prior_auth": any_prior_auth,
        "has_step_therapy": any_step_therapy,
        "has_quantity_limit": any_quantity_limit,
    }


# ---------------------------------------------------------------------------
# Step 4 — Scoring
# ---------------------------------------------------------------------------
def score_drug_count(count: int) -> int:
    if count == 0:
        return 0
    elif count <= 2:
        return 5
    elif count <= 5:
        return 10
    elif count <= 10:
        return 15
    else:
        return 20


def score_atc(atc_level1_codes: list[str]) -> int:
    codes = set(atc_level1_codes)
    if codes & HIGH_VALUE_ATC:
        return 30
    elif codes & MEDIUM_VALUE_ATC:
        return 20
    elif codes & LOW_VALUE_ATC:
        return 5
    else:
        return 0


def score_part_d(part_d_drug_count: int) -> int:
    if part_d_drug_count >= 5:
        return 30
    elif part_d_drug_count >= 2:
        return 20
    elif part_d_drug_count == 1:
        return 10
    else:
        return 0


def score_specialty_tier(specialty_tier_drug_count: int) -> int:
    """Component D: Specialty Tier Presence (0–20 pts)."""
    if specialty_tier_drug_count >= 3:
        return 20
    elif specialty_tier_drug_count >= 1:
        return 10
    else:
        return 0


def assign_priority_tier(total_score: int, no_rx: bool) -> str:
    if no_rx:
        return "No Rx Products"
    elif total_score >= 70:
        return "High"
    elif total_score >= 40:
        return "Medium"
    else:
        return "Low"


# ---------------------------------------------------------------------------
# Step 5 — Main pipeline orchestration
# ---------------------------------------------------------------------------
def run_pipeline(csv_path: str, api_key: str, cms_file: str | None):
    start_time = datetime.now()
    logger.info(f"=== NetGuard Pipeline started at {start_time} ===")

    # Load caches
    openfda_cache = load_cache(OPENFDA_CACHE_FILE)
    rxnorm_cache = load_cache(RXNORM_CACHE_FILE)
    rxclass_cache = load_cache(RXCLASS_CACHE_FILE)
    logger.info(f"Cache sizes — OpenFDA: {len(openfda_cache)}, RxNorm: {len(rxnorm_cache)}, RxClass: {len(rxclass_cache)}")

    # Step 0
    df = load_manufacturers(csv_path)

    # CMS DB connection (optional — skip if no file provided)
    cms_conn = None
    if cms_file and os.path.exists(cms_file):
        try:
            cms_conn = setup_cms_db(cms_file)
        except Exception as e:
            logger.error(f"Failed to load CMS file: {e}. Part D scoring will be skipped.")
    elif cms_file:
        logger.warning(f"CMS file not found at '{cms_file}'. Part D scoring will be skipped.")
    else:
        logger.info("No CMS file provided. Part D scoring will output zeros.")

    results = []

    # -----------------------------------------------------------------------
    # Step 1 — Drug portfolio
    # -----------------------------------------------------------------------
    logger.info("Step 1: Fetching drug portfolios from OpenFDA...")
    no_match_list = []
    no_rx_list = []

    openfda_inter_sleep = OPENFDA_SLEEP_AUTH if api_key else OPENFDA_SLEEP_UNAUTH
    step1_results = {}
    for _, row in tqdm(df.iterrows(), total=len(df), desc="OpenFDA lookup"):
        labeler_code = str(row.get("Labeler Code", "") or "").strip()
        labeler_name = str(row.get("Labeler Name", "") or "").strip()

        cache_key = labeler_name.upper().strip()
        already_cached = cache_key in openfda_cache

        drugs, status = fetch_manufacturer_drugs(labeler_name, api_key, openfda_cache)

        # Throttle between manufacturers even when result came from cache
        # (cache hits are near-instant and could cause a burst on the next
        # cache-miss request that follows immediately).
        if not already_cached:
            time.sleep(openfda_inter_sleep)

        if status == "No match found":
            no_match_list.append(f"{labeler_code} | {labeler_name}")

        if not drugs and status == "No match found":
            step1_results[labeler_code] = {
                "drugs": [], "status": "No match found", "flag": "OpenFDA: No match found"
            }
        elif not drugs:
            no_rx_list.append(f"{labeler_code} | {labeler_name}")
            step1_results[labeler_code] = {
                "drugs": [], "status": status, "flag": "No active Rx products"
            }
        else:
            step1_results[labeler_code] = {
                "drugs": drugs, "status": status, "flag": None
            }

    logger.info(f"OpenFDA: {len(no_match_list)} no-match manufacturers, {len(no_rx_list)} with no active Rx products")
    if no_match_list:
        logger.info("No-match manufacturers:\n  " + "\n  ".join(no_match_list))
    if no_rx_list:
        logger.info("No active Rx products:\n  " + "\n  ".join(no_rx_list[:20]))

    # -----------------------------------------------------------------------
    # Step 2 — ATC classification
    # -----------------------------------------------------------------------
    logger.info("Step 2: Classifying drugs via RxNorm/RxClass...")

    # Collect all unique generic names across all manufacturers
    all_generics = set()
    for code, info in step1_results.items():
        for drug in info["drugs"]:
            g = drug.get("generic_name", "").strip()
            if g:
                all_generics.add(g)

    logger.info(f"Unique generic names to classify: {len(all_generics)}")
    logger.info(f"Using {RXNORM_WORKERS} parallel workers for RxNorm/RxClass lookups")

    def classify_one(generic_name: str) -> tuple[str, list[dict]]:
        rxcui = get_rxcui(generic_name, rxnorm_cache)
        if rxcui:
            atc_list = get_atc_classes(rxcui, rxclass_cache)
            return generic_name, atc_list
        return generic_name, []

    generic_to_atc = {}
    sorted_generics = sorted(all_generics)
    with ThreadPoolExecutor(max_workers=RXNORM_WORKERS) as executor:
        futures = {executor.submit(classify_one, g): g for g in sorted_generics}
        with tqdm(total=len(sorted_generics), desc="RxNorm/RxClass lookup") as pbar:
            for future in as_completed(futures):
                name, atc_list = future.result()
                if atc_list:
                    generic_to_atc[name] = atc_list
                pbar.update(1)

    # -----------------------------------------------------------------------
    # Step 3 — Part D formulary
    # -----------------------------------------------------------------------
    logger.info("Step 3: Checking Part D formulary coverage...")

    # -----------------------------------------------------------------------
    # Assemble final results
    # -----------------------------------------------------------------------
    logger.info("Assembling final results and computing scores...")

    for _, row in tqdm(df.iterrows(), total=len(df), desc="Scoring"):
        labeler_code = str(row.get("Labeler Code", "") or "").strip()
        labeler_name = str(row.get("Labeler Name", "") or "").strip()
        contacts = extract_contacts(row)

        info = step1_results.get(labeler_code, {"drugs": [], "status": "No match found", "flag": "OpenFDA: No match found"})
        drugs = info["drugs"]
        match_status = info["status"]
        flag = info["flag"]

        # Aggregate brand/generic names
        brand_names = sorted(set(d["brand_name"] for d in drugs if d["brand_name"]))
        generic_names = sorted(set(d["generic_name"] for d in drugs if d["generic_name"]))
        active_rx_count = len(drugs)

        # ATC classification for this manufacturer
        atc_level1 = set()
        atc_level3 = set()
        therapeutic_areas = set()
        for drug in drugs:
            g = drug.get("generic_name", "").strip()
            atc_list = generic_to_atc.get(g, [])
            for entry in atc_list:
                code = entry["classId"]
                name = entry["className"]
                lvl = entry["atcLevel"]
                if lvl == 1:
                    atc_level1.add(code)
                elif lvl == 3:
                    atc_level3.add(code)
                # Only include className in therapeutic_areas when it is a real
                # descriptive label (not a placeholder equal to the code itself).
                if name and name != code:
                    therapeutic_areas.add(name)

        # Part D stats
        if cms_conn and drugs:
            part_d_stats = compute_part_d_stats(drugs, cms_conn)
        else:
            part_d_stats = {
                "part_d_drug_count": 0,
                "specialty_tier_drug_count": 0,
                "avg_tier_level": 0.0,
                "has_prior_auth": False,
                "has_step_therapy": False,
                "has_quantity_limit": False,
            }

        no_rx = (active_rx_count == 0)

        # Scoring
        s_drug_count = score_drug_count(active_rx_count)
        s_atc = score_atc(list(atc_level1))
        s_part_d = score_part_d(part_d_stats["part_d_drug_count"])
        s_specialty_tier = score_specialty_tier(part_d_stats["specialty_tier_drug_count"])
        total_score = s_drug_count + s_atc + s_part_d + s_specialty_tier
        priority_tier = assign_priority_tier(total_score, no_rx)

        results.append({
            "labeler_code": labeler_code,
            "labeler_name": labeler_name,
            "openfda_match_status": match_status,
            "active_rx_drug_count": active_rx_count,
            "drug_brand_names": " | ".join(brand_names),
            "drug_generic_names": " | ".join(generic_names),
            "atc_level1_codes": " | ".join(sorted(atc_level1)),
            "atc_level3_codes": " | ".join(sorted(atc_level3)),
            "therapeutic_areas": " | ".join(sorted(therapeutic_areas)),
            "part_d_drug_count": part_d_stats["part_d_drug_count"],
            "specialty_tier_drug_count": part_d_stats["specialty_tier_drug_count"],
            "avg_tier_level": part_d_stats["avg_tier_level"],
            "has_prior_auth": part_d_stats["has_prior_auth"],
            "has_step_therapy": part_d_stats["has_step_therapy"],
            "has_quantity_limit": part_d_stats["has_quantity_limit"],
            "score_drug_count": s_drug_count,
            "score_atc": s_atc,
            "score_part_d": s_part_d,
            "score_specialty_tier": s_specialty_tier,
            "total_score": total_score,
            "priority_tier": priority_tier,
            **contacts,
        })

    # Sort by total_score descending
    results.sort(key=lambda x: x["total_score"], reverse=True)

    # Write output
    if not results:
        logger.error("No results to write.")
        return

    fieldnames = [
        "labeler_code", "labeler_name", "openfda_match_status",
        "active_rx_drug_count", "drug_brand_names", "drug_generic_names",
        "atc_level1_codes", "atc_level3_codes", "therapeutic_areas",
        "part_d_drug_count", "specialty_tier_drug_count", "avg_tier_level",
        "has_prior_auth", "has_step_therapy", "has_quantity_limit",
        "score_drug_count", "score_atc", "score_part_d", "score_specialty_tier",
        "total_score", "priority_tier",
        "legal_contact_name", "legal_contact_email",
        "invoice_contact_name", "invoice_contact_email",
        "technical_contact_name", "technical_contact_email",
    ]

    with open(OUTPUT_FILE, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(results)

    end_time = datetime.now()
    elapsed = end_time - start_time
    logger.info(f"=== Pipeline complete at {end_time} (elapsed: {elapsed}) ===")
    logger.info(f"Output written to: {OUTPUT_FILE}")

    # Summary stats
    high = sum(1 for r in results if r["priority_tier"] == "High")
    medium = sum(1 for r in results if r["priority_tier"] == "Medium")
    low = sum(1 for r in results if r["priority_tier"] == "Low")
    no_rx_total = sum(1 for r in results if r["priority_tier"] == "No Rx Products")
    logger.info(f"Priority tiers — High: {high}, Medium: {medium}, Low: {low}, No Rx: {no_rx_total}")

    if cms_conn:
        cms_conn.close()


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------
def main():
    parser = argparse.ArgumentParser(
        description="NetGuard Lead Qualification Pipeline",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  python pipeline.py --api-key abc123xyz
  python pipeline.py --api-key abc123xyz --cms-file /data/formulary/formulary_2025.csv
  python pipeline.py --api-key abc123xyz --input custom_input.csv

Get a free OpenFDA API key: https://open.fda.gov/apis/authentication/
Download CMS Formulary file: https://www.cms.gov/research-statistics-data-and-systems/files-for-order/nonidentifiabledatafiles/prescriptiondrugplanformularypharmacynetworkandpricinginformationfiles
        """,
    )
    parser.add_argument(
        "--api-key",
        default="",
        help="OpenFDA API key (optional but recommended — get one free at https://open.fda.gov/apis/authentication/). Without a key: 40 req/min limit.",
    )
    parser.add_argument(
        "--input",
        default=str(BASE_DIR / "4Q2025-LabelerContacts.csv"),
        help="Path to input CSV (default: 4Q2025-LabelerContacts.csv in script directory)",
    )
    parser.add_argument(
        "--cms-file",
        default=None,
        help=(
            "Path to CMS Part D formulary CSV file. "
            "Download from CMS nonidentifiable data files. "
            "If not provided, Part D scores will be 0."
        ),
    )
    parser.add_argument(
        "--skip-cms",
        action="store_true",
        help="Skip CMS Part D lookup entirely (faster run for testing)",
    )

    args = parser.parse_args()

    cms_file = None if args.skip_cms else args.cms_file

    if not os.path.exists(args.input):
        print(f"ERROR: Input file not found: {args.input}")
        sys.exit(1)

    run_pipeline(args.input, args.api_key, cms_file)


if __name__ == "__main__":
    main()
