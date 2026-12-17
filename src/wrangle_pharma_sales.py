##############################################################################
# Script_name: wrangle_pharma_sales.py
#
# Objective: This script is designed to wrangle three specialty pharmacy data
# sources (ERP orders, field sales adjustments and a drug pricing master). It
# standardizes and deduplicates the data, quarantines invalid orders, applies
# field overrides and business rules, calculates net revenue and territory
# rollups, and persists the results idempotently into PostgreSQL.
#
# Created by: Prerith M Philipose
#
# Created on: 16-12-2026
#
# Modified on: 16-12-2026
#
# Modified by: Prerith M Philipose
#
##############################################################################

# PSEUDOCODE:
# 1. Resolve paths from the script location and read credentials, paths and business thresholds from the INI file.
# 2. Set up logging to the terminal and log file, connect to PostgreSQL and create the three tables.
# 3. Read the three CSV files and standardize text (trim, uppercase keys, blank to NaN).
# 4. Deduplicate ERP orders on order_id (keep last).
# 5. Quarantine orders with missing HCP ID, non-positive quantity or unknown drug code.
# 6. Left join valid orders with the pricing master and field adjustments, resolve status and drop CANCELLED orders.
# 7. Resolve rebate (override, then ERP, then 0), cap it at the maximum and compute gross, rebate, cold-chain fee, net revenue and tier.
# 8. Aggregate billable orders by territory.
# 9. In one transaction: truncate the three tables and load the new data.

import configparser
import logging
import sys
from pathlib import Path

import numpy as np
import pandas as pd
from sqlalchemy import create_engine, text

# ----------------------------------------------------------------------
# PART A: Configuration, logging, schema setup
# ----------------------------------------------------------------------

# Project root = parent of src/, so the script works from any working directory
BASE_DIR = Path(__file__).resolve().parent.parent

# Read all runtime parameters and business thresholds from the INI file
config = configparser.ConfigParser()
config.read(BASE_DIR / "config" / "settings.ini")

db = config["database"]
paths = config["paths"]
rules = config["business_rules"]

INCOMING_DIR = BASE_DIR / paths["incoming_dir"]
SQL_INIT_FILE = BASE_DIR / paths["sql_init_file"]
LOG_FILE = BASE_DIR / paths["log_file"]

MAX_REBATE_PCT = rules.getfloat("max_allowed_rebate_pct")
COLD_CHAIN_FEE_PER_VIAL = rules.getfloat("cold_chain_surcharge_per_vial")
PLATINUM_THRESHOLD = rules.getfloat("platinum_order_threshold")
GOLD_THRESHOLD = rules.getfloat("gold_order_threshold")

# Make sure the log folder exists before the file handler opens the log file
LOG_FILE.parent.mkdir(parents=True, exist_ok=True)

# Log to console and file (no print statements)
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler(LOG_FILE),
    ],
)
log = logging.getLogger(__name__)

# SQLAlchemy engine built from the config values
engine = create_engine(
    f"postgresql+psycopg2://{db['user']}:{db['password']}"
    f"@{db['host']}:{db['port']}/{db['dbname']}"
)


def init_schema() -> None:
    """Run the DDL script so all three target tables exist before transformation."""
    ddl = SQL_INIT_FILE.read_text()
    with engine.begin() as conn:  # commits on success, rolls back on error
        conn.exec_driver_sql(ddl)
    log.info("Database schema verified/created from %s", SQL_INIT_FILE.name)


# ----------------------------------------------------------------------
# Reading and standardizing inputs
# ----------------------------------------------------------------------

def read_csv_as_text(file_name: str) -> pd.DataFrame:
    """Read a CSV from the incoming folder with every column as text."""
    df = pd.read_csv(INCOMING_DIR / file_name, dtype=str)
    df.columns = df.columns.str.strip()
    log.info("Read %s: %d row(s)", file_name, len(df))
    return df


def standardize_text(df: pd.DataFrame, upper_cols: list) -> pd.DataFrame:
    """Trim all text, turn blanks into NaN, and uppercase the given columns."""
    df = df.copy()
    for col in df.columns:
        df[col] = df[col].str.strip()
        df[col] = df[col].mask(df[col] == "", np.nan)  # empty / whitespace-only -> NaN
    for col in upper_cols:
        df[col] = df[col].str.upper()
    return df


def prepare_pricing(pricing: pd.DataFrame) -> pd.DataFrame:
    """Cast the pricing master to proper numeric and boolean types."""
    pricing = pricing.copy()
    pricing["wac_unit_price"] = pd.to_numeric(pricing["wac_unit_price"])
    pricing["requires_cold_chain"] = pricing["requires_cold_chain"].str.upper().eq("TRUE")
    return pricing

# ----------------------------------------------------------------------
# PART B: Deduplication and quarantine gate
# ----------------------------------------------------------------------

def deduplicate_orders(erp: pd.DataFrame) -> pd.DataFrame:
    """Keep the LAST occurrence of each order_id (9 raw lines -> 8 orders)."""
    before = len(erp)
    erp = erp.drop_duplicates(subset=["order_id"], keep="last").reset_index(drop=True)
    log.info("Removed %d duplicate ERP row(s); %d unique order(s)", before - len(erp), len(erp))
    return erp


def route_quarantine(erp: pd.DataFrame, pricing: pd.DataFrame):
    """Split orders into (valid, quarantine) using the three rules, evaluated in order."""
    erp = erp.copy()
    qty = pd.to_numeric(erp["vials_qty"], errors="coerce")

    rule1 = erp["hcp_id"].isna()                            # missing HCP
    rule2 = qty.isna() | (qty <= 0)                         # null or non-positive quantity
    rule3 = ~erp["drug_code"].isin(pricing["drug_code"])    # drug not in master (or missing)

    # np.select picks the FIRST matching rule, so each row gets one reason
    erp["rejection_reason"] = np.select(
        [rule1, rule2, rule3],
        [
            "Missing mandatory HCP ID",
            "Invalid non-positive vial quantity",
            "Unknown or missing drug code",
        ],
        default="",
    )

    valid_mask = erp["rejection_reason"] == ""
    valid = erp[valid_mask].drop(columns="rejection_reason").copy()

    # Map the rejected rows onto the quarantine table schema
    quarantine = (
        erp[~valid_mask]
        .rename(columns={
            "order_id": "raw_order_id",
            "hcp_id": "raw_hcp_id",
            "drug_code": "raw_drug_code",
            "vials_qty": "raw_vials_qty",
        })[["raw_order_id", "raw_hcp_id", "raw_drug_code", "raw_vials_qty", "rejection_reason"]]
        .sort_values("raw_order_id")
        .reset_index(drop=True)
    )

    log.info("Quarantined %d order(s); %d valid order(s) continue", len(quarantine), len(valid))
    return valid, quarantine


# ----------------------------------------------------------------------
# PART C (1/2): Merging, overrides and status filtering
# ----------------------------------------------------------------------

def enrich_orders(valid: pd.DataFrame, pricing: pd.DataFrame, adjustments: pd.DataFrame) -> pd.DataFrame:
    """Left join pricing and field adjustments, resolve status, drop CANCELLED orders."""
    adjustments = (
        adjustments[["order_id", "override_rebate_pct", "override_status"]]
        .drop_duplicates(subset=["order_id"], keep="last")
    )

    # Adjustments that match no valid order (e.g. ORD-3009) are dropped by the left join
    orphans = sorted(set(adjustments["order_id"]) - set(valid["order_id"]))
    log.info("Orphan adjustment(s) ignored: %s", orphans if orphans else "none")

    df = valid.merge(pricing, on="drug_code", how="left")
    df = df.merge(adjustments, on="order_id", how="left")

    # Type casting
    df["vials_qty"] = pd.to_numeric(df["vials_qty"]).astype(int)
    df["erp_rebate_pct"] = pd.to_numeric(df["erp_rebate_pct"], errors="coerce")
    df["override_rebate_pct"] = pd.to_numeric(df["override_rebate_pct"], errors="coerce")
    df["requires_cold_chain"] = df["requires_cold_chain"].astype(bool)

    # Field override status wins; otherwise keep the ERP status
    df["order_status"] = df["override_status"].combine_first(df["erp_status"])

    # Cancelled orders are not billable
    before = len(df)
    df = df[df["order_status"] != "CANCELLED"].copy()
    log.info("Excluded %d CANCELLED order(s); %d billable order(s) remain", before - len(df), len(df))
    return df