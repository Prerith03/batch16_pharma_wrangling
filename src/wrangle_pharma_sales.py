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
from sqlalchemy import URL, create_engine, text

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
    URL.create(
        "postgresql+psycopg2",
        username=db["user"],
        password=db["password"],
        host=db["host"],
        port=db.getint("port"),
        database=db["dbname"],
    )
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

# ----------------------------------------------------------------------
# PART C (2/2): Dates, rebate capping, revenue, tiers
# ----------------------------------------------------------------------

def compute_revenue(df: pd.DataFrame) -> pd.DataFrame:
    """Apply date parsing, rebate policy, cold-chain fee, net revenue and tier."""
    df = df.copy()

    # Mixed formats (YYYY-MM-DD and DD/MM/YYYY) -> ISO dates
    df["order_date"] = pd.to_datetime(df["order_date"], format="mixed", dayfirst=True).dt.date

    # Rebate priority: field override -> ERP value -> 0.0, then cap at the policy ceiling
    base_rebate = df["override_rebate_pct"].combine_first(df["erp_rebate_pct"]).fillna(0.0)
    df["applied_rebate_pct"] = np.minimum(base_rebate, MAX_REBATE_PCT)

    df["gross_amount"] = (df["vials_qty"] * df["wac_unit_price"]).round(2)
    df["rebate_amount"] = (df["gross_amount"] * df["applied_rebate_pct"] / 100.0).round(2)

    # Cold-chain surcharge per vial, only for cold-chain drugs
    df["cold_chain_fee"] = np.where(
        df["requires_cold_chain"],
        (df["vials_qty"] * COLD_CHAIN_FEE_PER_VIAL).round(2),
        0.0,
    )

    df["final_net_revenue"] = (
        df["gross_amount"] - df["rebate_amount"] + df["cold_chain_fee"]
    ).round(2)

    # Revenue tier (like SQL CASE WHEN)
    df["revenue_tier"] = np.select(
        [df["final_net_revenue"] >= PLATINUM_THRESHOLD, df["final_net_revenue"] >= GOLD_THRESHOLD],
        ["PLATINUM", "GOLD"],
        default="STANDARD",
    )

    columns = [
        "order_id", "hcp_id", "hcp_name", "territory", "drug_code", "brand_name",
        "therapeutic_area", "requires_cold_chain", "vials_qty", "wac_unit_price",
        "applied_rebate_pct", "gross_amount", "rebate_amount", "cold_chain_fee",
        "final_net_revenue", "order_date", "order_status", "revenue_tier",
    ]
    return df[columns].sort_values("order_id").reset_index(drop=True)


# ----------------------------------------------------------------------
# PART D: Territory rollup
# ----------------------------------------------------------------------

def build_territory_summary(sales: pd.DataFrame) -> pd.DataFrame:
    """Aggregate billable orders by territory."""
    work = sales.copy()
    # Helper column so cold-chain vials can be summed inside one groupby
    work["cold_vials"] = np.where(work["requires_cold_chain"], work["vials_qty"], 0)

    summary = work.groupby("territory").agg(
        total_valid_orders=("order_id", "count"),
        delivered_orders=("order_status", lambda s: (s == "DELIVERED").sum()),
        total_vials_sold=("vials_qty", "sum"),
        cold_chain_vials=("cold_vials", "sum"),
        total_net_revenue=("final_net_revenue", "sum"),
    ).reset_index()

    summary["total_net_revenue"] = summary["total_net_revenue"].round(2)
    summary["avg_order_revenue"] = (
        summary["total_net_revenue"] / summary["total_valid_orders"]
    ).round(2)
    return summary.sort_values("territory").reset_index(drop=True)


# ----------------------------------------------------------------------
# PART E: Idempotent persistence
# ----------------------------------------------------------------------

def persist(sales: pd.DataFrame, quarantine: pd.DataFrame, summary: pd.DataFrame) -> None:
    """Truncate and reload all three tables inside ONE transaction."""
    with engine.begin() as conn:
        # RESTART IDENTITY makes quarantine_id start from 1 on every run
        conn.execute(text(
            "TRUNCATE TABLE wrangled_specialty_sales, quarantine_rejected_orders, "
            "territory_performance_summary RESTART IDENTITY"
        ))
        sales.to_sql("wrangled_specialty_sales", con=conn, if_exists="append", index=False)
        quarantine.to_sql("quarantine_rejected_orders", con=conn, if_exists="append", index=False)
        summary.to_sql("territory_performance_summary", con=conn, if_exists="append", index=False)

    log.info("Loaded %d row(s) into wrangled_specialty_sales", len(sales))
    log.info("Loaded %d row(s) into quarantine_rejected_orders", len(quarantine))
    log.info("Loaded %d row(s) into territory_performance_summary", len(summary))


# ----------------------------------------------------------------------
# Orchestration
# ----------------------------------------------------------------------

def main() -> None:
    log.info("wrangle_pharma_sales.py started")
    init_schema()

    # Read and standardize the three sources
    erp = standardize_text(
        read_csv_as_text("erp_pharmacy_orders.csv"),
        ["order_id", "hcp_id", "hcp_name", "drug_code", "territory", "erp_status"],
    )
    adjustments = standardize_text(
        read_csv_as_text("field_sales_adjustments.csv"),
        ["order_id", "override_status"],
    )
    pricing = prepare_pricing(
        standardize_text(read_csv_as_text("drug_pricing_master.csv"), ["drug_code"])
    )

    # Dedupe -> quarantine -> enrich -> compute -> aggregate
    erp = deduplicate_orders(erp)
    valid, quarantine = route_quarantine(erp, pricing)
    enriched = enrich_orders(valid, pricing, adjustments)
    sales = compute_revenue(enriched)
    summary = build_territory_summary(sales)

    persist(sales, quarantine, summary)
    log.info("wrangle_pharma_sales.py completed successfully")


if __name__ == "__main__":
    try:
        main()
    except Exception:
        log.exception("Pipeline failed")
        sys.exit(1)
    sys.exit(0)