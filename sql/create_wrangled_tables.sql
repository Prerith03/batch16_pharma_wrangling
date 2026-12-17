CREATE TABLE IF NOT EXISTS wrangled_specialty_sales (
    order_id              VARCHAR(20) PRIMARY KEY,
    hcp_id                VARCHAR(20) NOT NULL,
    hcp_name              VARCHAR(120) NOT NULL,
    territory             VARCHAR(30) NOT NULL,
    drug_code             VARCHAR(20) NOT NULL,
    brand_name            VARCHAR(100) NOT NULL,
    therapeutic_area      VARCHAR(50) NOT NULL,
    requires_cold_chain   BOOLEAN NOT NULL,
    vials_qty             INT NOT NULL,
    wac_unit_price        NUMERIC(10, 2) NOT NULL,
    applied_rebate_pct    NUMERIC(5, 2) NOT NULL,
    gross_amount          NUMERIC(12, 2) NOT NULL,
    rebate_amount         NUMERIC(12, 2) NOT NULL,
    cold_chain_fee        NUMERIC(10, 2) NOT NULL,
    final_net_revenue     NUMERIC(12, 2) NOT NULL,
    order_date            DATE NOT NULL,
    order_status          VARCHAR(20) NOT NULL,
    revenue_tier          VARCHAR(20) NOT NULL,
    processed_at          TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS quarantine_rejected_orders (
    quarantine_id         SERIAL PRIMARY KEY,
    raw_order_id          VARCHAR(30),
    raw_hcp_id            VARCHAR(30),
    raw_drug_code         VARCHAR(30),
    raw_vials_qty         VARCHAR(30),
    rejection_reason      VARCHAR(200) NOT NULL,
    quarantined_at        TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS territory_performance_summary (
    territory             VARCHAR(30) PRIMARY KEY,
    total_valid_orders    INT NOT NULL,
    delivered_orders      INT NOT NULL,
    total_vials_sold      INT NOT NULL,
    cold_chain_vials      INT NOT NULL,
    total_net_revenue     NUMERIC(14, 2) NOT NULL,
    avg_order_revenue     NUMERIC(12, 2) NOT NULL,
    updated_at            TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);
