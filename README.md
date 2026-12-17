# batch16-pharma-wrangling

Multi-source specialty pharmacy sales wrangling pipeline: standardisation, quarantine,
field-override merging, rebate capping, cold-chain fees, revenue tiers and territory rollup.

## Setup
1. `pip install -r requirements.txt`
2. Copy `config/settings.example.ini` to `config/settings.ini` and enter real DB credentials.

## Run
```bash
python src/wrangle_pharma_sales.py
python tests/verify_output.py
```

## Expected result
4 rows in `wrangled_specialty_sales`, 3 in `quarantine_rejected_orders`, 3 in `territory_performance_summary`.