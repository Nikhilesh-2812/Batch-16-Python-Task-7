# File Validation and Transform

Validates, cleans and loads daily pharmacy order CSV files into PostgreSQL.

1. **File gate:** each CSV in `data/incoming/` must be at least `min_file_size_bytes` and contain
   every required column. Failing files are moved to `data/rejected/`.
2. **Cleansing (pandas):** trim and uppercase text, default a missing rebate to 0, parse
   `YYYY-MM-DD` and `DD/MM/YYYY` dates, drop duplicate `order_id` (keep the last), cast types.
3. **Quarantine:** `vials_qty <= 0` (`INVALID_QTY`) and rebate outside 0 to `max_rebate_pct`
   (`REBATE_OUT_OF_RANGE`) go to `output/quarantined_orders.csv`. Cancelled orders are not loaded.
4. **Load:** adds `gross_amount_usd` and `net_amount_usd`, then empties and reloads
   `stg_clean_pharmacy_orders` in one transaction (safe to re-run).
5. **Archive and audit:** processed files move to `data/archive/`; the log shows
   `source_rows = loaded + quarantined + duplicates + cancelled`.

Exit code 0 on success, 1 on failure.

## Setup
1. Create the database and user (see `config/settings.example.ini`).
2. Copy `config/settings.example.ini` to `config/settings.ini` and fill in the real values.
3. `pip install -r requirements.txt`
4. `python src/validate_clean_transform.py`
