#######################################################################
# Script Name   : validate_clean_transform.py
# Objective     : Check every incoming pharmacy order CSV before reading it
#                 (file size and required columns), clean the valid files with
#                 pandas, send rows that break business rules to a quarantine
#                 CSV, calculate gross and net amounts, reload
#                 stg_clean_pharmacy_orders in one transaction, archive the
#                 processed files and log an exact reconciliation.
# Created By    : Nikhilesh
# Created Date  : 23-12-26
# Modified Date : NIL
# Modified By   : NIL
#
# Comments (inputs we need to pass):
#   1. config/settings.ini
#        [database]   - host, port, dbname, user, password
#        [paths]      - incoming_dir, archive_dir, rejected_dir, quarantine_csv, sql_init_file, log_file
#        [validation] - min_file_size_bytes, required_columns, max_rebate_pct
#   2. sql/create_clean_orders_table.sql - creates the destination table
#   3. data/incoming/*.csv - the order files to process
#   No command-line arguments are needed. Run with:
#   python src/validate_clean_transform.py
#######################################################################

# Pseudocode:
#
#   Step 1 : Read settings.ini, create the folders and start logging.
#   Step 2 : Connect to PostgreSQL and create the destination table.
#   Step 3 : Check each incoming CSV (size, headers); move bad files to rejected.
#   Step 4 : Clean the good files (text, rebate default, dates, duplicates, types).
#   Step 5 : Quarantine rows that break the quantity or rebate rules; drop cancelled.
#   Step 6 : Calculate gross and net amounts and check the reconciliation.
#   Step 7 : Reload the table in one transaction and write the quarantine CSV.
#   Step 8 : Archive the processed files and log the summary. Exit 0 on success, 1 on failure.


# =====================================================================
# IMPORTS
# =====================================================================
import configparser  # reads the settings.ini file
import logging  # writes log messages instead of print()
import shutil  # moves files between folders
import sys  # gives access to stdout and to sys.exit()
from datetime import datetime  # log file name, start message, archive name suffix
from pathlib import Path  # builds file paths that work on any operating system

import pandas as pd  # cleaning, quarantine and database load
from sqlalchemy import Engine, create_engine, text  # database connection and SQL


# =====================================================================
# PROJECT PATHS AND CONSTANTS
# =====================================================================
# The project folder: this file is in src/, so one level up is the project root
PROJECT_ROOT = Path(__file__).resolve().parents[1]
# Location of the settings file, built from the project root
CONFIG_FILE = PROJECT_ROOT / "config" / "settings.ini"
# Name of the destination table
TABLE_NAME = "stg_clean_pharmacy_orders"
# SQL that empties the destination table before a new load
TRUNCATE_SQL = text(f"TRUNCATE TABLE {TABLE_NAME}")
# Text columns that are trimmed and converted to uppercase
TEXT_COLUMNS = ["order_id", "drug_code", "hcp_name", "territory", "order_status"]
# Column order of the rows loaded into the database
DB_COLUMNS = [
    "order_id", "drug_code", "hcp_name", "territory", "vials_qty", "unit_price_usd",
    "rebate_pct", "gross_amount_usd", "net_amount_usd", "order_date", "order_status",
]


# =====================================================================
# PART A - STEP 1 : Configuration - reads every setting from config/settings.ini
# =====================================================================
def load_config() -> configparser.ConfigParser:
    """Read settings.ini and fail clearly if it is missing."""
    config = configparser.ConfigParser()  # empty settings holder
    # read() returns the list of files it managed to read; empty list = file missing
    if not config.read(CONFIG_FILE, encoding="utf-8"):
        raise FileNotFoundError(f"Config file not found: {CONFIG_FILE}")
    return config


# =====================================================================
# PART A - STEP 1 : Configuration - makes sure archive/, rejected/, output/
#                   and logs/ exist before anything is written
# =====================================================================
def create_directories(config: configparser.ConfigParser) -> None:
    """Create the folders that receive moved files, the quarantine CSV and the log."""
    paths = config["paths"]  # the [paths] section
    folders = [
        # data/archive/ : processed files are moved here
        PROJECT_ROOT / paths["archive_dir"],
        # data/rejected/ : files that fail the validation gate are moved here
        PROJECT_ROOT / paths["rejected_dir"],
        # output/ : the quarantine CSV is written here
        (PROJECT_ROOT / paths["quarantine_csv"]).parent,
        # logs/ : the log file is written here
        (PROJECT_ROOT / paths["log_file"]).parent,
    ]
    for folder in folders:  # parents=True builds missing levels, exist_ok=True ignores existing ones
        folder.mkdir(parents=True, exist_ok=True)


# =====================================================================
# PART A - STEP 1 : Logging - builds the log file path: the folder from
#                   settings.ini + script name + today's date
# =====================================================================
def build_log_path(config: configparser.ConfigParser) -> Path:
    """Return e.g. logs/validate_clean_transform_20261223.log."""
    log_dir = (PROJECT_ROOT / config["paths"]["log_file"]).parent  # the logs/ folder
    return log_dir / f"{Path(__file__).stem}_{datetime.now().strftime('%Y%m%d')}.log"


# =====================================================================
# PART A - STEP 1 : Logging - sends every log message to both the console
#                   and the log file
# =====================================================================
def setup_logging(log_file: Path) -> None:
    """Configure logging to stdout and to the log file."""
    logging.basicConfig(
        # show INFO, WARNING and ERROR messages
        level=logging.INFO,
        # required log layout (pipes)
        format="%(asctime)s | %(levelname)s | %(message)s",
        handlers=[
            # destination 1: the console
            logging.StreamHandler(sys.stdout),
            # destination 2: the log file
            logging.FileHandler(log_file, encoding="utf-8"),
        ],
    )


# =====================================================================
# PART A - STEP 2 : Table Initialization - builds the connection URL,
#                   creates the SQLAlchemy engine and tests the connection
# =====================================================================
def create_db_engine(config: configparser.ConfigParser) -> Engine:
    """Build the engine and check that the database is reachable."""
    db = config["database"]  # the [database] section
    # Connection address: postgresql+driver://user:password@host:port/database
    url = (
        f"postgresql+psycopg2://{db['user']}:{db['password']}"
        f"@{db['host']}:{db['port']}/{db['dbname']}"
    )
    engine = create_engine(url)  # prepares the connection manager (no login yet)
    with engine.connect():  # real login: a wrong password or stopped server fails here
        logging.info("Connected to database: %s", db["dbname"])
    return engine


# =====================================================================
# PART A - STEP 2 : Table Initialization - runs create_clean_orders_table.sql
#                   inside a transaction so the table exists before loading
# =====================================================================
def init_schema(engine: Engine, sql_file_path: Path) -> None:
    """Create the destination table if it does not exist."""
    if not sql_file_path.exists():  # fail clearly if the SQL file is missing
        raise FileNotFoundError(f"SQL file not found: {sql_file_path}")
    sql_script = sql_file_path.read_text(encoding="utf-8")  # file -> one text string
    with engine.begin() as conn:  # transaction: all statements saved, or none
        conn.exec_driver_sql(sql_script)  # send the raw SQL to PostgreSQL
    logging.info("Successfully executed SQL script: %s", sql_file_path.name)


# =====================================================================
# PART B - STEP 3 : File-Level Gate - the pre-read checks. Returns the
#                   reason the file must be rejected, or None if it passes.
#                   Only the size and the header line are examined here.
# =====================================================================
def check_file(path: Path, min_size_bytes: int, required_columns: list[str]) -> str | None:
    """Return a rejection reason, or None when the file may be read."""
    size = path.stat().st_size  # size in bytes, without opening the file
    if size < min_size_bytes:  # size gate
        return f"undersized payload: {size} bytes (minimum {min_size_bytes})"
    try:
        # nrows=0 reads the header line only, no data rows
        header = pd.read_csv(path, nrows=0, dtype=str, encoding="utf-8-sig")
    except (pd.errors.EmptyDataError, pd.errors.ParserError, UnicodeDecodeError) as exc:
        return f"unreadable header: {exc}"
    columns = [name.strip() for name in header.columns]  # tolerate stray spaces in headers
    missing = [name for name in required_columns if name not in columns]  # header integrity gate
    if missing:
        return f"missing required column(s): {', '.join(missing)}"
    return None


# =====================================================================
# PART B - STEP 3 : File-Level Gate - moves a file into another folder with
#                   shutil.move. If a file with that name is already there,
#                   a timestamp is added so nothing is overwritten.
# =====================================================================
def move_file(path: Path, target_dir: Path) -> Path:
    """Move the file into target_dir and return its new location."""
    target = target_dir / path.name  # where the file should land
    if target.exists():  # never overwrite an earlier file
        stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        target = target_dir / f"{path.stem}_{stamp}{path.suffix}"
    shutil.move(str(path), str(target))  # move (not copy): the file leaves incoming/
    return target


# =====================================================================
# PART B - STEP 3 : File-Level Gate - reads a file that passed the checks.
#                   Everything is read as text so that cleaning decides
#                   what each value means.
# =====================================================================
def read_orders(path: Path, required_columns: list[str]) -> pd.DataFrame:
    """Return the file's rows with only the required columns, all as text."""
    # keep_default_na=False: only an empty cell is missing (so text like "NA" stays text)
    df = pd.read_csv(path, dtype=str, keep_default_na=False, na_values=[""], encoding="utf-8-sig")
    df.columns = [name.strip() for name in df.columns]  # trim header spaces
    return df[required_columns]  # ignore any extra columns


# =====================================================================
# PART C - STEP 4 : Cleansing - parses order_date. YYYY-MM-DD and DD/MM/YYYY
#                   are read with their own exact formats, so 2026-12-01 is
#                   never mistaken for a day-first date. Anything else is NaT.
# =====================================================================
def parse_order_dates(dates: pd.Series) -> pd.Series:
    """Return a datetime Series; unreadable dates become NaT."""
    text_dates = dates.str.strip()  # trim spaces
    is_iso = text_dates.str.match(r"^\d{4}-\d{2}-\d{2}$", na=False)  # looks like 2026-12-10
    iso_part = pd.to_datetime(text_dates.where(is_iso), format="%Y-%m-%d", errors="coerce")
    slash_part = pd.to_datetime(text_dates.where(~is_iso), format="%d/%m/%Y", errors="coerce")
    return iso_part.fillna(slash_part)  # take whichever format worked for each row


# =====================================================================
# PART C - STEP 4 : Cleansing - text normalization, rebate default, date
#                   parsing, type casting and de-duplication.
#                   Returns (clean_rows, invalid_rows, duplicate_count).
#                   invalid_rows are rows whose values cannot be used at all
#                   (for example a quantity such as "abc"); they go to quarantine.
# =====================================================================
def clean_orders(raw: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame, int]:
    """Clean the raw rows and split off the unusable ones."""
    df = raw.copy()  # work on a copy; raw stays as the original text

    # Text normalization: trim, uppercase, empty text becomes missing
    for column in TEXT_COLUMNS:
        df[column] = df[column].astype("string").str.strip().str.upper().replace("", pd.NA)

    # Numbers: unreadable values become NaN so they can be flagged below
    qty = pd.to_numeric(df["vials_qty"].str.strip(), errors="coerce")
    price = pd.to_numeric(df["unit_price_usd"].str.strip(), errors="coerce")
    rebate_text = df["rebate_pct"].str.strip()
    rebate = pd.to_numeric(rebate_text, errors="coerce")
    rebate_blank = rebate_text.isna() | rebate_text.eq("")  # a truly empty rebate cell
    dates = parse_order_dates(df["order_date"])

    # Which values are unusable, column by column
    unusable = pd.DataFrame(index=df.index)
    for column in TEXT_COLUMNS:
        unusable[column] = df[column].isna()  # a required text value is missing
    unusable["vials_qty"] = qty.isna() | (qty % 1 != 0)  # not a whole number
    unusable["unit_price_usd"] = price.isna()
    unusable["rebate_pct"] = rebate.isna() & ~rebate_blank  # blank is allowed (defaulted); "abc" is not
    unusable["order_date"] = dates.isna()
    invalid_mask = unusable.any(axis=1)  # True for a row with at least one unusable value

    # Unusable rows go to quarantine with the original text and the list of bad columns
    invalid_rows = raw[invalid_mask].copy()
    invalid_rows["rejection_reason"] = unusable[invalid_mask].apply(
        lambda row: "INVALID_DATA: " + ", ".join(col for col in unusable.columns if row[col]), axis=1
    )

    # Rows that can be used: apply the types and the rebate default
    good = df[~invalid_mask].copy()
    good["vials_qty"] = qty[~invalid_mask].astype("int64")  # whole numbers
    good["unit_price_usd"] = price[~invalid_mask].astype("float64")
    good["rebate_pct"] = rebate[~invalid_mask].fillna(0.0).astype("float64")  # missing rebate -> 0.00
    good["order_date"] = dates[~invalid_mask].dt.date  # plain date (ISO when written out)

    # De-duplication on order_id: keep the last record of each id
    duplicate_mask = good.duplicated(subset=["order_id"], keep="last")
    duplicate_count = int(duplicate_mask.sum())
    good = good[~duplicate_mask]
    if duplicate_count:
        logging.info("Duplicate order_id rows dropped (kept the latest): %d", duplicate_count)
    return good, invalid_rows, duplicate_count


# =====================================================================
# PART D - STEP 5 : Row-Level Quarantine - splits the clean rows into rows
#                   that pass the business rules and rows that fail them
#                   (INVALID_QTY, REBATE_OUT_OF_RANGE). Does not stop the run.
# =====================================================================
def apply_business_rules(clean: pd.DataFrame, max_rebate_pct: float) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Return (passed_rows, quarantined_rows)."""
    bad_qty = clean["vials_qty"] <= 0  # quantity rule
    bad_rebate = (clean["rebate_pct"] < 0) | (clean["rebate_pct"] > max_rebate_pct)  # rebate range rule

    reasons = pd.Series("", index=clean.index)  # one reason text per row
    reasons = reasons.mask(bad_qty, "INVALID_QTY")
    reasons = reasons.mask(bad_rebate & ~bad_qty, "REBATE_OUT_OF_RANGE")
    reasons = reasons.mask(bad_rebate & bad_qty, "INVALID_QTY; REBATE_OUT_OF_RANGE")  # both rules broken

    failed = reasons != ""  # rows that broke at least one rule
    quarantined = clean[failed].copy()
    quarantined["rejection_reason"] = reasons[failed]  # human-readable reason column
    return clean[~failed].copy(), quarantined


# =====================================================================
# PART E - STEP 6 : Derived Metrics - gross and net amount of every order
# =====================================================================
def add_metrics(orders: pd.DataFrame) -> pd.DataFrame:
    """Add gross_amount_usd and net_amount_usd (rounded to 2 decimals)."""
    result = orders.copy()
    # gross = quantity x unit price
    result["gross_amount_usd"] = (result["vials_qty"] * result["unit_price_usd"]).round(2)
    # net = gross after the rebate percentage
    result["net_amount_usd"] = (result["gross_amount_usd"] * (1 - result["rebate_pct"] / 100)).round(2)
    return result[DB_COLUMNS]  # exactly the table's columns, in order


# =====================================================================
# PART E - STEP 6 : Reconciliation Audit - checks that every source row is
#                   accounted for: source = loaded + quarantined + duplicates + cancelled
# =====================================================================
def reconcile(source: int, loaded: int, quarantined: int, duplicates: int, cancelled: int) -> bool:
    """Log the control check and return True when the numbers balance."""
    total = loaded + quarantined + duplicates + cancelled  # the right-hand side of the formula
    balanced = source == total
    message = (
        "Reconciliation %s: source_rows=%d, loaded_rows=%d + quarantined_rows=%d "
        "+ duplicate_rows=%d + cancelled_rows=%d (= %d)"
    )
    args = ("PASS" if balanced else "FAIL", source, loaded, quarantined, duplicates, cancelled, total)
    if balanced:
        logging.info(message, *args)
    else:
        logging.error(message, *args)
    return balanced


# =====================================================================
# PART E - STEP 7 : Idempotent Load - empties stg_clean_pharmacy_orders and
#                   inserts every row in ONE transaction, so a re-run gives
#                   the same result and a failure leaves the old data unchanged
# =====================================================================
def load_orders(engine: Engine, orders: pd.DataFrame) -> int:
    """Truncate the table, append the rows and return how many were written."""
    with engine.begin() as conn:  # transaction: commit on success, rollback on error
        conn.execute(TRUNCATE_SQL)  # step 1: remove the previous load
        if not orders.empty:  # nothing to insert if every row was filtered out
            orders.to_sql(name=TABLE_NAME, con=conn, if_exists="append", index=False)  # step 2: insert
    return len(orders)


# =====================================================================
# PART D - STEP 7 : Row-Level Quarantine - shows a number with two decimals
#                   (420.0 -> "420.00"). Text that is not a number (for example
#                   a bad value that was quarantined) is left exactly as it was.
# =====================================================================
def format_two_decimals(value):
    """Return the value as text with two decimals, or unchanged if it is not a number."""
    if pd.isna(value):  # an empty cell stays empty
        return value
    try:
        return f"{float(value):.2f}"
    except (TypeError, ValueError):  # not a number: keep the original text
        return value


# =====================================================================
# PART D - STEP 7 : Row-Level Quarantine - writes the quarantine CSV
#                   (header only when nothing was quarantined)
# =====================================================================
def export_quarantine(quarantined: pd.DataFrame, csv_path: Path, required_columns: list[str]) -> None:
    """Write the quarantine file with a rejection_reason column."""
    csv_path.parent.mkdir(parents=True, exist_ok=True)  # create output/ if it is missing
    columns = required_columns + ["rejection_reason"]  # original columns + the reason
    output = quarantined.reindex(columns=columns).copy()  # fixed column order
    for column in ("unit_price_usd", "rebate_pct"):  # show money and percent with two decimals
        output[column] = output[column].map(format_two_decimals)
    output.to_csv(csv_path, index=False, encoding="utf-8")
    logging.info("Quarantine file written: %s (%d row(s))", csv_path.name, len(quarantined))


# =====================================================================
# PIPELINE : Runs the steps in order. Returns True on success, False if
#            the run had to stop (for example the reconciliation failed).
# =====================================================================
def run_pipeline(engine: Engine, config: configparser.ConfigParser) -> bool:
    """Run the full validate, clean, quarantine, load and archive process."""
    paths, validation = config["paths"], config["validation"]  # the two sections used here
    min_size = validation.getint("min_file_size_bytes")  # 50
    max_rebate = validation.getfloat("max_rebate_pct")  # 25.0
    required = [name.strip() for name in validation["required_columns"].split(",") if name.strip()]

    # PART A - STEP 2 : Table Initialization
    logging.info("step_2: Creating the destination table started")
    init_schema(engine, PROJECT_ROOT / paths["sql_init_file"])
    logging.info("step_2: Destination table ready - completed successfully.")

    # PART B - STEP 3 : File-Level Validation Gate
    logging.info("step_3: File-level validation gate started")
    incoming_dir = PROJECT_ROOT / paths["incoming_dir"]
    csv_files = sorted(incoming_dir.glob("*.csv")) if incoming_dir.exists() else []
    if not csv_files:  # nothing to do: leave the table and the quarantine file as they are
        logging.warning("No CSV files found in %s - nothing to process", incoming_dir)
        return True
    accepted: list[tuple[Path, pd.DataFrame]] = []  # files that passed, with their rows
    for csv_file in csv_files:  # check each file before reading its rows
        reason = check_file(csv_file, min_size, required)
        if reason is None:  # passed the gate: read the full file
            try:
                accepted.append((csv_file, read_orders(csv_file, required)))
                logging.info("File passed the validation gate: %s", csv_file.name)
                continue
            except (pd.errors.ParserError, UnicodeDecodeError) as exc:
                reason = f"unreadable data: {exc}"
        rejected_path = move_file(csv_file, PROJECT_ROOT / paths["rejected_dir"])  # failed: move it away
        logging.warning("File rejected: %s - %s - moved to %s", csv_file.name, reason, rejected_path.parent.name)
    logging.info("step_3: Validation gate completed successfully - %d file(s) accepted, %d rejected.",
                 len(accepted), len(csv_files) - len(accepted))
    if not accepted:  # every file was rejected: nothing to load, leave the table untouched
        logging.warning("No valid files to process - the table was left unchanged")
        return True

    # PART C - STEP 4 : Data Cleansing & Transformation
    logging.info("step_4: Cleansing started")
    raw = pd.concat([frame for _, frame in accepted], ignore_index=True)  # all accepted files as one batch
    source_rows = len(raw)  # the control total: every row that was read
    clean, invalid, duplicate_rows = clean_orders(raw)
    logging.info("step_4: Cleansing completed successfully - %d source row(s) read.", source_rows)

    # PART D - STEP 5 : Row-Level Quarantine Rules and status filtering
    logging.info("step_5: Business rule validation started")
    passed, rule_failures = apply_business_rules(clean, max_rebate)
    cancelled_mask = passed["order_status"] == "CANCELLED"  # cancelled orders are not loaded
    cancelled_rows = int(cancelled_mask.sum())
    valid = passed[~cancelled_mask]
    quarantined = pd.concat([invalid, rule_failures], ignore_index=True)  # all rejected rows together
    logging.info("step_5: Business rule validation completed successfully - %d quarantined, %d cancelled.",
                 len(quarantined), cancelled_rows)

    # PART E - STEP 6 : Derived Metrics and Reconciliation (checked BEFORE loading)
    orders = add_metrics(valid)
    if not reconcile(source_rows, len(orders), len(quarantined), duplicate_rows, cancelled_rows):
        logging.error("Reconciliation failed - nothing was loaded and the files were not moved")
        return False

    # PART E - STEP 7 : Idempotent Load and quarantine export
    logging.info("step_7: Loading %s started", TABLE_NAME)
    loaded_rows = load_orders(engine, orders)
    export_quarantine(quarantined, PROJECT_ROOT / paths["quarantine_csv"], required)
    logging.info("step_7: Loading %s completed successfully.", TABLE_NAME)

    # PART E - STEP 8 : Safe Archiving (only after a successful load)
    for csv_file, _ in accepted:
        archived_path = move_file(csv_file, PROJECT_ROOT / paths["archive_dir"])
        logging.info("Archived: %s -> %s", csv_file.name, archived_path.parent.name)

    # PART E - STEP 8 : Operational summary
    logging.info(
        "Summary: %d file(s) processed, %d file(s) rejected, %d row(s) loaded, %d quarantined, "
        "%d duplicate(s) dropped, %d cancelled; gross total $%s, net total $%s",
        len(accepted), len(csv_files) - len(accepted), loaded_rows, len(quarantined), duplicate_rows,
        cancelled_rows, f"{orders['gross_amount_usd'].sum():,.2f}", f"{orders['net_amount_usd'].sum():,.2f}",
    )
    return True


# =====================================================================
# MAIN : Sets up configuration, logging and the database connection, runs
#        the pipeline and returns the exit code (0 = success, 1 = failure)
# =====================================================================
def main() -> int:
    # PART A - STEP 1 : Configuration & Logging
    config = load_config()
    create_directories(config)
    setup_logging(build_log_path(config))
    logging.info("validate_clean_transform.py started at %s", datetime.now().strftime("%d/%m/%Y %H:%M:%S"))
    logging.info("step_1: Configuration loaded and logging initialised - completed successfully.")

    try:
        engine = create_db_engine(config)  # connect to PostgreSQL
        succeeded = run_pipeline(engine, config)  # run every step
    except Exception:
        logging.exception("Pipeline failed - see the error above")  # logs the full error
        return 1  # non-zero exit code tells the caller that the run failed
    if not succeeded:
        logging.error("Pipeline stopped - see the messages above")
        return 1
    logging.info("Pipeline finished successfully.")
    return 0  # exit code 0 = success


# =====================================================================
# SCRIPT START : Runs main() only when this file is run directly and
#                passes its return value to the operating system as the
#                exit status
# =====================================================================
if __name__ == "__main__":
    sys.exit(main())
