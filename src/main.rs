use std::collections::HashMap;
use std::path::PathBuf;

use clap::Parser;
use duckdb::arrow::record_batch::RecordBatch;
use duckdb::Connection;

use deltalake::protocol::SaveMode;
use deltalake::DeltaTable;
use url::Url;

/// Generate TPoX benchmark data as Delta Lake tables.
///
/// Creates flattened relational tables from the TPoX XML data model
/// (security, customer, account, holding, orders) and writes them
/// as Delta Lake tables. Scale factor controls data volume following
/// TPoX conventions: 1 batch = 50K customers, 500K orders.
#[derive(Parser, Debug)]
#[command(name = "tpox-delta", version)]
struct Args {
    /// Scale factor: number of batches (1 batch ~ 50K customers, 500K orders)
    #[arg(short, long, default_value_t = 1)]
    scale_factor: u32,

    /// Output directory for Delta tables
    #[arg(short, long, default_value = "./tpox_delta")]
    output: PathBuf,
}

/// Only the orders table is partitioned (by trade_date), matching TPoX's
/// fact-table-like transaction volume (10x customer count).
fn partition_map() -> HashMap<&'static str, Vec<&'static str>> {
    let mut m = HashMap::new();
    m.insert("orders", vec!["trade_date"]);
    m
}

/// Query a DuckDB table and collect all Arrow RecordBatches.
fn query_table(conn: &Connection, table_name: &str) -> Vec<RecordBatch> {
    let mut stmt = conn
        .prepare(&format!("SELECT * FROM {table_name}"))
        .expect("Failed to prepare query");

    let batches: Vec<RecordBatch> = stmt
        .query_arrow([])
        .expect("Failed to execute arrow query")
        .collect();

    batches
}

/// Write a set of RecordBatches to a Delta table, optionally partitioned.
async fn write_delta_table(
    table_path: &str,
    batches: Vec<RecordBatch>,
    partition_cols: Option<Vec<String>>,
) -> Result<DeltaTable, Box<dyn std::error::Error>> {
    let url = Url::parse(table_path)?;

    if batches.is_empty() {
        println!("    (empty table, skipping)");
        let table = DeltaTable::try_from_url(url)
            .await?
            .create()
            .with_save_mode(SaveMode::Overwrite)
            .await?;
        return Ok(table);
    }

    let delta_table = DeltaTable::try_from_url(url).await?;
    let mut write_builder = delta_table.write(batches).with_save_mode(SaveMode::Overwrite);

    if let Some(cols) = partition_cols {
        write_builder = write_builder.with_partition_columns(cols);
    }

    let table = write_builder.await?;
    Ok(table)
}

// ---------------------------------------------------------------------------
// TPoX data model constants
// ---------------------------------------------------------------------------

/// Fixed number of securities (does not scale).
const SECURITIES_COUNT: u64 = 20_833;

/// Customers per scale-factor batch.
const CUSTOMERS_PER_BATCH: u64 = 50_000;

/// Orders per scale-factor batch (10x customers).
const ORDERS_PER_BATCH: u64 = 500_000;

// ---------------------------------------------------------------------------
// Data generation – one DuckDB table per TPoX document type
// ---------------------------------------------------------------------------

fn generate_data(conn: &Connection, scale_factor: u32) -> Result<u64, Box<dyn std::error::Error>> {
    let total_customers = CUSTOMERS_PER_BATCH * scale_factor as u64;
    let total_orders = ORDERS_PER_BATCH * scale_factor as u64;

    conn.execute_batch("SELECT setseed(0.42);")?;

    println!("  Generating security table ({SECURITIES_COUNT} rows)...");
    create_security_table(conn)?;

    println!("  Generating customer table ({total_customers} rows)...");
    create_customer_table(conn, total_customers)?;

    println!("  Generating account table (1-7 per customer)...");
    create_account_table(conn)?;
    let account_count: u64 =
        conn.query_row("SELECT count(*)::BIGINT FROM account", [], |r| r.get(0))?;
    println!("    -> {account_count} accounts generated");

    println!("  Generating holding table (10 per account)...");
    create_holding_table(conn)?;
    let holding_count: u64 =
        conn.query_row("SELECT count(*)::BIGINT FROM holding", [], |r| r.get(0))?;
    println!("    -> {holding_count} holdings generated");

    println!("  Generating orders table ({total_orders} rows)...");
    create_order_table(conn, total_orders, account_count)?;

    Ok(account_count)
}

/// 20,833 securities – fixed size, mirrors the TPoX security.xsd schema.
fn create_security_table(conn: &Connection) -> Result<(), Box<dyn std::error::Error>> {
    conn.execute_batch(&format!(
        r#"
CREATE TABLE security AS
SELECT
    i::INTEGER                                                   AS id,
    -- 4-5 char uppercase symbol
    upper(
        chr(65 + (hash(i::BIGINT * 101) % 26)::INT) ||
        chr(65 + (hash(i::BIGINT * 202) % 26)::INT) ||
        chr(65 + (hash(i::BIGINT * 303) % 26)::INT) ||
        chr(65 + (hash(i::BIGINT * 404) % 26)::INT) ||
        CASE WHEN hash(i::BIGINT * 505) % 3 > 0
             THEN chr(65 + (hash(i::BIGINT * 606) % 26)::INT)
             ELSE '' END
    )                                                            AS symbol,
    -- descriptive name
    (['Basic Materials','Capital Goods','Conglomerates','Consumer Cyclical',
      'Consumer Non-Cyclical','Energy','Financial','Healthcare',
      'Services','Technology','Transportation','Utilities']
    )[1 + (hash(i::BIGINT * 707) % 12)::INT] || ' ' ||
    (['Corp','Inc','Ltd','Group','Holdings','Partners','Fund','Trust',
      'Industries','Ventures']
    )[1 + (hash(i::BIGINT * 808) % 10)::INT] || ' ' || i::VARCHAR AS name,
    upper(
        chr(65 + (hash(i::BIGINT * 101) % 26)::INT) ||
        chr(65 + (hash(i::BIGINT * 202) % 26)::INT) ||
        chr(65 + (hash(i::BIGINT * 303) % 26)::INT) ||
        chr(65 + (hash(i::BIGINT * 404) % 26)::INT)
    )                                                            AS short_name,
    -- weighted: Stock 40%, Bond 10%, Stock Fund 20%, Bond Fund 15%, Mixed Fund 15%
    CASE (hash(i::BIGINT * 909) % 20)::INT
        WHEN 0  THEN 'Bond'         WHEN 1  THEN 'Bond'
        WHEN 2  THEN 'Bond Fund'    WHEN 3  THEN 'Bond Fund'
        WHEN 4  THEN 'Bond Fund'
        WHEN 5  THEN 'Stock Fund'   WHEN 6  THEN 'Stock Fund'
        WHEN 7  THEN 'Stock Fund'   WHEN 8  THEN 'Stock Fund'
        WHEN 9  THEN 'Mixed Fund'   WHEN 10 THEN 'Mixed Fund'
        WHEN 11 THEN 'Mixed Fund'
        ELSE 'Stock'
    END                                                          AS security_type,
    (['Basic Materials','Capital Goods','Conglomerates','Consumer Cyclical',
      'Consumer Non-Cyclical','Energy','Financial','Healthcare',
      'Services','Technology','Transportation','Utilities']
    )[1 + (hash(i::BIGINT * 707) % 12)::INT]                    AS sector,
    -- price fields
    round(1.0  + (hash(i::BIGINT * 1001) % 49900)::DOUBLE / 100.0, 4)::DOUBLE AS last_trade,
    round(1.0  + (hash(i::BIGINT * 1002) % 49900)::DOUBLE / 100.0, 4)::DOUBLE AS ask,
    round(1.0  + (hash(i::BIGINT * 1003) % 49900)::DOUBLE / 100.0, 4)::DOUBLE AS bid,
    round(1.0  + (hash(i::BIGINT * 1004) % 49900)::DOUBLE / 100.0, 4)::DOUBLE AS price_50day_avg,
    round(1.0  + (hash(i::BIGINT * 1005) % 49900)::DOUBLE / 100.0, 4)::DOUBLE AS price_200day_avg,
    round(1.0  + (hash(i::BIGINT * 1006) % 49900)::DOUBLE / 100.0, 4)::DOUBLE AS previous_close,
    round(1.0  + (hash(i::BIGINT * 1007) % 49900)::DOUBLE / 100.0, 4)::DOUBLE AS open_price,
    round(1.0  + (hash(i::BIGINT * 1008) % 49900)::DOUBLE / 100.0, 4)::DOUBLE AS high_price,
    round(1.0  + (hash(i::BIGINT * 1009) % 49900)::DOUBLE / 100.0, 4)::DOUBLE AS low_price,
    round(1.0  + (hash(i::BIGINT * 1010) % 49900)::DOUBLE / 100.0, 4)::DOUBLE AS price_52week_low,
    DATE '2003-01-01' + INTERVAL ((hash(i::BIGINT * 1011) % 365)::INT) DAY    AS price_52week_low_date,
    round(1.0  + (hash(i::BIGINT * 1012) % 49900)::DOUBLE / 100.0, 4)::DOUBLE AS price_52week_high,
    DATE '2003-01-01' + INTERVAL ((hash(i::BIGINT * 1013) % 365)::INT) DAY    AS price_52week_high_date,
    round(5.0  + (hash(i::BIGINT * 1014) % 9500)::DOUBLE  / 100.0, 4)::DOUBLE AS pe,
    round(       (hash(i::BIGINT * 1015) % 1000)::DOUBLE  / 100.0, 4)::DOUBLE AS yield_pct,
    round(       (hash(i::BIGINT * 1016) % 500)::DOUBLE   / 100.0, 4)::DOUBLE AS div_per_share,
    -- stock-only: outstanding shares (null for funds)
    CASE WHEN (hash(i::BIGINT * 909) % 20)::INT >= 12
         THEN (hash(i::BIGINT * 1017) % 1000000000)::BIGINT
         ELSE NULL END                                           AS outstanding_shares,
    -- fund-only fields (null for stocks/bonds)
    CASE WHEN (hash(i::BIGINT * 909) % 20)::INT < 12
         THEN (['Vanguard','Fidelity','BlackRock','Schwab','T. Rowe Price',
                'PIMCO','JPMorgan','Goldman Sachs','Morgan Stanley','State Street']
               )[1 + (hash(i::BIGINT * 1018) % 10)::INT]
         ELSE NULL END                                           AS fund_family,
    CASE WHEN (hash(i::BIGINT * 909) % 20)::INT < 12
         THEN round(0.01 + (hash(i::BIGINT * 1019) % 300)::DOUBLE / 10000.0, 4)::DOUBLE
         ELSE NULL END                                           AS expense_ratio,
    CASE WHEN (hash(i::BIGINT * 909) % 20)::INT < 12
         THEN round((hash(i::BIGINT * 1020) % 100000)::DOUBLE * 1000.0, 2)::DOUBLE
         ELSE NULL END                                           AS total_assets
FROM generate_series(1, {SECURITIES_COUNT}) t(i)
"#
    ))?;
    Ok(())
}

/// Customers – 50K per scale-factor batch, flattened from custacc.xsd.
fn create_customer_table(
    conn: &Connection,
    count: u64,
) -> Result<(), Box<dyn std::error::Error>> {
    conn.execute_batch(&format!(
        r#"
CREATE TABLE customer AS
SELECT
    (1001 + i)::INTEGER AS id,
    (['James','John','Robert','Michael','William','David','Richard',
      'Joseph','Thomas','Charles','Mary','Patricia','Jennifer','Linda',
      'Elizabeth','Barbara','Susan','Jessica','Sarah','Karen',
      'Daniel','Matthew','Anthony','Mark','Donald','Steven','Paul',
      'Andrew','Joshua','Kenneth','Nancy','Betty','Margaret','Sandra',
      'Ashley','Dorothy','Kimberly','Emily','Donna','Michelle']
    )[1 + (hash(i::BIGINT * 201) % 40)::INT]                    AS first_name,
    (['Smith','Johnson','Williams','Brown','Jones','Garcia','Miller',
      'Davis','Rodriguez','Martinez','Hernandez','Lopez','Gonzalez',
      'Wilson','Anderson','Thomas','Taylor','Moore','Jackson','Martin',
      'Lee','Perez','Thompson','White','Harris','Sanchez','Clark',
      'Ramirez','Lewis','Robinson']
    )[1 + (hash(i::BIGINT * 202) % 30)::INT]                    AS last_name,
    DATE '1940-01-01' + INTERVAL ((hash(i::BIGINT * 203) % 21900)::INT) DAY AS date_of_birth,
    CASE WHEN hash(i::BIGINT * 204) % 2 = 0
         THEN 'Male' ELSE 'Female' END                           AS gender,
    (['United States','Canada','United Kingdom','Germany','France',
      'Japan','Australia','Switzerland','Netherlands','Sweden',
      'Norway','Denmark','Finland','Austria','Belgium']
    )[1 + (hash(i::BIGINT * 205) % 15)::INT]                    AS nationality,
    (['United States','Canada','United Kingdom','Germany','France',
      'Japan','Australia','Switzerland','Netherlands','Sweden',
      'Norway','Denmark','Finland','Austria','Belgium']
    )[1 + (hash(i::BIGINT * 206) % 15)::INT]                    AS country_of_residence,
    DATE '1990-01-01' + INTERVAL ((hash(i::BIGINT * 207) % 5475)::INT) DAY AS customer_since,
    CASE WHEN hash(i::BIGINT * 208) % 5 = 0
         THEN 'Yes' ELSE 'No' END                                AS premium_customer,
    CASE WHEN hash(i::BIGINT * 209) % 10 = 0
         THEN 'Inactive' ELSE 'Active' END                       AS customer_status,
    DATE '2003-01-01' + INTERVAL ((hash(i::BIGINT * 210) % 730)::INT) DAY AS last_contact_date,
    (['USD','EUR','GBP','JPY','CHF','CAD','AUD','SEK']
    )[1 + (hash(i::BIGINT * 211) % 8)::INT]                     AS currency,
    round(0.05 + (hash(i::BIGINT * 212) % 3500)::DOUBLE / 10000.0, 4)::DOUBLE AS tax_rate
FROM generate_series(0, {count} - 1) t(i)
"#
    ))?;
    Ok(())
}

/// Accounts – 1 to 7 per customer, flattened from the Account sub-element.
fn create_account_table(conn: &Connection) -> Result<(), Box<dyn std::error::Error>> {
    conn.execute_batch(
        r#"
CREATE TABLE account AS
WITH nums AS (SELECT unnest(generate_series(1, 7)) AS n)
SELECT
    (row_number() OVER (ORDER BY c.id, nums.n))::BIGINT + 104130875 AS id,
    c.id                                                             AS customer_id,
    ((hash(c.id::BIGINT * 100 + nums.n::BIGINT * 302) % 20) + 1)::INT::VARCHAR AS category,
    (['USD','EUR','GBP','JPY','CHF','CAD','AUD','SEK']
    )[1 + (hash(c.id::BIGINT * 100 + nums.n::BIGINT * 303) % 8)::INT] AS currency,
    DATE '1995-01-01' + INTERVAL (
        (hash(c.id::BIGINT * 100 + nums.n::BIGINT * 304) % 3650)::INT
    ) DAY                                                            AS opening_date,
    (['James Smith','John Williams','Robert Brown','Michael Davis',
      'William Johnson','David Martinez','Richard Garcia','Joseph Wilson',
      'Thomas Anderson','Charles Taylor']
    )[1 + (hash(c.id::BIGINT * 100 + nums.n::BIGINT * 305) % 10)::INT] AS account_officer,
    TIMESTAMP '2003-06-15 00:00:00' + INTERVAL (
        (hash(c.id::BIGINT * 100 + nums.n::BIGINT * 306) % 525600)::INT
    ) MINUTE                                                         AS last_update,
    round((hash(c.id::BIGINT * 100 + nums.n::BIGINT * 307) % 10000000)::DOUBLE
          / 100.0, 2)::DOUBLE                                        AS online_actual_bal,
    round((hash(c.id::BIGINT * 100 + nums.n::BIGINT * 308) % 10000000)::DOUBLE
          / 100.0, 2)::DOUBLE                                        AS online_cleared_bal,
    round((hash(c.id::BIGINT * 100 + nums.n::BIGINT * 309) % 10000000)::DOUBLE
          / 100.0, 2)::DOUBLE                                        AS working_balance,
    CASE WHEN hash(c.id::BIGINT * 100 + nums.n::BIGINT * 310) % 2 = 0
         THEN 'Yes' ELSE 'No' END                                    AS passbook,
    (['USD','EUR','GBP','JPY','CHF','CAD','AUD','SEK']
    )[1 + (hash(c.id::BIGINT * 100 + nums.n::BIGINT * 311) % 8)::INT] AS charge_ccy,
    (['USD','EUR','GBP','JPY','CHF','CAD','AUD','SEK']
    )[1 + (hash(c.id::BIGINT * 100 + nums.n::BIGINT * 312) % 8)::INT] AS interest_ccy,
    CASE WHEN hash(c.id::BIGINT * 100 + nums.n::BIGINT * 313) % 2 = 0
         THEN 'Yes' ELSE 'No' END                                    AS allow_netting
FROM customer c
CROSS JOIN nums
WHERE nums.n <= 1 + (hash(c.id::BIGINT * 301) % 7)::INT
"#,
    )?;
    Ok(())
}

/// Holdings – 10 positions per account, from the Holdings/Position sub-element.
fn create_holding_table(conn: &Connection) -> Result<(), Box<dyn std::error::Error>> {
    conn.execute_batch(
        r#"
CREATE TABLE holding AS
WITH nums AS (SELECT unnest(generate_series(1, 10)) AS n)
SELECT
    a.id                                                             AS account_id,
    nums.n::INT                                                      AS position_num,
    upper(
        chr(65 + (hash(a.id * 1000 + nums.n::BIGINT * 401) % 26)::INT) ||
        chr(65 + (hash(a.id * 1000 + nums.n::BIGINT * 402) % 26)::INT) ||
        chr(65 + (hash(a.id * 1000 + nums.n::BIGINT * 403) % 26)::INT) ||
        chr(65 + (hash(a.id * 1000 + nums.n::BIGINT * 404) % 26)::INT)
    )                                                                AS symbol,
    (['Basic Materials','Capital Goods','Energy','Financial',
      'Healthcare','Services','Technology','Transportation',
      'Utilities','Consumer']
    )[1 + (hash(a.id * 1000 + nums.n::BIGINT * 405) % 10)::INT] || ' ' ||
    (['Corp','Inc','Ltd','Fund','Trust']
    )[1 + (hash(a.id * 1000 + nums.n::BIGINT * 406) % 5)::INT]     AS name,
    (['Stock','Bond','Stock Fund','Bond Fund','Mixed Fund']
    )[1 + (hash(a.id * 1000 + nums.n::BIGINT * 407) % 5)::INT]     AS security_type,
    round(1.0 + (hash(a.id * 1000 + nums.n::BIGINT * 408) % 999900)::DOUBLE
          / 100.0, 2)::DOUBLE                                        AS quantity
FROM account a
CROSS JOIN nums
"#,
    )?;
    Ok(())
}

/// Orders – 500K per batch, flattened from FIXML Order documents.
/// Partitioned by trade_date when written to Delta.
fn create_order_table(
    conn: &Connection,
    count: u64,
    account_count: u64,
) -> Result<(), Box<dyn std::error::Error>> {
    conn.execute_batch(&format!(
        r#"
CREATE TABLE orders AS
SELECT
    (103282 + i)::BIGINT                                             AS id,
    (104130876 + (hash(i::BIGINT * 501) % {account_count})::BIGINT)::BIGINT AS account_id,
    (DATE '2003-06-15' + INTERVAL ((hash(i::BIGINT * 502) % 366)::INT) DAY)::DATE AS trade_date,
    CASE WHEN hash(i::BIGINT * 503) % 2 = 0
         THEN 'Buy' ELSE 'Sell' END                                  AS side,
    (['Market','Limit','Stop','Stop Limit']
    )[1 + (hash(i::BIGINT * 504) % 4)::INT]                         AS order_type,
    (['USD','EUR','GBP','JPY','CHF','CAD','AUD','SEK']
    )[1 + (hash(i::BIGINT * 505) % 8)::INT]                         AS currency,
    round(1.0 + (hash(i::BIGINT * 506) % 49900)::DOUBLE / 100.0, 4)::DOUBLE AS price,
    CASE WHEN hash(i::BIGINT * 507) % 3 = 0
         THEN round(1.0 + (hash(i::BIGINT * 508) % 49900)::DOUBLE / 100.0, 4)::DOUBLE
         ELSE NULL END                                                AS stop_price,
    round(1.0 + (hash(i::BIGINT * 509) % 499900)::DOUBLE / 100.0, 2)::DOUBLE AS quantity,
    upper(
        chr(65 + (hash(i::BIGINT * 510) % 26)::INT) ||
        chr(65 + (hash(i::BIGINT * 511) % 26)::INT) ||
        chr(65 + (hash(i::BIGINT * 512) % 26)::INT) ||
        chr(65 + (hash(i::BIGINT * 513) % 26)::INT)
    )                                                                 AS symbol,
    CASE WHEN hash(i::BIGINT * 514) % 2 = 0
         THEN 'Y' ELSE 'N' END                                       AS solicited_flag,
    TIMESTAMP '2003-06-15 08:00:00' + INTERVAL (
        (hash(i::BIGINT * 515) % (366 * 24 * 60))::INT
    ) MINUTE                                                          AS transaction_time
FROM generate_series(0, {count} - 1) t(i)
"#
    ))?;
    Ok(())
}

// ---------------------------------------------------------------------------
// Main
// ---------------------------------------------------------------------------

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = Args::parse();

    std::fs::create_dir_all(&args.output)?;

    let total_customers = CUSTOMERS_PER_BATCH * args.scale_factor as u64;
    let total_orders = ORDERS_PER_BATCH * args.scale_factor as u64;

    println!("=== TPoX Delta Lake Generator ===");
    println!(
        "Scale factor: {} ({}K customers, {}K orders)",
        args.scale_factor,
        total_customers / 1000,
        total_orders / 1000
    );
    println!("Output:       {}\n", args.output.display());

    // ── 1. Generate TPoX data in DuckDB ──────────────────────────────
    println!("Generating TPoX data in DuckDB...");
    let conn = Connection::open_in_memory()?;
    generate_data(&conn, args.scale_factor)?;
    println!("Data generation complete.\n");

    // ── 2. Write each table as Delta ─────────────────────────────────
    let table_names = ["security", "customer", "account", "holding", "orders"];
    println!("Writing {} tables as Delta Lake...\n", table_names.len());

    let partitions = partition_map();

    for table_name in &table_names {
        let table_path = args.output.join(table_name);
        let table_uri = format!(
            "file://{}",
            std::fs::canonicalize(&args.output)?
                .join(table_name)
                .display()
        );

        let part_cols = partitions
            .get(table_name)
            .map(|cols| cols.iter().map(|c| c.to_string()).collect::<Vec<_>>());

        let part_info = match &part_cols {
            Some(cols) => format!("partitioned by [{}]", cols.join(", ")),
            None => "unpartitioned".to_string(),
        };

        print!("  Writing {:<15} ({})...", table_name, part_info);

        std::fs::create_dir_all(&table_path)?;

        let batches = query_table(&conn, table_name);
        let row_count: usize = batches.iter().map(|b| b.num_rows()).sum();

        match write_delta_table(&table_uri, batches, part_cols).await {
            Ok(_table) => {
                println!(" {} rows", row_count);
            }
            Err(e) => {
                println!(" ERROR: {e}");
            }
        }
    }

    println!(
        "\nDone! Delta tables written to: {}",
        args.output.display()
    );
    Ok(())
}
