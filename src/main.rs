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
/// Creates tables with complex/nested types from the TPoX XML data model
/// (security, custacc, orders) and writes them as Delta Lake tables.
/// Scale factor controls data volume following TPoX conventions:
/// 1 batch = 50K customers, 500K orders.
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

fn generate_data(conn: &Connection, scale_factor: u32) -> Result<(), Box<dyn std::error::Error>> {
    let total_customers = CUSTOMERS_PER_BATCH * scale_factor as u64;
    let total_orders = ORDERS_PER_BATCH * scale_factor as u64;

    conn.execute_batch("SELECT setseed(0.42);")?;

    println!("  Generating security table ({SECURITIES_COUNT} rows)...");
    create_security_table(conn)?;

    println!("  Generating custacc table ({total_customers} rows)...");
    create_custacc_table(conn, total_customers)?;

    // Count actual embedded accounts for order FK references
    let account_count: u64 = conn.query_row(
        "SELECT count(*)::BIGINT FROM (SELECT unnest(a.accounts) FROM custacc a)",
        [],
        |r| r.get(0),
    )?;
    println!("    -> {account_count} accounts embedded");

    println!("  Generating orders table ({total_orders} rows)...");
    create_order_table(conn, total_orders, account_count)?;

    Ok(())
}

/// 20,833 securities – fixed size, mirrors the TPoX security.xsd schema with nested STRUCTs.
fn create_security_table(conn: &Connection) -> Result<(), Box<dyn std::error::Error>> {
    conn.execute_batch(&format!(
        r#"
CREATE TABLE security AS
WITH base AS (
    SELECT
        i,
        -- security_type determination bucket
        (hash(i::BIGINT * 909) % 20)::INT AS st_bucket
    FROM generate_series(1, {SECURITIES_COUNT}) t(i)
),
typed AS (
    SELECT
        i,
        st_bucket,
        CASE st_bucket
            WHEN 0  THEN 'Bond'         WHEN 1  THEN 'Bond'
            WHEN 2  THEN 'Bond Fund'    WHEN 3  THEN 'Bond Fund'
            WHEN 4  THEN 'Bond Fund'
            WHEN 5  THEN 'Stock Fund'   WHEN 6  THEN 'Stock Fund'
            WHEN 7  THEN 'Stock Fund'   WHEN 8  THEN 'Stock Fund'
            WHEN 9  THEN 'Mixed Fund'   WHEN 10 THEN 'Mixed Fund'
            WHEN 11 THEN 'Mixed Fund'
            ELSE 'Stock'
        END AS security_type,
        -- is_stock: Stock or Bond (st_bucket >= 12 for Stock, 0-1 for Bond)
        (st_bucket >= 12 OR st_bucket <= 1) AS is_stock,
        -- is_fund: Stock Fund, Bond Fund, Mixed Fund
        (st_bucket >= 2 AND st_bucket <= 11) AS is_fund,
        -- is_bond_fund: Bond Fund only (st_bucket 2-4)
        (st_bucket >= 2 AND st_bucket <= 4) AS is_bond_fund
    FROM base
)
SELECT
    i::INTEGER AS id,

    -- 4-5 char uppercase symbol
    upper(
        chr(65 + (hash(i::BIGINT * 101) % 26)::INT) ||
        chr(65 + (hash(i::BIGINT * 202) % 26)::INT) ||
        chr(65 + (hash(i::BIGINT * 303) % 26)::INT) ||
        chr(65 + (hash(i::BIGINT * 404) % 26)::INT) ||
        CASE WHEN hash(i::BIGINT * 505) % 3 > 0
             THEN chr(65 + (hash(i::BIGINT * 606) % 26)::INT)
             ELSE '' END
    ) AS symbol,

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
    ) AS short_name,

    security_type,

    -- security_information STRUCT
    {{
        stock_information: CASE WHEN is_stock THEN {{
            sector: (['Basic Materials','Capital Goods','Conglomerates','Consumer Cyclical',
                      'Consumer Non-Cyclical','Energy','Financial','Healthcare',
                      'Services','Technology','Transportation','Utilities']
                    )[1 + (hash(i::BIGINT * 707) % 12)::INT],
            industries: (
                [
                    (['Apparel/Accessories','AirCourier','Aerospace&Defense','Advertising',
                      'Auto&TruckManufacturers','Airline','Biotechnology&Drugs','BusinessServices',
                      'Chemicals-Plastics&Rubber','ComputerHardware','ComputerNetworks',
                      'ComputerServices','CommunicationsServices','ConstructionServices',
                      'ElectricUtilities','FoodProcessing','Gold&Silver','HealthcareFacilities',
                      'Insurance(Life)','InvestmentServices','MajorDrugs','MoneyCenterBanks',
                      'Oil&Gas-Integrated','RegionalBanks','Semiconductors','Software&Programming',
                      'Railroads','Restaurants','Retail(Apparel)','Trucking']
                    )[1 + (hash(i::BIGINT * 1101) % 30)::INT],
                    (['Apparel/Accessories','AirCourier','Aerospace&Defense','Advertising',
                      'Auto&TruckManufacturers','Airline','Biotechnology&Drugs','BusinessServices',
                      'Chemicals-Plastics&Rubber','ComputerHardware','ComputerNetworks',
                      'ComputerServices','CommunicationsServices','ConstructionServices',
                      'ElectricUtilities','FoodProcessing','Gold&Silver','HealthcareFacilities',
                      'Insurance(Life)','InvestmentServices','MajorDrugs','MoneyCenterBanks',
                      'Oil&Gas-Integrated','RegionalBanks','Semiconductors','Software&Programming',
                      'Railroads','Restaurants','Retail(Apparel)','Trucking']
                    )[1 + (hash(i::BIGINT * 1102) % 30)::INT],
                    (['Apparel/Accessories','AirCourier','Aerospace&Defense','Advertising',
                      'Auto&TruckManufacturers','Airline','Biotechnology&Drugs','BusinessServices',
                      'Chemicals-Plastics&Rubber','ComputerHardware','ComputerNetworks',
                      'ComputerServices','CommunicationsServices','ConstructionServices',
                      'ElectricUtilities','FoodProcessing','Gold&Silver','HealthcareFacilities',
                      'Insurance(Life)','InvestmentServices','MajorDrugs','MoneyCenterBanks',
                      'Oil&Gas-Integrated','RegionalBanks','Semiconductors','Software&Programming',
                      'Railroads','Restaurants','Retail(Apparel)','Trucking']
                    )[1 + (hash(i::BIGINT * 1103) % 30)::INT]
                ][1 : 1 + (hash(i::BIGINT * 1100) % 3)::INT]
            ),
            category: {{
                capitalization: (['Large','Medium','Small'])[1 + (hash(i::BIGINT * 1104) % 3)::INT],
                class: (['Value','Growth','Blend'])[1 + (hash(i::BIGINT * 1105) % 3)::INT]
            }}::STRUCT(capitalization VARCHAR, class VARCHAR),
            outstanding_shares: (hash(i::BIGINT * 1017) % 1000000000)::BIGINT
        }}::STRUCT(
            sector VARCHAR,
            industries VARCHAR[],
            category STRUCT(capitalization VARCHAR, class VARCHAR),
            outstanding_shares BIGINT
        ) ELSE NULL END,

        fund_information: CASE WHEN is_fund THEN {{
            fund_family: (['Vanguard','Fidelity','BlackRock','Schwab','T. Rowe Price',
                           'PIMCO','JPMorgan','Goldman Sachs','Morgan Stanley','State Street']
                          )[1 + (hash(i::BIGINT * 1018) % 10)::INT],
            sector: (['Basic Materials','Capital Goods','Conglomerates','Consumer Cyclical',
                      'Consumer Non-Cyclical','Energy','Financial','Healthcare',
                      'Services','Technology','Transportation','Utilities']
                    )[1 + (hash(i::BIGINT * 707) % 12)::INT],
            industries: (
                [
                    (['Apparel/Accessories','AirCourier','Aerospace&Defense','Advertising',
                      'Auto&TruckManufacturers','Airline','Biotechnology&Drugs','BusinessServices',
                      'Chemicals-Plastics&Rubber','ComputerHardware','ComputerNetworks',
                      'ComputerServices','CommunicationsServices','ConstructionServices',
                      'ElectricUtilities','FoodProcessing','Gold&Silver','HealthcareFacilities',
                      'Insurance(Life)','InvestmentServices','MajorDrugs','MoneyCenterBanks',
                      'Oil&Gas-Integrated','RegionalBanks','Semiconductors','Software&Programming',
                      'Railroads','Restaurants','Retail(Apparel)','Trucking']
                    )[1 + (hash(i::BIGINT * 1101) % 30)::INT],
                    (['Apparel/Accessories','AirCourier','Aerospace&Defense','Advertising',
                      'Auto&TruckManufacturers','Airline','Biotechnology&Drugs','BusinessServices',
                      'Chemicals-Plastics&Rubber','ComputerHardware','ComputerNetworks',
                      'ComputerServices','CommunicationsServices','ConstructionServices',
                      'ElectricUtilities','FoodProcessing','Gold&Silver','HealthcareFacilities',
                      'Insurance(Life)','InvestmentServices','MajorDrugs','MoneyCenterBanks',
                      'Oil&Gas-Integrated','RegionalBanks','Semiconductors','Software&Programming',
                      'Railroads','Restaurants','Retail(Apparel)','Trucking']
                    )[1 + (hash(i::BIGINT * 1102) % 30)::INT],
                    (['Apparel/Accessories','AirCourier','Aerospace&Defense','Advertising',
                      'Auto&TruckManufacturers','Airline','Biotechnology&Drugs','BusinessServices',
                      'Chemicals-Plastics&Rubber','ComputerHardware','ComputerNetworks',
                      'ComputerServices','CommunicationsServices','ConstructionServices',
                      'ElectricUtilities','FoodProcessing','Gold&Silver','HealthcareFacilities',
                      'Insurance(Life)','InvestmentServices','MajorDrugs','MoneyCenterBanks',
                      'Oil&Gas-Integrated','RegionalBanks','Semiconductors','Software&Programming',
                      'Railroads','Restaurants','Retail(Apparel)','Trucking']
                    )[1 + (hash(i::BIGINT * 1103) % 30)::INT]
                ][1 : 1 + (hash(i::BIGINT * 1100) % 3)::INT]
            ),
            asset_group: (['Equity','Fixed Income','Balanced','Money Market','Specialty']
                         )[1 + (hash(i::BIGINT * 1106) % 5)::INT],
            category: {{
                capitalization: (['Large','Medium','Small'])[1 + (hash(i::BIGINT * 1104) % 3)::INT],
                class: (['Value','Growth','Blend'])[1 + (hash(i::BIGINT * 1105) % 3)::INT]
            }}::STRUCT(capitalization VARCHAR, class VARCHAR),
            fixed_income: CASE WHEN is_bond_fund THEN {{
                duration: (['Short Term','Medium Term','Long Term'])[1 + (hash(i::BIGINT * 1107) % 3)::INT],
                quality: (['High','Medium','Low'])[1 + (hash(i::BIGINT * 1108) % 3)::INT]
            }}::STRUCT(duration VARCHAR, quality VARCHAR) ELSE NULL END,
            expense_ratio: round(0.01 + (hash(i::BIGINT * 1019) % 300)::DOUBLE / 10000.0, 4)::DOUBLE,
            total_assets: round((hash(i::BIGINT * 1020) % 100000)::DOUBLE * 1000.0, 2)::DOUBLE,
            min_initial_investment: (500 + (hash(i::BIGINT * 1109) % 9500)::INT)::BIGINT * 100,
            min_subsequent_investment: (25 + (hash(i::BIGINT * 1110) % 475)::INT)::BIGINT * 10
        }}::STRUCT(
            fund_family VARCHAR,
            sector VARCHAR,
            industries VARCHAR[],
            asset_group VARCHAR,
            category STRUCT(capitalization VARCHAR, class VARCHAR),
            fixed_income STRUCT(duration VARCHAR, quality VARCHAR),
            expense_ratio DOUBLE,
            total_assets DOUBLE,
            min_initial_investment BIGINT,
            min_subsequent_investment BIGINT
        ) ELSE NULL END,

        description: CASE WHEN is_stock
            THEN (['Basic Materials','Capital Goods','Conglomerates','Consumer Cyclical',
                   'Consumer Non-Cyclical','Energy','Financial','Healthcare',
                   'Services','Technology','Transportation','Utilities']
                 )[1 + (hash(i::BIGINT * 707) % 12)::INT] || ' company specializing in ' ||
                 (['manufacturing','distribution','research','consulting','development',
                   'integration','analytics','solutions','operations','engineering']
                 )[1 + (hash(i::BIGINT * 1111) % 10)::INT] || ' with a focus on ' ||
                 (['domestic','international','global','regional','emerging market']
                 )[1 + (hash(i::BIGINT * 1112) % 5)::INT] || ' markets.'
            ELSE security_type || ' managed by ' ||
                 (['Vanguard','Fidelity','BlackRock','Schwab','T. Rowe Price',
                   'PIMCO','JPMorgan','Goldman Sachs','Morgan Stanley','State Street']
                 )[1 + (hash(i::BIGINT * 1018) % 10)::INT] || ' focusing on ' ||
                 (['growth','income','balanced','aggressive growth','capital preservation']
                 )[1 + (hash(i::BIGINT * 1113) % 5)::INT] || ' strategy.'
        END
    }}::STRUCT(
        stock_information STRUCT(
            sector VARCHAR,
            industries VARCHAR[],
            category STRUCT(capitalization VARCHAR, class VARCHAR),
            outstanding_shares BIGINT
        ),
        fund_information STRUCT(
            fund_family VARCHAR,
            sector VARCHAR,
            industries VARCHAR[],
            asset_group VARCHAR,
            category STRUCT(capitalization VARCHAR, class VARCHAR),
            fixed_income STRUCT(duration VARCHAR, quality VARCHAR),
            expense_ratio DOUBLE,
            total_assets DOUBLE,
            min_initial_investment BIGINT,
            min_subsequent_investment BIGINT
        ),
        description VARCHAR
    ) AS security_information,

    -- price STRUCT
    {{
        last_trade: round(1.0 + (hash(i::BIGINT * 1001) % 49900)::DOUBLE / 100.0, 4)::DOUBLE,
        ask: round(1.0 + (hash(i::BIGINT * 1002) % 49900)::DOUBLE / 100.0, 4)::DOUBLE,
        bid: round(1.0 + (hash(i::BIGINT * 1003) % 49900)::DOUBLE / 100.0, 4)::DOUBLE,
        price_50day_avg: round(1.0 + (hash(i::BIGINT * 1004) % 49900)::DOUBLE / 100.0, 4)::DOUBLE,
        price_200day_avg: round(1.0 + (hash(i::BIGINT * 1005) % 49900)::DOUBLE / 100.0, 4)::DOUBLE,
        price_today: {{
            previous_close: round(1.0 + (hash(i::BIGINT * 1006) % 49900)::DOUBLE / 100.0, 4)::DOUBLE,
            "open": round(1.0 + (hash(i::BIGINT * 1007) % 49900)::DOUBLE / 100.0, 4)::DOUBLE,
            high: round(1.0 + (hash(i::BIGINT * 1008) % 49900)::DOUBLE / 100.0, 4)::DOUBLE,
            low: round(1.0 + (hash(i::BIGINT * 1009) % 49900)::DOUBLE / 100.0, 4)::DOUBLE
        }}::STRUCT(previous_close DOUBLE, open DOUBLE, high DOUBLE, low DOUBLE),
        price_52week: {{
            low: round(1.0 + (hash(i::BIGINT * 1010) % 49900)::DOUBLE / 100.0, 4)::DOUBLE,
            low_date: (DATE '2003-01-01' + INTERVAL ((hash(i::BIGINT * 1011) % 365)::INT) DAY)::DATE,
            high: round(1.0 + (hash(i::BIGINT * 1012) % 49900)::DOUBLE / 100.0, 4)::DOUBLE,
            high_date: (DATE '2003-01-01' + INTERVAL ((hash(i::BIGINT * 1013) % 365)::INT) DAY)::DATE
        }}::STRUCT(low DOUBLE, low_date DATE, high DOUBLE, high_date DATE)
    }}::STRUCT(
        last_trade DOUBLE,
        ask DOUBLE,
        bid DOUBLE,
        price_50day_avg DOUBLE,
        price_200day_avg DOUBLE,
        price_today STRUCT(previous_close DOUBLE, open DOUBLE, high DOUBLE, low DOUBLE),
        price_52week STRUCT(low DOUBLE, low_date DATE, high DOUBLE, high_date DATE)
    ) AS price,

    round(5.0 + (hash(i::BIGINT * 1014) % 9500)::DOUBLE / 100.0, 4)::DOUBLE AS pe,
    round((hash(i::BIGINT * 1015) % 1000)::DOUBLE / 100.0, 4)::DOUBLE AS yield_pct,
    round((hash(i::BIGINT * 1016) % 500)::DOUBLE / 100.0, 4)::DOUBLE AS div_per_share
FROM typed
"#
    ))?;
    Ok(())
}

/// Custacc – one row per customer with nested accounts, addresses, holdings.
/// Mirrors custacc.xsd: Customer with embedded Accounts, each with Holdings, etc.
fn create_custacc_table(conn: &Connection, count: u64) -> Result<(), Box<dyn std::error::Error>> {
    conn.execute_batch(&format!(
        r#"
CREATE TABLE custacc AS
WITH
-- =========================================================================
-- 1. Base customers: one row per customer with scalar + simple nested fields
-- =========================================================================
base_customers AS (
    SELECT
        (1001 + i)::INTEGER AS id,
        -- mnemonic: 6-char uppercase
        upper(
            chr(65 + (hash(i::BIGINT * 191) % 26)::INT) ||
            chr(65 + (hash(i::BIGINT * 192) % 26)::INT) ||
            chr(65 + (hash(i::BIGINT * 193) % 26)::INT) ||
            chr(65 + (hash(i::BIGINT * 194) % 26)::INT) ||
            chr(65 + (hash(i::BIGINT * 195) % 26)::INT) ||
            chr(65 + (hash(i::BIGINT * 196) % 26)::INT)
        ) AS mnemonic,
        -- short_names: 1-2 short names
        CASE WHEN hash(i::BIGINT * 197) % 2 = 0
            THEN list_value(
                (['James','John','Robert','Michael','William','David','Richard',
                  'Joseph','Thomas','Charles','Mary','Patricia','Jennifer','Linda',
                  'Elizabeth','Barbara','Susan','Jessica','Sarah','Karen',
                  'Daniel','Matthew','Anthony','Mark','Donald','Steven','Paul',
                  'Andrew','Joshua','Kenneth','Nancy','Betty','Margaret','Sandra',
                  'Ashley','Dorothy','Kimberly','Emily','Donna','Michelle']
                )[1 + (hash(i::BIGINT * 201) % 40)::INT] || ' ' ||
                (['Smith','Johnson','Williams','Brown','Jones','Garcia','Miller',
                  'Davis','Rodriguez','Martinez','Hernandez','Lopez','Gonzalez',
                  'Wilson','Anderson','Thomas','Taylor','Moore','Jackson','Martin',
                  'Lee','Perez','Thompson','White','Harris','Sanchez','Clark',
                  'Ramirez','Lewis','Robinson']
                )[1 + (hash(i::BIGINT * 202) % 30)::INT]
            )
            ELSE list_value(
                (['James','John','Robert','Michael','William','David','Richard',
                  'Joseph','Thomas','Charles','Mary','Patricia','Jennifer','Linda',
                  'Elizabeth','Barbara','Susan','Jessica','Sarah','Karen',
                  'Daniel','Matthew','Anthony','Mark','Donald','Steven','Paul',
                  'Andrew','Joshua','Kenneth','Nancy','Betty','Margaret','Sandra',
                  'Ashley','Dorothy','Kimberly','Emily','Donna','Michelle']
                )[1 + (hash(i::BIGINT * 201) % 40)::INT] || ' ' ||
                (['Smith','Johnson','Williams','Brown','Jones','Garcia','Miller',
                  'Davis','Rodriguez','Martinez','Hernandez','Lopez','Gonzalez',
                  'Wilson','Anderson','Thomas','Taylor','Moore','Jackson','Martin',
                  'Lee','Perez','Thompson','White','Harris','Sanchez','Clark',
                  'Ramirez','Lewis','Robinson']
                )[1 + (hash(i::BIGINT * 202) % 30)::INT],
                (['James','John','Robert','Michael','William','David','Richard',
                  'Joseph','Thomas','Charles','Mary','Patricia','Jennifer','Linda',
                  'Elizabeth','Barbara','Susan','Jessica','Sarah','Karen',
                  'Daniel','Matthew','Anthony','Mark','Donald','Steven','Paul',
                  'Andrew','Joshua','Kenneth','Nancy','Betty','Margaret','Sandra',
                  'Ashley','Dorothy','Kimberly','Emily','Donna','Michelle']
                )[1 + (hash(i::BIGINT * 201) % 40)::INT]
            )
        END AS short_names,
        -- name struct
        {{
            title: (['Mr','Mrs','Ms','Dr','Prof'])[1 + (hash(i::BIGINT * 198) % 5)::INT],
            first_name: (['James','John','Robert','Michael','William','David','Richard',
              'Joseph','Thomas','Charles','Mary','Patricia','Jennifer','Linda',
              'Elizabeth','Barbara','Susan','Jessica','Sarah','Karen',
              'Daniel','Matthew','Anthony','Mark','Donald','Steven','Paul',
              'Andrew','Joshua','Kenneth','Nancy','Betty','Margaret','Sandra',
              'Ashley','Dorothy','Kimberly','Emily','Donna','Michelle']
            )[1 + (hash(i::BIGINT * 201) % 40)::INT],
            middle_names: CASE WHEN hash(i::BIGINT * 199) % 3 = 0
                THEN list_value(
                    (['Anne','Marie','Lee','Ray','Jean','Lynn','May','Rose','Grace','Hope']
                    )[1 + (hash(i::BIGINT * 200) % 10)::INT]
                )
                ELSE list_value(
                    (['Anne','Marie','Lee','Ray','Jean','Lynn','May','Rose','Grace','Hope']
                    )[1 + (hash(i::BIGINT * 200) % 10)::INT],
                    (['Anne','Marie','Lee','Ray','Jean','Lynn','May','Rose','Grace','Hope']
                    )[1 + (hash(i::BIGINT * 2001) % 10)::INT]
                )
            END,
            last_name: (['Smith','Johnson','Williams','Brown','Jones','Garcia','Miller',
              'Davis','Rodriguez','Martinez','Hernandez','Lopez','Gonzalez',
              'Wilson','Anderson','Thomas','Taylor','Moore','Jackson','Martin',
              'Lee','Perez','Thompson','White','Harris','Sanchez','Clark',
              'Ramirez','Lewis','Robinson']
            )[1 + (hash(i::BIGINT * 202) % 30)::INT],
            suffix: CASE WHEN hash(i::BIGINT * 2002) % 10 = 0
                THEN (['Jr','Sr','II','III','IV'])[1 + (hash(i::BIGINT * 2003) % 5)::INT]
                ELSE NULL END
        }} AS name,
        (DATE '1940-01-01' + INTERVAL ((hash(i::BIGINT * 203) % 21900)::INT) DAY)::DATE AS date_of_birth,
        CASE WHEN hash(i::BIGINT * 204) % 2 = 0
             THEN 'Male' ELSE 'Female' END AS gender,
        (['United States','Canada','United Kingdom','Germany','France',
          'Japan','Australia','Switzerland','Netherlands','Sweden',
          'Norway','Denmark','Finland','Austria','Belgium']
        )[1 + (hash(i::BIGINT * 205) % 15)::INT] AS nationality,
        (['United States','Canada','United Kingdom','Germany','France',
          'Japan','Australia','Switzerland','Netherlands','Sweden',
          'Norway','Denmark','Finland','Austria','Belgium']
        )[1 + (hash(i::BIGINT * 206) % 15)::INT] AS country_of_residence,
        -- languages: 1-3 languages
        CASE (hash(i::BIGINT * 2100) % 3)::INT
            WHEN 0 THEN list_value(
                (['English','French','German','Spanish','Japanese','Mandarin',
                  'Dutch','Swedish','Norwegian','Danish']
                )[1 + (hash(i::BIGINT * 2101) % 10)::INT]
            )
            WHEN 1 THEN list_value(
                (['English','French','German','Spanish','Japanese','Mandarin',
                  'Dutch','Swedish','Norwegian','Danish']
                )[1 + (hash(i::BIGINT * 2101) % 10)::INT],
                (['English','French','German','Spanish','Japanese','Mandarin',
                  'Dutch','Swedish','Norwegian','Danish']
                )[1 + (hash(i::BIGINT * 2102) % 10)::INT]
            )
            ELSE list_value(
                (['English','French','German','Spanish','Japanese','Mandarin',
                  'Dutch','Swedish','Norwegian','Danish']
                )[1 + (hash(i::BIGINT * 2101) % 10)::INT],
                (['English','French','German','Spanish','Japanese','Mandarin',
                  'Dutch','Swedish','Norwegian','Danish']
                )[1 + (hash(i::BIGINT * 2102) % 10)::INT],
                (['English','French','German','Spanish','Japanese','Mandarin',
                  'Dutch','Swedish','Norwegian','Danish']
                )[1 + (hash(i::BIGINT * 2103) % 10)::INT]
            )
        END AS languages,
        -- banking_info struct
        {{
            customer_since: (DATE '1990-01-01' + INTERVAL ((hash(i::BIGINT * 207) % 5475)::INT) DAY)::DATE,
            premium_customer: CASE WHEN hash(i::BIGINT * 208) % 5 = 0
                THEN 'Yes' ELSE 'No' END,
            customer_status: CASE WHEN hash(i::BIGINT * 209) % 10 = 0
                THEN 'Inactive' ELSE 'Active' END,
            last_contact_date: (DATE '2003-01-01' + INTERVAL ((hash(i::BIGINT * 210) % 730)::INT) DAY)::DATE,
            review_frequency: (['Monthly','Quarterly','Semi-Annual','Annual']
                )[1 + (hash(i::BIGINT * 2110) % 4)::INT],
            online: {{
                login: lower(
                    chr(97 + (hash(i::BIGINT * 2111) % 26)::INT) ||
                    chr(97 + (hash(i::BIGINT * 2112) % 26)::INT) ||
                    chr(97 + (hash(i::BIGINT * 2113) % 26)::INT) ||
                    chr(97 + (hash(i::BIGINT * 2114) % 26)::INT) ||
                    chr(97 + (hash(i::BIGINT * 2115) % 26)::INT) ||
                    chr(97 + (hash(i::BIGINT * 2116) % 26)::INT) ||
                    chr(97 + (hash(i::BIGINT * 2117) % 26)::INT) ||
                    chr(97 + (hash(i::BIGINT * 2118) % 26)::INT)
                ),
                pin: printf('%08x', abs(hash(i::BIGINT * 2119) % 99999999)::INT),
                trading_password: printf('%016x', abs(hash(i::BIGINT * 2120) % 99999999)::INT)
            }},
            tax: {{
                tax_id: printf('%03d-%02d-%04d',
                    (hash(i::BIGINT * 2121) % 999)::INT,
                    (hash(i::BIGINT * 2122) % 99)::INT,
                    (hash(i::BIGINT * 2123) % 9999)::INT),
                ssn: printf('%08x%08x', abs(hash(i::BIGINT * 2124) % 99999999)::INT,
                    abs(hash(i::BIGINT * 2125) % 99999999)::INT),
                tax_rate: round(0.05 + (hash(i::BIGINT * 212) % 3500)::DOUBLE / 10000.0, 4)::DOUBLE
            }},
            currency: (['USD','EUR','GBP','JPY','CHF','CAD','AUD','SEK']
                )[1 + (hash(i::BIGINT * 211) % 8)::INT]
        }} AS banking_info,
        i AS _i  -- carry forward for downstream joins
    FROM generate_series(0, {count} - 1) t(i)
),

-- =========================================================================
-- 2. Addresses: 1-3 per customer, each with 1-2 phones
-- =========================================================================
addr_nums AS (SELECT unnest(generate_series(1, 3)) AS an),

address_rows AS (
    SELECT
        c.id AS customer_id,
        an AS addr_num,
        CASE WHEN an = 1 THEN 'Yes' ELSE 'No' END AS addr_primary,
        (['Home','Business','Mailing'])[an::INT] AS addr_type,
        -- streets: 1-2 lines
        CASE WHEN hash(c._i::BIGINT * 1000 + an::BIGINT * 2201) % 2 = 0
            THEN list_value(
                ((hash(c._i::BIGINT * 1000 + an::BIGINT * 2202) % 9999) + 1)::VARCHAR || ' ' ||
                (['Main','Oak','Elm','Maple','Pine','Cedar','Walnut','Cherry','Birch','Willow']
                )[1 + (hash(c._i::BIGINT * 1000 + an::BIGINT * 2203) % 10)::INT] || ' ' ||
                (['St','Ave','Blvd','Rd','Dr','Ln','Way','Ct','Pl','Cir']
                )[1 + (hash(c._i::BIGINT * 1000 + an::BIGINT * 2204) % 10)::INT]
            )
            ELSE list_value(
                ((hash(c._i::BIGINT * 1000 + an::BIGINT * 2202) % 9999) + 1)::VARCHAR || ' ' ||
                (['Main','Oak','Elm','Maple','Pine','Cedar','Walnut','Cherry','Birch','Willow']
                )[1 + (hash(c._i::BIGINT * 1000 + an::BIGINT * 2203) % 10)::INT] || ' ' ||
                (['St','Ave','Blvd','Rd','Dr','Ln','Way','Ct','Pl','Cir']
                )[1 + (hash(c._i::BIGINT * 1000 + an::BIGINT * 2204) % 10)::INT],
                'Suite ' || ((hash(c._i::BIGINT * 1000 + an::BIGINT * 2205) % 999) + 1)::VARCHAR
            )
        END AS streets,
        CASE WHEN hash(c._i::BIGINT * 1000 + an::BIGINT * 2206) % 5 = 0
            THEN 'PO Box ' || ((hash(c._i::BIGINT * 1000 + an::BIGINT * 2207) % 99999) + 1)::VARCHAR
            ELSE NULL END AS po_box,
        (['New York','London','Tokyo','Paris','Sydney','Toronto','Zurich',
          'Amsterdam','Stockholm','Berlin','Chicago','San Francisco',
          'Singapore','Hong Kong','Mumbai']
        )[1 + (hash(c._i::BIGINT * 1000 + an::BIGINT * 2208) % 15)::INT] AS city,
        printf('%05d', (hash(c._i::BIGINT * 1000 + an::BIGINT * 2209) % 99999)::INT) AS postal_code,
        (['NY','CA','TX','FL','IL','PA','OH','GA','NC','MI',
          'ON','BC','AB','LDN','TKY']
        )[1 + (hash(c._i::BIGINT * 1000 + an::BIGINT * 2210) % 15)::INT] AS state,
        (['United States','Canada','United Kingdom','Germany','France',
          'Japan','Australia','Switzerland','Netherlands','Sweden']
        )[1 + (hash(c._i::BIGINT * 1000 + an::BIGINT * 2211) % 10)::INT] AS country,
        -- phones: 1-2 per address
        CASE WHEN hash(c._i::BIGINT * 1000 + an::BIGINT * 2220) % 2 = 0
            THEN list_value(
                {{
                    "primary": 'Yes',
                    "type": 'Home',
                    country_code: '+' || ((hash(c._i::BIGINT * 1000 + an::BIGINT * 2221) % 99) + 1)::VARCHAR,
                    area_code: printf('%03d', (hash(c._i::BIGINT * 1000 + an::BIGINT * 2222) % 999)::INT),
                    "number": printf('%03d-%04d',
                        (hash(c._i::BIGINT * 1000 + an::BIGINT * 2223) % 999)::INT,
                        (hash(c._i::BIGINT * 1000 + an::BIGINT * 2224) % 9999)::INT),
                    extension: NULL::VARCHAR
                }}
            )
            ELSE list_value(
                {{
                    "primary": 'Yes',
                    "type": 'Home',
                    country_code: '+' || ((hash(c._i::BIGINT * 1000 + an::BIGINT * 2221) % 99) + 1)::VARCHAR,
                    area_code: printf('%03d', (hash(c._i::BIGINT * 1000 + an::BIGINT * 2222) % 999)::INT),
                    "number": printf('%03d-%04d',
                        (hash(c._i::BIGINT * 1000 + an::BIGINT * 2223) % 999)::INT,
                        (hash(c._i::BIGINT * 1000 + an::BIGINT * 2224) % 9999)::INT),
                    extension: NULL::VARCHAR
                }},
                {{
                    "primary": 'No',
                    "type": 'Business',
                    country_code: '+' || ((hash(c._i::BIGINT * 1000 + an::BIGINT * 2225) % 99) + 1)::VARCHAR,
                    area_code: printf('%03d', (hash(c._i::BIGINT * 1000 + an::BIGINT * 2226) % 999)::INT),
                    "number": printf('%03d-%04d',
                        (hash(c._i::BIGINT * 1000 + an::BIGINT * 2227) % 999)::INT,
                        (hash(c._i::BIGINT * 1000 + an::BIGINT * 2228) % 9999)::INT),
                    extension: printf('%04d', (hash(c._i::BIGINT * 1000 + an::BIGINT * 2229) % 9999)::INT)
                }}
            )
        END AS phones
    FROM base_customers c
    CROSS JOIN addr_nums
    WHERE an <= 1 + (hash(c._i::BIGINT * 2200) % 3)::INT
),

-- Aggregate addresses into struct array per customer
addresses_agg AS (
    SELECT
        customer_id,
        list({{
            "primary": addr_primary,
            "type": addr_type,
            streets: streets,
            po_box: po_box,
            city: city,
            postal_code: postal_code,
            state: state,
            country: country,
            city_country: city || ', ' || country,
            phones: phones
        }} ORDER BY addr_num) AS addr_list
    FROM address_rows
    GROUP BY customer_id
),

-- Emails per customer: 1-2 emails
emails_cte AS (
    SELECT
        c.id AS customer_id,
        CASE WHEN hash(c._i::BIGINT * 2301) % 2 = 0
            THEN list_value(
                {{
                    "primary": 'Yes',
                    address: lower(
                        chr(97 + (hash(c._i::BIGINT * 2302) % 26)::INT) ||
                        chr(97 + (hash(c._i::BIGINT * 2303) % 26)::INT) ||
                        chr(97 + (hash(c._i::BIGINT * 2304) % 26)::INT) ||
                        chr(97 + (hash(c._i::BIGINT * 2305) % 26)::INT)
                    ) || '@' ||
                    (['gmail.com','yahoo.com','outlook.com','company.com','mail.com']
                    )[1 + (hash(c._i::BIGINT * 2306) % 5)::INT]
                }}
            )
            ELSE list_value(
                {{
                    "primary": 'Yes',
                    address: lower(
                        chr(97 + (hash(c._i::BIGINT * 2302) % 26)::INT) ||
                        chr(97 + (hash(c._i::BIGINT * 2303) % 26)::INT) ||
                        chr(97 + (hash(c._i::BIGINT * 2304) % 26)::INT) ||
                        chr(97 + (hash(c._i::BIGINT * 2305) % 26)::INT)
                    ) || '@' ||
                    (['gmail.com','yahoo.com','outlook.com','company.com','mail.com']
                    )[1 + (hash(c._i::BIGINT * 2306) % 5)::INT]
                }},
                {{
                    "primary": 'No',
                    address: lower(
                        chr(97 + (hash(c._i::BIGINT * 2307) % 26)::INT) ||
                        chr(97 + (hash(c._i::BIGINT * 2308) % 26)::INT) ||
                        chr(97 + (hash(c._i::BIGINT * 2309) % 26)::INT) ||
                        chr(97 + (hash(c._i::BIGINT * 2310) % 26)::INT)
                    ) || '@' ||
                    (['gmail.com','yahoo.com','outlook.com','company.com','mail.com']
                    )[1 + (hash(c._i::BIGINT * 2311) % 5)::INT]
                }}
            )
        END AS email_list
    FROM base_customers c
),

-- =========================================================================
-- 3. Accounts: 1-7 per customer
-- =========================================================================
acct_nums AS (SELECT unnest(generate_series(1, 7)) AS an),

account_base AS (
    SELECT
        c.id AS customer_id,
        c._i,
        an,
        (row_number() OVER (ORDER BY c.id, an))::BIGINT + 104130875 AS acct_id,
        ((hash(c._i::BIGINT * 100 + an::BIGINT * 302) % 20) + 1)::INT::VARCHAR AS category,
        (['James','John','Robert','Michael','William','David','Richard',
          'Joseph','Thomas','Charles','Mary','Patricia','Jennifer','Linda',
          'Elizabeth','Barbara','Susan','Jessica','Sarah','Karen',
          'Daniel','Matthew','Anthony','Mark','Donald','Steven','Paul',
          'Andrew','Joshua','Kenneth','Nancy','Betty','Margaret','Sandra',
          'Ashley','Dorothy','Kimberly','Emily','Donna','Michelle']
        )[1 + (hash(c._i::BIGINT * 201) % 40)::INT] || ' ' ||
        (['Smith','Johnson','Williams','Brown','Jones','Garcia','Miller',
          'Davis','Rodriguez','Martinez','Hernandez','Lopez','Gonzalez',
          'Wilson','Anderson','Thomas','Taylor','Moore','Jackson','Martin',
          'Lee','Perez','Thompson','White','Harris','Sanchez','Clark',
          'Ramirez','Lewis','Robinson']
        )[1 + (hash(c._i::BIGINT * 202) % 30)::INT] AS account_title,
        (['James','John','Robert','Michael','William','David','Richard',
          'Joseph','Thomas','Charles','Mary','Patricia','Jennifer','Linda',
          'Elizabeth','Barbara','Susan','Jessica','Sarah','Karen',
          'Daniel','Matthew','Anthony','Mark','Donald','Steven','Paul',
          'Andrew','Joshua','Kenneth','Nancy','Betty','Margaret','Sandra',
          'Ashley','Dorothy','Kimberly','Emily','Donna','Michelle']
        )[1 + (hash(c._i::BIGINT * 201) % 40)::INT] || ' ' ||
        left((['Smith','Johnson','Williams','Brown','Jones','Garcia','Miller',
          'Davis','Rodriguez','Martinez','Hernandez','Lopez','Gonzalez',
          'Wilson','Anderson','Thomas','Taylor','Moore','Jackson','Martin',
          'Lee','Perez','Thompson','White','Harris','Sanchez','Clark',
          'Ramirez','Lewis','Robinson']
        )[1 + (hash(c._i::BIGINT * 202) % 30)::INT], 1) AS short_title,
        upper(
            chr(65 + (hash(c._i::BIGINT * 100 + an::BIGINT * 3001) % 26)::INT) ||
            chr(65 + (hash(c._i::BIGINT * 100 + an::BIGINT * 3002) % 26)::INT) ||
            chr(65 + (hash(c._i::BIGINT * 100 + an::BIGINT * 3003) % 26)::INT) ||
            chr(65 + (hash(c._i::BIGINT * 100 + an::BIGINT * 3004) % 26)::INT) ||
            chr(65 + (hash(c._i::BIGINT * 100 + an::BIGINT * 3005) % 26)::INT) ||
            chr(65 + (hash(c._i::BIGINT * 100 + an::BIGINT * 3006) % 26)::INT)
        ) AS acct_mnemonic,
        (['USD','EUR','GBP','JPY','CHF','CAD','AUD','SEK']
        )[1 + (hash(c._i::BIGINT * 100 + an::BIGINT * 303) % 8)::INT] AS currency,
        (['USD','EUR','GBP','JPY','CHF','CAD','AUD','SEK']
        )[1 + (hash(c._i::BIGINT * 100 + an::BIGINT * 3031) % 8)::INT] AS currency_market,
        (DATE '1995-01-01' + INTERVAL (
            (hash(c._i::BIGINT * 100 + an::BIGINT * 304) % 3650)::INT
        ) DAY)::DATE AS opening_date,
        (['James Smith','John Williams','Robert Brown','Michael Davis',
          'William Johnson','David Martinez','Richard Garcia','Joseph Wilson',
          'Thomas Anderson','Charles Taylor']
        )[1 + (hash(c._i::BIGINT * 100 + an::BIGINT * 305) % 10)::INT] AS account_officer,
        TIMESTAMP '2003-06-15 00:00:00' + INTERVAL (
            (hash(c._i::BIGINT * 100 + an::BIGINT * 306) % 525600)::INT
        ) MINUTE AS last_update,
        round((hash(c._i::BIGINT * 100 + an::BIGINT * 307) % 10000000)::DOUBLE
              / 100.0, 2)::DOUBLE AS online_actual_bal,
        round((hash(c._i::BIGINT * 100 + an::BIGINT * 308) % 10000000)::DOUBLE
              / 100.0, 2)::DOUBLE AS online_cleared_bal,
        round((hash(c._i::BIGINT * 100 + an::BIGINT * 309) % 10000000)::DOUBLE
              / 100.0, 2)::DOUBLE AS working_balance,
        CASE WHEN hash(c._i::BIGINT * 100 + an::BIGINT * 310) % 2 = 0
             THEN 'Yes' ELSE 'No' END AS passbook,
        (['USD','EUR','GBP','JPY','CHF','CAD','AUD','SEK']
        )[1 + (hash(c._i::BIGINT * 100 + an::BIGINT * 311) % 8)::INT] AS charge_ccy,
        (['USD','EUR','GBP','JPY','CHF','CAD','AUD','SEK']
        )[1 + (hash(c._i::BIGINT * 100 + an::BIGINT * 312) % 8)::INT] AS interest_ccy,
        CASE WHEN hash(c._i::BIGINT * 100 + an::BIGINT * 313) % 2 = 0
             THEN 'Yes' ELSE 'No' END AS allow_netting
    FROM base_customers c
    CROSS JOIN acct_nums
    WHERE an <= 1 + (hash(c._i::BIGINT * 301) % 7)::INT
),

-- value_dates: 1-3 per account
vd_nums AS (SELECT unnest(generate_series(1, 3)) AS vn),

value_dates_rows AS (
    SELECT
        a.acct_id,
        vn,
        {{
            value_date: (DATE '2003-01-01' + INTERVAL ((hash(a.acct_id * 1000 + vn::BIGINT * 601) % 365)::INT) DAY)::DATE,
            credit_movement: round((hash(a.acct_id * 1000 + vn::BIGINT * 602) % 1000000)::DOUBLE / 100.0, 2)::DOUBLE,
            value_dated_bal: round((hash(a.acct_id * 1000 + vn::BIGINT * 603) % 5000000)::DOUBLE / 100.0, 2)::DOUBLE
        }} AS vd_struct
    FROM account_base a
    CROSS JOIN vd_nums
    WHERE vn <= 1 + (hash(a.acct_id * 600) % 3)::INT
),

value_dates_agg AS (
    SELECT
        acct_id,
        list(vd_struct ORDER BY vn) AS value_dates
    FROM value_dates_rows
    GROUP BY acct_id
),

-- inputters: 1-2 per account
inp_nums AS (SELECT unnest(generate_series(1, 2)) AS inp_n),

inputters_rows AS (
    SELECT
        a.acct_id,
        inp_n,
        {{
            value: (['SYSTEM','ADMIN','BATCH','USER1','USER2','OPERATOR','MANAGER']
                )[1 + (hash(a.acct_id * 2000 + inp_n::BIGINT * 701) % 7)::INT],
            c: round((hash(a.acct_id * 2000 + inp_n::BIGINT * 702) % 100)::DOUBLE / 10.0, 1)::DOUBLE
        }} AS inp_struct
    FROM account_base a
    CROSS JOIN inp_nums
    WHERE inp_n <= 1 + (hash(a.acct_id * 700) % 2)::INT
),

inputters_agg AS (
    SELECT
        acct_id,
        list(inp_struct ORDER BY inp_n) AS inputters
    FROM inputters_rows
    GROUP BY acct_id
),

-- holdings: 10 positions per account
hold_nums AS (SELECT unnest(generate_series(1, 10)) AS hn),

holdings_rows AS (
    SELECT
        a.acct_id,
        hn,
        {{
            symbol: upper(
                chr(65 + (hash(a.acct_id * 1000 + hn::BIGINT * 401) % 26)::INT) ||
                chr(65 + (hash(a.acct_id * 1000 + hn::BIGINT * 402) % 26)::INT) ||
                chr(65 + (hash(a.acct_id * 1000 + hn::BIGINT * 403) % 26)::INT) ||
                chr(65 + (hash(a.acct_id * 1000 + hn::BIGINT * 404) % 26)::INT)
            ),
            name: (['Basic Materials','Capital Goods','Energy','Financial',
                'Healthcare','Services','Technology','Transportation',
                'Utilities','Consumer']
            )[1 + (hash(a.acct_id * 1000 + hn::BIGINT * 405) % 10)::INT] || ' ' ||
            (['Corp','Inc','Ltd','Fund','Trust']
            )[1 + (hash(a.acct_id * 1000 + hn::BIGINT * 406) % 5)::INT],
            "type": (['Stock','Bond','Stock Fund','Bond Fund','Mixed Fund']
            )[1 + (hash(a.acct_id * 1000 + hn::BIGINT * 407) % 5)::INT],
            quantity: round(1.0 + (hash(a.acct_id * 1000 + hn::BIGINT * 408) % 999900)::DOUBLE
                / 100.0, 2)::DOUBLE
        }} AS hold_struct
    FROM account_base a
    CROSS JOIN hold_nums
),

holdings_agg AS (
    SELECT
        acct_id,
        list(hold_struct ORDER BY hn) AS holdings
    FROM holdings_rows
    GROUP BY acct_id
),

-- =========================================================================
-- 4. Build account structs and aggregate per customer
-- =========================================================================
account_structs AS (
    SELECT
        a.customer_id,
        {{
            id: a.acct_id::VARCHAR,
            category: a.category,
            account_title: a.account_title,
            short_title: a.short_title,
            mnemonic: a.acct_mnemonic,
            currency: a.currency,
            currency_market: a.currency_market,
            opening_date: a.opening_date,
            account_officer: a.account_officer,
            last_update: a.last_update,
            balance: {{
                online_actual_bal: a.online_actual_bal,
                online_cleared_bal: a.online_cleared_bal,
                working_balance: a.working_balance
            }},
            passbook: a.passbook,
            value_dates: COALESCE(vd.value_dates, list_value()),
            charge_ccy: a.charge_ccy,
            interest_ccy: a.interest_ccy,
            allow_netting: a.allow_netting,
            inputters: COALESCE(inp.inputters, list_value()),
            holdings: COALESCE(h.holdings, list_value())
        }} AS acct_struct,
        a.an
    FROM account_base a
    LEFT JOIN value_dates_agg vd ON a.acct_id = vd.acct_id
    LEFT JOIN inputters_agg inp ON a.acct_id = inp.acct_id
    LEFT JOIN holdings_agg h ON a.acct_id = h.acct_id
),

accounts_per_customer AS (
    SELECT
        customer_id,
        list(acct_struct ORDER BY an) AS accounts
    FROM account_structs
    GROUP BY customer_id
)

-- =========================================================================
-- 5. Final join: assemble the custacc table
-- =========================================================================
SELECT
    c.id,
    c.mnemonic,
    c.short_names,
    c.name,
    c.date_of_birth,
    c.gender,
    c.nationality,
    c.country_of_residence,
    c.languages,
    {{
        addresses: COALESCE(addr.addr_list, list_value()),
        emails: COALESCE(em.email_list, list_value())
    }} AS addresses,
    c.banking_info,
    COALESCE(accts.accounts, list_value()) AS accounts
FROM base_customers c
LEFT JOIN addresses_agg addr ON c.id = addr.customer_id
LEFT JOIN emails_cte em ON c.id = em.customer_id
LEFT JOIN accounts_per_customer accts ON c.id = accts.customer_id
"#
    ))?;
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
    let table_names = ["security", "custacc", "orders"];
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
