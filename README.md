# tpox-delta

Generates TPoX benchmark data as Delta Lake tables with complex/nested types. Data is produced in-memory via DuckDB and written as Delta tables using delta-rs. The schema mirrors the original TPoX XML data model (custacc.xsd, security.xsd, FIXML orders) using nested STRUCTs and arrays of STRUCTs.

## Tables

| Table | TPoX Source | Rows (SF=1) | Partition | Description |
|-------|-------------|-------------|-----------|-------------|
| `security` | `security.xsd` | 20,833 (fixed) | — | Financial instruments with nested security information and price structs |
| `custacc` | `custacc.xsd` | 50,000 | — | Customers with embedded accounts, holdings, addresses as nested structs/arrays |
| `orders` | FIXML `Order` | 500,000 | `trade_date` | Trade orders with price, quantity, side (buy/sell) |

Customer and order counts scale linearly with `--scale-factor`. Securities are always 20,833.

### `security`

| Column | Type | Description |
|--------|------|-------------|
| `id` | `INTEGER` | Security identifier |
| `symbol` | `STRING` | 4-5 char ticker symbol |
| `name` | `STRING` | Descriptive name |
| `short_name` | `STRING` | 4-char abbreviated name |
| `security_type` | `STRING` | `Stock`, `Bond`, `Stock Fund`, `Bond Fund`, or `Mixed Fund` |
| `security_information` | `STRUCT` | Nested security details (see below) |
| `price` | `STRUCT` | Nested price data (see below) |
| `pe` | `DOUBLE` | Price-to-earnings ratio |
| `yield_pct` | `DOUBLE` | Yield percentage |
| `div_per_share` | `DOUBLE` | Dividend per share |

**`security_information`** STRUCT:

| Field | Type | Description |
|-------|------|-------------|
| `stock_information` | `STRUCT` (nullable) | Populated for Stock/Bond, NULL for funds |
| ↳ `sector` | `STRING` | Industry sector |
| ↳ `industries` | `STRING[]` | 1-3 industry classifications |
| ↳ `category` | `STRUCT{capitalization, class}` | Large/Medium/Small × Value/Growth/Blend |
| ↳ `outstanding_shares` | `BIGINT` | Shares outstanding |
| `fund_information` | `STRUCT` (nullable) | Populated for funds, NULL for stocks/bonds |
| ↳ `fund_family` | `STRING` | Fund management company |
| ↳ `sector` | `STRING` | Investment sector |
| ↳ `industries` | `STRING[]` | 1-3 industry classifications |
| ↳ `asset_group` | `STRING` | Equity, Fixed Income, Balanced, etc. |
| ↳ `category` | `STRUCT{capitalization, class}` | Large/Medium/Small × Value/Growth/Blend |
| ↳ `fixed_income` | `STRUCT{duration, quality}` (nullable) | Only for Bond Funds |
| ↳ `expense_ratio` | `DOUBLE` | Fund expense ratio |
| ↳ `total_assets` | `DOUBLE` | Total fund assets |
| ↳ `min_initial_investment` | `BIGINT` | Minimum initial investment |
| ↳ `min_subsequent_investment` | `BIGINT` | Minimum subsequent investment |
| `description` | `STRING` | Business summary or fund description |

**`price`** STRUCT:

| Field | Type | Description |
|-------|------|-------------|
| `last_trade` | `DOUBLE` | Last trade price |
| `ask` | `DOUBLE` | Ask price |
| `bid` | `DOUBLE` | Bid price |
| `price_50day_avg` | `DOUBLE` | 50-day moving average |
| `price_200day_avg` | `DOUBLE` | 200-day moving average |
| `price_today` | `STRUCT` | Intraday prices |
| ↳ `previous_close` | `DOUBLE` | Previous close |
| ↳ `open` | `DOUBLE` | Opening price |
| ↳ `high` | `DOUBLE` | Day high |
| ↳ `low` | `DOUBLE` | Day low |
| `price_52week` | `STRUCT` | 52-week range |
| ↳ `low` | `DOUBLE` | 52-week low price |
| ↳ `low_date` | `DATE` | Date of 52-week low |
| ↳ `high` | `DOUBLE` | 52-week high price |
| ↳ `high_date` | `DATE` | Date of 52-week high |

### `custacc`

| Column | Type | Description |
|--------|------|-------------|
| `id` | `INTEGER` | Customer identifier |
| `mnemonic` | `STRING` | 6-char customer mnemonic |
| `short_names` | `STRING[]` | 1-2 short name entries |
| `name` | `STRUCT` | Customer name (see below) |
| `date_of_birth` | `DATE` | Date of birth |
| `gender` | `STRING` | `Male` or `Female` |
| `nationality` | `STRING` | Country of nationality |
| `country_of_residence` | `STRING` | Country of residence |
| `languages` | `STRING[]` | 1-3 spoken languages |
| `addresses` | `STRUCT` | Nested addresses and emails (see below) |
| `banking_info` | `STRUCT` | Banking and tax information (see below) |
| `accounts` | `STRUCT[]` | 1-7 accounts per customer (see below) |

**`name`** STRUCT:

| Field | Type | Description |
|-------|------|-------------|
| `title` | `STRING` | Mr, Mrs, Ms, Dr, Prof |
| `first_name` | `STRING` | First name |
| `middle_names` | `STRING[]` | 1-2 middle names |
| `last_name` | `STRING` | Last name |
| `suffix` | `STRING` (nullable) | Jr, Sr, II, III, IV |

**`addresses`** STRUCT:

| Field | Type | Description |
|-------|------|-------------|
| `addresses` | `STRUCT[]` | 1-3 physical addresses |
| ↳ `primary` | `STRING` | `Yes` or `No` |
| ↳ `type` | `STRING` | Home, Business, or Mailing |
| ↳ `streets` | `STRING[]` | 1-2 street lines |
| ↳ `po_box` | `STRING` (nullable) | PO Box number |
| ↳ `city` | `STRING` | City name |
| ↳ `postal_code` | `STRING` | Postal/ZIP code |
| ↳ `state` | `STRING` | State/province code |
| ↳ `country` | `STRING` | Country name |
| ↳ `city_country` | `STRING` | "City, Country" combined |
| ↳ `phones` | `STRUCT[]` | 1-2 phone numbers per address |
| &ensp; ↳ `primary` | `STRING` | `Yes` or `No` |
| &ensp; ↳ `type` | `STRING` | Home or Business |
| &ensp; ↳ `country_code` | `STRING` | Phone country code |
| &ensp; ↳ `area_code` | `STRING` | Area code |
| &ensp; ↳ `number` | `STRING` | Phone number |
| &ensp; ↳ `extension` | `STRING` (nullable) | Extension |
| `emails` | `STRUCT[]` | 1-2 email addresses |
| ↳ `primary` | `STRING` | `Yes` or `No` |
| ↳ `address` | `STRING` | Email address |

**`banking_info`** STRUCT:

| Field | Type | Description |
|-------|------|-------------|
| `customer_since` | `DATE` | Date customer joined |
| `premium_customer` | `STRING` | `Yes` or `No` |
| `customer_status` | `STRING` | `Active` or `Inactive` |
| `last_contact_date` | `DATE` | Last contact date |
| `review_frequency` | `STRING` | Monthly, Quarterly, Semi-Annual, Annual |
| `online` | `STRUCT` | Online banking credentials |
| ↳ `login` | `STRING` | Login username |
| ↳ `pin` | `STRING` | Encrypted PIN (hex) |
| ↳ `trading_password` | `STRING` | Encrypted trading password (hex) |
| `tax` | `STRUCT` | Tax information |
| ↳ `tax_id` | `STRING` | Tax identifier |
| ↳ `ssn` | `STRING` | Encrypted SSN (hex) |
| ↳ `tax_rate` | `DOUBLE` | Tax rate |
| `currency` | `STRING` | Preferred currency |

**`accounts`** STRUCT[] (1-7 per customer):

| Field | Type | Description |
|-------|------|-------------|
| `id` | `STRING` | Account identifier |
| `category` | `STRING` | Account category code |
| `account_title` | `STRING` | Full account title |
| `short_title` | `STRING` | Abbreviated title |
| `mnemonic` | `STRING` | 6-char account mnemonic |
| `currency` | `STRING` | Account currency |
| `currency_market` | `STRING` | Currency market |
| `opening_date` | `DATE` | Account opening date |
| `account_officer` | `STRING` | Assigned officer |
| `last_update` | `TIMESTAMP` | Last update timestamp |
| `balance` | `STRUCT` | Account balances |
| ↳ `online_actual_bal` | `DOUBLE` | Online actual balance |
| ↳ `online_cleared_bal` | `DOUBLE` | Online cleared balance |
| ↳ `working_balance` | `DOUBLE` | Working balance |
| `passbook` | `STRING` | `Yes` or `No` |
| `value_dates` | `STRUCT[]` | 1-3 value date entries |
| ↳ `value_date` | `DATE` | Value date |
| ↳ `credit_movement` | `DOUBLE` | Credit movement amount |
| ↳ `value_dated_bal` | `DOUBLE` | Value-dated balance |
| `charge_ccy` | `STRING` | Charge currency |
| `interest_ccy` | `STRING` | Interest currency |
| `allow_netting` | `STRING` | `Yes` or `No` |
| `inputters` | `STRUCT[]` | 1-2 inputter entries |
| ↳ `value` | `STRING` | Inputter name (SYSTEM, ADMIN, etc.) |
| ↳ `c` | `DOUBLE` | Inputter coefficient |
| `holdings` | `STRUCT[]` | 10 positions per account |
| ↳ `symbol` | `STRING` | Security symbol |
| ↳ `name` | `STRING` | Security name |
| ↳ `type` | `STRING` | Stock, Bond, Stock Fund, Bond Fund, Mixed Fund |
| ↳ `quantity` | `DOUBLE` | Position quantity |

### `orders`

| Column | Type | Description |
|--------|------|-------------|
| `id` | `BIGINT` | Order identifier |
| `account_id` | `BIGINT` | Reference to custacc account |
| `trade_date` | `DATE` | Trade date (partition column) |
| `side` | `STRING` | `Buy` or `Sell` |
| `order_type` | `STRING` | Market, Limit, Stop, Stop Limit |
| `currency` | `STRING` | Order currency |
| `price` | `DOUBLE` | Order price |
| `stop_price` | `DOUBLE` (nullable) | Stop price (for stop orders) |
| `quantity` | `DOUBLE` | Order quantity |
| `symbol` | `STRING` | Security symbol |
| `solicited_flag` | `STRING` | `Y` or `N` |
| `transaction_time` | `TIMESTAMP` | Transaction timestamp |

## Build

```
cargo build --release
```

## Usage

```
# SF=1 (1 batch: 50K customers, 500K orders)
cargo run --release -- --scale-factor 1 --output ./tpox_delta

# SF=10 (10 batches: 500K customers, 5M orders)
cargo run --release -- -s 10 -o ./tpox_delta_10
```

## Attribution and License

Based on the [TPoX generator](http://tpox.sourceforge.net/) which is under CPL 1.0. This project is under the modern equivalend EPL 2.0 see [LICENSE](./LICENSE)

IBM's TPoX generator project's license

```
--------------------------------------------------------------------------------
--  (C) Copyright IBM Corp. 2009
--
--  This program is made available under the terms of the Common Public 
--  License 1.0 as published by the Open Source Initiative (OSI). 
--  http://www.opensource.org/licenses/cpl1.0.php
--------------------------------------------------------------------------------


         Transaction Processing over XML (TPoX)

              http://tpox.sourceforge.net/
```
