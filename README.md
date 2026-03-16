# tpox-delta

Generates TPoX benchmark data as Delta Lake tables. Data is produced in-memory via DuckDB and written as Delta tables using delta-rs. The schema is derived from TPoX's XML data model (custacc.xsd, security.xsd, FIXML orders) but flattened into relational tables.

## Tables

| Table | TPoX Source | Rows (SF=1) | Partition | Description |
|-------|-------------|-------------|-----------|-------------|
| `security` | `security.xsd` | 20,833 (fixed) | — | Financial instruments: stocks, bonds, and funds with price data |
| `customer` | `custacc.xsd` → `Customer` | 50,000 | — | Demographics, banking status, tax info |
| `account` | `custacc.xsd` → `Account` | ~200,000 | — | 1-7 accounts per customer with balances and metadata |
| `holding` | `custacc.xsd` → `Position` | ~2,000,000 | — | 10 portfolio positions per account (symbol, type, quantity) |
| `orders` | FIXML `Order` | 500,000 | `trade_date` | Trade orders with price, quantity, side (buy/sell) |

Customer, account, and order counts scale linearly with `--scale-factor`. Securities are always 20,833.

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
