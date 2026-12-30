# Supply Chain Delay Radar

A portfolio data engineering project that finds shipments likely to be late, explains why, and shows the value at risk. **All data is synthetic.**

![Dashboard](dashboard/dashboard.png)

## Architecture
Python data generator → Databricks Free Edition (Bronze → Silver → Gold → Risk and alerts) → Power BI

## What it does
- **Bronze:** loads 6 CSV files as raw Delta tables
- **Silver:** removes duplicates, fixes dates and country names, quarantines bad rows
- **Gold:** star schema with supplier history (SCD Type 2)
- **Risk score:** rules based on supplier history, port delays and storms
- **Alerts:** processes new event files with Structured Streaming (`availableNow`)

## Results
| Measure | Value |
|---|---|
| Clean shipments | 49,004 |
| Quarantined rows | 996 |
| Delay rate | 21% |
| Alert precision / recall | 43% / 51% |
| Open value at risk | 8.98M (value × risk score) |

## Limitations
- The rules were chosen to match how the data was generated, so real data would likely score lower.
- The risk score is not a probability.
- Events are processed in batches, not continuously.
- Azure services are not used yet.
