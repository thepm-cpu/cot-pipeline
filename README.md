# COT and Order Flow Pipeline

A Python pipeline that joins two views of the currency futures market into one set of weekly and daily tables:

- **Who holds what:** the weekly Commitments of Traders (COT) report from the US regulator, the CFTC.
- **Who is buying and selling:** trade-by-trade CME futures data from Databento.

It covers seven currencies: EUR, JPY, GBP, AUD, CAD, CHF and NZD.

**Status: finished.** It ran on a Windows schedule from September to November 2026. It is no longer running and is kept here to show the work.

## How it works

```mermaid
flowchart LR
    A[CFTC weekly report] --> C[pipeline.py]
    B[Databento trades, prices, open interest] --> C
    C --> D[(Local JSON caches)]
    D --> E[Weekly and daily CSV tables]
    F[Windows Task Scheduler] --> G[daily_update.bat] --> C
    G --> H[update_log.txt]
```

1. Download the COT report. If the CFTC's API fails, fall back to its yearly zip files.
2. Find which days are missing from the cache and buy only those.
3. Add up aggressive buying and selling per day, and open interest across all contract months.
4. Match the daily data to each COT report week, which normally runs Wednesday to Tuesday.
5. Write the tables.

## Problems it solves

| Problem | What the code does |
|---|---|
| Market data costs money on every request | Caches each day, prices a request before buying, and asks before spending over $1 (unless run with `--yes`) |
| A crash could damage the cache | Writes to a temporary file, then swaps it in |
| An open CSV in Excel blocks the save | Saves under another name instead of failing |
| Contracts expire every quarter, which looks like traders leaving | Finds and flags those weeks using the expiry calendar |
| Daily open interest arrives late and carries confusing timestamps | Lines it up by testing against the COT figure. Over 49 weeks the average gap was 0.00% to 0.02%, against 0.8% to 3.1% without the fix |
| A wrongly read report would give wrong tables | Checks that the five trader groups add up to zero, and warns if they don't |

## Example output

Part of the positioning table for the euro (public CFTC data, in contracts):

```
Week end         LevFunds     AssetMgr       Dealer        Small
2026-10-13        -68,001      199,918     -164,763       26,348
  change          -23,740      +10,037      +11,751         -960
2026-10-20        -68,840      190,421     -155,718       29,629
  change             -839       -9,497       +9,045       +3,281
2026-10-27        -71,574      173,249     -138,016       29,410
  change           -2,734      -17,172      +17,702         -219
```

## Files

| File | Purpose |
|---|---|
| `pipeline.py` | The main program |
| `cost_check.py` | Prices a data request before anything is bought |
| `signcheck.py` | Tests that buys and sells are labelled the right way round |
| `daily_update.bat` | Runs the daily update from Windows Task Scheduler and logs the result |
| `cloud/` | The AWS version, tested but not deployed |

## Cloud version

The [`cloud`](cloud) folder holds a setup to run this on AWS: Docker, Terraform, GitHub Actions and a Telegram bot that sends the results and any failure alerts. It is written and has 41 passing tests, but it was never deployed.

## Running it

You need Python 3 and your own Databento key. **Databento charges for data.**

```
pip install -r requirements.txt
setx DATABENTO_API_KEY "db-yourkey"
```

Open a new terminal, then:

```
python cost_check.py --years 2
python pipeline.py pilot
python pipeline.py fetch --years 2
python pipeline.py tables --ccy EUR --weeks 12
```

`daily_update.bat` uses `--yes`, so it buys missing days without asking.

## What is not here

The market data, caches, tables and logs are left out. The trade data was bought under licence, so it is not shared.

This project organises data. It does not predict prices and is not trading advice.

---

Built by **Chibuzor Ossai**, DevOps and cloud engineer · [chibuzorossai.top](https://chibuzorossai.top) · [LinkedIn](https://www.linkedin.com/in/ossai-chibuzor-0859451ba) · ossaichibuzoralex@gmail.com
