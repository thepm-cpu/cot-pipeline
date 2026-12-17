#!/usr/bin/env python3
"""
COT + order flow pipeline for CME FX futures.

Commands:

  pilot     Small cheap EUR pull via streaming. Verifies everything works.
            Run this FIRST. Costs a few dollars.

  fetch     Full multi-year pull via Databento's batch API. Resumable.
            Only run after pilot passes.

  tables    Build the three tables from cached data. Costs nothing.

  update    Daily top-up. Buys only the days missing since the last run,
            then rewrites the daily and weekly CSVs. Run it every morning.

  compare   Rank current positioning against its own history.

  busyfill  Fill the busy and average prices for past weeks. Reads the
            files from your two-year download for free; anything they
            don't cover is priced and bought only after asking.


Setup (Windows CMD):
    pip install requests databento pandas
    setx DATABENTO_API_KEY "db-yourkey"      then reopen the terminal

Typical run:
    python pipeline.py pilot
    python pipeline.py fetch --ccy EUR JPY GBP AUD CAD CHF NZD --years 2
    python pipeline.py tables --ccy EUR --weeks 12

Daily:
    python pipeline.py update                 (add --yes for Task Scheduler)
    python pipeline.py update --no-fetch      (rewrite CSVs only, free)

Once, to refill open interest days wrongly recorded as holidays:
    python pipeline.py update --repair-oi

Once, to give past weeks their busy and average prices:
    python pipeline.py busyfill
    python pipeline.py update --no-fetch
"""

import argparse
import bisect
import csv
import json
import math
import os
import contextlib
import io
import sys
import time
import warnings
from datetime import date, datetime, time as dtime, timedelta, timezone

try:
    import requests
except ImportError:
    sys.exit("Missing dependency:  pip install requests")

CFTC_ENDPOINT = "https://publicreporting.cftc.gov/resource/gpe5-46if.json"
CFTC_ZIP = "https://www.cftc.gov/files/dea/history/fut_fin_txt_{year}.zip"
CFTC_WEEK = "https://www.cftc.gov/dea/newcot/FinFutWk.txt"
CFTC_DIR = "cftc_cache"

# Column positions in the TFF futures-only text layout, used for the
# current-week file which ships without a header row. Verified against the
# published report: the five group nets sum to zero, and reportable plus
# non-reportable longs equal open interest.
TFF_POS = {
    "date": 2, "code": 3, "oi": 7,
    "Dealer": (8, 9), "AssetMgr": (11, 12), "LevFunds": (14, 15),
    "Other": (17, 18), "Small": (22, 23),
}

# Spreading = contracts held long AND short at once, usually calendar spreads.
# Non-reportables have no spreading column in this report.
TFF_SPREAD_POS = {"Dealer": 10, "AssetMgr": 13, "LevFunds": 16, "Other": 19}
SPREAD_PREFIX = {
    "Dealer": "dealer_positions_spread",
    "AssetMgr": "asset_mgr_positions_spread",
    "LevFunds": "lev_money_positions_spread",
    "Other": "other_rept_positions_spread",
}
DATASET = "GLBX.MDP3"
FLOW_CACHE = "flow_cache.json"
PRICE_CACHE = "price_cache.json"
OI_CACHE = "oi_cache.json"
BUSY_CACHE = "busy_cache.json"
JOBS_FILE = "batch_jobs.json"
DOWNLOAD_DIR = "dbn_files"

CONTRACTS = {
    "EUR": ("099741", "6E", "Euro FX"),
    "JPY": ("097741", "6J", "Japanese yen"),
    "GBP": ("096742", "6B", "British pound"),
    "AUD": ("232741", "6A", "Australian dollar"),
    "CAD": ("090741", "6C", "Canadian dollar"),
    "CHF": ("092741", "6S", "Swiss franc"),
    "NZD": ("112741", "6N", "New Zealand dollar"),
}

ROOT_TO_CCY = {v[1]: k for k, v in CONTRACTS.items()}

GROUPS = {
    "Dealer":   ("dealer_positions_long", "dealer_positions_short"),
    "AssetMgr": ("asset_mgr_positions_long", "asset_mgr_positions_short"),
    "LevFunds": ("lev_money_positions_long", "lev_money_positions_short"),
    "Other":    ("other_rept_positions_long", "other_rept_positions_short"),
    "Small":    ("nonrept_positions_long", "nonrept_positions_short"),
}


# ------------------------------------------------------------------ storage

def load(path):
    if os.path.exists(path):
        with open(path) as fh:
            return json.load(fh)
    return {}


def save(path, obj, compact=False):
    """
    compact drops the line breaks. The busy cache holds a count for every
    price traded on every day, and one line per price would make the file
    several times larger for nothing.
    """
    tmp = path + ".tmp"
    with open(tmp, "w") as fh:
        if compact:
            json.dump(obj, fh, separators=(",", ":"))
        else:
            json.dump(obj, fh, indent=1)
    os.replace(tmp, path)          # atomic, so a crash never truncates the cache


# --------------------------------------------------------------------- CFTC

def norm(s):
    """Strip everything but letters and digits, lowercased."""
    return "".join(ch for ch in str(s).lower() if ch.isalnum())


def find_column(row, prefix):
    """
    Match a column by normalized prefix.

    The API calls it dealer_positions_long_all; the annual zip files call it
    Dealer_Positions_Long_All. Normalizing lets one parser read both sources.
    """
    p = norm(prefix)
    for key in row:
        if norm(key).startswith(p):
            return key
    return None


def to_int(v):
    try:
        return int(float(str(v).strip().replace(",", "")))
    except (TypeError, ValueError):
        return 0


def cftc_session():
    s = requests.Session()
    s.headers.update({
        "User-Agent": "cot-flow-pipeline/1.0 (research script; python-requests)",
        "Accept": "*/*",
    })
    token = os.environ.get("CFTC_APP_TOKEN")
    if token:
        s.headers["X-App-Token"] = token
    return s


_SESSION = None


def session():
    global _SESSION
    if _SESSION is None:
        _SESSION = cftc_session()
    return _SESSION


def _rows_from_api(code, weeks, retries=2):
    """Socrata API on publicreporting.cftc.gov."""
    params = {
        "$where": f"cftc_contract_market_code='{code}'",
        "$order": "report_date_as_yyyy_mm_dd DESC",
        "$limit": weeks + 1,
    }
    last = None
    for attempt in range(retries):
        try:
            resp = session().get(CFTC_ENDPOINT, params=params, timeout=30)
            if resp.status_code in (403, 429):
                last = f"HTTP {resp.status_code} from publicreporting.cftc.gov"
                time.sleep(1 + attempt)
                continue
            resp.raise_for_status()
            return resp.json()
        except requests.RequestException as exc:
            last = str(exc)
            time.sleep(1 + attempt)
    raise RuntimeError(last or "API request failed")


def _rows_from_zip(code, weeks, years_back=2):
    """
    Annual TFF text files from www.cftc.gov.

    This is a DIFFERENT host to the API, so it often works when
    publicreporting.cftc.gov refuses the connection outright.
    Downloaded zips are cached - each year is fetched once, ever.
    """
    import io as _io
    import zipfile
    import csv as _csv

    os.makedirs(CFTC_DIR, exist_ok=True)
    this_year = date.today().year
    rows, errors = [], []

    for year in range(this_year - years_back, this_year + 1):
        path = os.path.join(CFTC_DIR, f"fut_fin_txt_{year}.zip")
        # Past years are final and kept forever. The current year gains a row
        # every Friday, so a cached copy goes stale within days - refresh it.
        stale = True
        if os.path.exists(path):
            age_days = (time.time() - os.path.getmtime(path)) / 86400
            stale = (year == this_year and age_days > 1)
        if stale:
            try:
                r = session().get(CFTC_ZIP.format(year=year), timeout=180)
                if r.status_code != 200:
                    errors.append(f"{year}: HTTP {r.status_code}")
                    continue
                with open(path, "wb") as fh:
                    fh.write(r.content)
                print(f"  downloaded CFTC {year} ({len(r.content) // 1024} KB)")
            except requests.RequestException as exc:
                errors.append(f"{year}: {exc}")
                continue

        try:
            with zipfile.ZipFile(path) as z:
                inner = next(n for n in z.namelist() if not n.endswith("/"))
                with z.open(inner) as fh:
                    text = _io.TextIOWrapper(fh, encoding="utf-8", errors="replace")
                    for row in _csv.DictReader(text):
                        col = find_column(row, "cftc_contract_market_code")
                        if col and str(row[col]).strip().strip('"') == code:
                            rows.append(row)
        except (zipfile.BadZipFile, StopIteration) as exc:
            os.remove(path)          # corrupt download; force a clean retry
            errors.append(f"{year}: bad zip ({exc})")

    if not rows:
        raise RuntimeError("no rows from www.cftc.gov. " + "; ".join(errors))
    return rows


def _records_from_week(code):
    """
    The current-week file, https://www.cftc.gov/dea/newcot/FinFutWk.txt

    The year archive can lag the newest release by days, which is exactly how
    a September report goes missing from an August-looking table. This file
    always carries the latest Tuesday, so it is fetched fresh every run and
    wins on any date it shares with the archive.

    It has no header row, so columns are read by position.
    """
    import io as _io
    import csv as _csv

    text = session().get(CFTC_WEEK, timeout=60).text
    out = {}
    for row in _csv.reader(_io.StringIO(text)):
        if len(row) <= TFF_POS["Small"][1]:
            continue
        if row[TFF_POS["code"]].strip().strip('"') != code:
            continue
        try:
            when = datetime.strptime(row[TFF_POS["date"]].strip()[:10], "%Y-%m-%d").date()
        except ValueError:
            continue
        rec = {"date": when, "oi": to_int(row[TFF_POS["oi"]])}
        for g in GROUPS:
            li, si = TFF_POS[g]
            lng, sht = to_int(row[li]), to_int(row[si])
            # Net hides the size of the bet. +263,253 net could be 468k long
            # against 205k short, or 263k long against nothing. Keep both.
            rec[g] = lng - sht
            rec[g + "_long"] = lng
            rec[g + "_short"] = sht
            if g in TFF_SPREAD_POS:
                rec[g + "_spread"] = to_int(row[TFF_SPREAD_POS[g]])
        out[when] = rec
    return out


_API_DEAD = False


def fetch_cot(code, weeks):
    """Archive for history, current-week file for the newest Tuesday."""
    global _API_DEAD
    if _API_DEAD:
        # The Socrata endpoint failed once already this run. Seven currencies
        # should not each wait for the same timeout and print the same notice.
        rows = _rows_from_zip(code, weeks)
    else:
        try:
            rows = _rows_from_api(code, weeks)
        except Exception as exc:
            print(f"  API unavailable ({exc}); using www.cftc.gov for the rest of this run")
            _API_DEAD = True
            rows = _rows_from_zip(code, weeks)

    by_date = {}
    for row in rows or []:
        dcol = find_column(row, "report_date_as_yyyy")
        if not dcol:
            continue
        raw = str(row[dcol]).strip().strip('"')[:10]
        try:
            when = datetime.strptime(raw, "%Y-%m-%d").date()
        except ValueError:
            continue
        rec = {"date": when,
               "oi": to_int(row.get(find_column(row, "open_interest_all")))}
        for label, (lp, sp) in GROUPS.items():
            lc, sc = find_column(row, lp), find_column(row, sp)
            if lc and sc:
                lng, sht = to_int(row.get(lc)), to_int(row.get(sc))
                rec[label] = lng - sht
                rec[label + "_long"] = lng
                rec[label + "_short"] = sht
            else:
                rec[label] = None
            spc = find_column(row, SPREAD_PREFIX[label]) if label in SPREAD_PREFIX else None
            if spc:
                rec[label + "_spread"] = to_int(row.get(spc))
        by_date[when] = rec

    try:
        latest = _records_from_week(code)
        fresh = [d for d in latest if d not in by_date]
        by_date.update(latest)
        if fresh:
            print(f"  current-week file added {max(fresh)}")
    except Exception as exc:
        print(f"  current-week file unavailable: {exc}", file=sys.stderr)

    if not by_date:
        return []

    out = [by_date[d] for d in sorted(by_date)][-(weeks + 1):]

    for i, rec in enumerate(out):
        prev = out[i - 1] if i > 0 else None
        rec["oi_chg"] = rec["oi"] - prev["oi"] if prev else None
        for g in GROUPS:
            rec[g + "_chg"] = (rec[g] - prev[g]) if (prev and rec[g] is not None
                                                     and prev[g] is not None) else None
            # Separate the legs, so "added long" and "covered short" stop
            # looking identical in the net column.
            for leg in ("_long", "_short"):
                a = rec.get(g + leg)
                b = prev.get(g + leg) if prev else None
                rec[g + leg + "_chg"] = (a - b) if (a is not None and b is not None) else None
                # Percentage change reads across currencies; +21,031 means
                # nothing without knowing the base it grew from.
                rec[g + leg + "_chg_pct"] = (100.0 * (a - b) / b) if (a is not None and b) else None
            # Change in lopsidedness, in percentage points. Says whether they
            # leaned further one way, independent of how much they traded.
            tn = tilt(rec, g)
            tp = tilt(prev, g) if prev else None
            rec[g + "_tilt_chg"] = (tn - tp) if (tn is not None and tp is not None) else None
    return out[1:] if len(out) > 1 else out


# ---------------------------------------------------------------- Databento

def client():
    try:
        import databento as db
    except ImportError:
        sys.exit("Missing dependency:  pip install databento")
    if not os.environ.get("DATABENTO_API_KEY"):
        sys.exit("No API key. Run:  setx DATABENTO_API_KEY \"db-yourkey\"  then reopen the terminal.")
    return db.Historical()


def utc_now():
    """The clock Databento and the exchange keep. Lagos runs an hour ahead."""
    return datetime.now(timezone.utc)


def utc_today():
    return utc_now().date()


def at_midnight(d):
    """Midnight UTC at the start of a day - the edge requests are cut on."""
    return datetime.combine(d, dtime(0), tzinfo=timezone.utc)


_RANGE_MEMO = {}


def available_end(cli, schema):
    """
    The newest moment Databento can serve for this schema, right now.

    A request that ends past it is refused (422, data_end_after_available_end).
    Read once per run. None if it cannot be read; callers then stop at
    midnight UTC, which is what the pipeline always did before.
    """
    if "raw" not in _RANGE_MEMO:
        try:
            _RANGE_MEMO["raw"] = cli.metadata.get_dataset_range(dataset=DATASET)
        except Exception as exc:
            print(f"  Could not read how recent Databento's data is ({exc}).\n"
                  f"  Stopping at midnight UTC this run, as before.")
            _RANGE_MEMO["raw"] = None
    raw = _RANGE_MEMO["raw"]
    if not isinstance(raw, dict):
        return None
    val = None
    per = raw.get("schema")
    if isinstance(per, dict) and isinstance(per.get(schema), dict):
        val = per[schema].get("end")
    val = val or raw.get("end") or raw.get("end_date")
    if not val:
        return None
    try:
        import pandas as pd
        ts = pd.Timestamp(val)
        ts = ts.tz_localize("UTC") if ts.tzinfo is None else ts.tz_convert("UTC")
        return ts.floor("s").to_pydatetime()
    except Exception:
        return None


def mark_empty_days(flow, root, start, end, recent_cutoff, sundays=False):
    """
    Days that return no data - market holidays - never get cached, so
    uncached_spans requests them again on every run and the job fails.
    Record them as empty so they are skipped in future. Days too recent
    to have settled are left alone so they can be fetched later.
    """
    bucket = flow.setdefault(root, {})
    marked = 0
    d = start
    while d <= end:
        trading = d.weekday() < 5 or (sundays and d.weekday() == 6)
        if trading and d.isoformat() not in bucket and d < recent_cutoff:
            bucket[d.isoformat()] = {"buy": 0, "sell": 0, "unknown": 0, "empty": True}
            marked += 1
        d += timedelta(days=1)
    return marked


def symbol_for(root, parent):
    return ([f"{root}.FUT"], "parent") if parent else ([f"{root}.v.0"], "continuous")


def uncached_spans(root, start, end, flow, merge_gap=14):
    """
    Contiguous weekday ranges not already in the daily cache.

    Without this, re-running fetch re-downloads and re-charges for days you
    already have. Weekends never break a span. Small gaps of cached days are
    merged back in, because paying for a handful of duplicate days is cheaper
    than the overhead of many tiny batch jobs.
    """
    have = set(flow.get(root, {}))
    spans, cur = [], None
    d = start
    while d <= end:
        if d.weekday() < 5:
            if d.isoformat() not in have:
                cur = [d, d] if cur is None else [cur[0], d]
            elif cur is not None:
                spans.append(tuple(cur))
                cur = None
        d += timedelta(days=1)
    if cur is not None:
        spans.append(tuple(cur))

    merged = []
    for s in spans:
        if merged and (s[0] - merged[-1][1]).days <= merge_gap:
            merged[-1] = (merged[-1][0], s[1])
        else:
            merged.append(s)
    return merged


def aggregate_trades(df, flow, root):
    """
    Fold a trades DataFrame into daily aggressive buy / sell volume.

    Databento convention, confirmed against their schema docs:
        side 'B' = buy aggressor  (lifted the offer)  -> positive
        side 'A' = sell aggressor (hit the bid)       -> negative
        side 'N' = venue gave no side                 -> excluded, counted
    """
    if df.empty:
        return 0
    df = df.reset_index()
    ts = "ts_recv" if "ts_recv" in df.columns else "ts_event"
    df["day"] = df[ts].dt.tz_convert("UTC").dt.date

    bucket = flow.setdefault(root, {})
    for day, chunk in df.groupby("day"):
        prev = bucket.get(day.isoformat(), {"buy": 0, "sell": 0, "unknown": 0})
        bucket[day.isoformat()] = {
            "buy": prev["buy"] + int(chunk.loc[chunk["side"] == "B", "size"].sum()),
            "sell": prev["sell"] + int(chunk.loc[chunk["side"] == "A", "size"].sum()),
            "unknown": prev["unknown"] + int(chunk.loc[chunk["side"] == "N", "size"].sum()),
        }
    return len(df)


def aggregate_bars(df, prices, root):
    """Daily close, used only to sanity check the delta sign."""
    if df.empty:
        return
    df = df.reset_index()
    ts = "ts_recv" if "ts_recv" in df.columns else "ts_event"
    df["day"] = df[ts].dt.tz_convert("UTC").dt.date
    bucket = prices.setdefault(root, {})
    for day, chunk in df.groupby("day"):
        bucket[day.isoformat()] = float(chunk["close"].iloc[-1])


# -------------------------------------------------------------- busy price
#
# Where the contracts actually changed hands, week by week.
#
# BUSY_CACHE keeps, for each day and each contract month, how many
# contracts traded at each price, and the last price before the daily
# close. Each week then gets two levels on its report row:
#
#   busy_pips     the price where the most contracts traded that week
#   average_pips  the average price of all the week's trades
#
# Both are counted in pips from that week's closing price, on the chart you
# trade: EUR/USD, GBP/USD, AUD/USD, NZD/USD, USD/JPY, USD/CAD, USD/CHF. Pips,
# not prices, because a futures price is not the price on your chart. The
# future carries the interest-rate gap between the two currencies, which
# puts it tens of pips away, and that gap shrinks as expiry nears. Measured
# from a close, the gap cancels out.

# How each future sits against the chart you trade: turned over or not, and
# the size of one pip on that chart. The yen, Canadian dollar and Swiss
# franc futures are priced in dollars per unit of the foreign currency, the
# opposite way round to USD/JPY, USD/CAD and USD/CHF.
CHART = {
    "6E": (False, 0.0001), "6B": (False, 0.0001), "6A": (False, 0.0001),
    "6N": (False, 0.0001), "6J": (True, 0.01), "6C": (True, 0.0001),
    "6S": (True, 0.0001),
}

# In the week the front month changes, the old month and the new one trade
# at different prices, so they can't be counted together. A week is
# measured in the month trading at its close. If that month holds less than
# this share of the week's contracts, the levels are left blank rather
# than guessed.
BUSY_MIN_SHARE = 0.5

# Rows per piece when reading a big file, so a month of trades never has to
# sit in memory at once.
BUSY_CHUNK = 500_000


def session_close(day):
    """
    16:00 Chicago on this date, when CME's FX day ends.

    That is 17:00 New York, the same moment the daily candles on an FX
    chart close, so a level measured from it can be counted off your own
    chart.
    """
    import pandas as pd
    ts = pd.Timestamp(datetime.combine(day, dtime(16, 0)))
    return ts.tz_localize("America/Chicago").tz_convert("UTC")


def busy_counts(df):
    """
    One frame of trades as {day: {contract: {"at": {price: contracts},
    "last": (time, price)}, "*": all contracts that day}}.

    Days are the same UTC dates the delta uses. Each contract month is kept
    apart, by the exchange's id for it: trades are fetched as the front
    month, and in the week that changes, the old and new months trade at
    different prices. Prices are kept exact, so the weekly levels can be
    worked out any way later without buying the trades again. "last" is
    the final trade before the daily close. "*" counts every contract
    before anything is left out, so a day can be checked against the delta
    cache, which was built from the very same trades.
    """
    out = {}
    if df is None or getattr(df, "empty", True):
        return out
    df = df.reset_index()
    if not {"price", "size"}.issubset(df.columns):
        return out
    ts = "ts_recv" if "ts_recv" in df.columns else "ts_event"
    for day, n in df.groupby(df[ts].dt.tz_convert("UTC").dt.date)["size"].sum().items():
        out[day.isoformat()] = {"*": int(n)}
    df = df[df["price"].notna() & (df["price"] > 0) & (df["size"] > 0)]
    if "symbol" in df.columns:
        # Calendar spreads are priced as the gap between two months, not as
        # a price. They only turn up in trades fetched by parent symbol.
        df = df[~df["symbol"].astype(str).str.contains(r"[-:]", regex=True)]
    if df.empty:
        return out
    key = "instrument_id" if "instrument_id" in df.columns else None
    days = df[ts].dt.tz_convert("UTC").dt.date
    for day, chunk in df.groupby(days):
        cut = session_close(day)
        entry = out.setdefault(day.isoformat(), {})
        parts = chunk.groupby(key) if key else [("front", chunk)]
        for inst, c in parts:
            at = c.groupby(c["price"].round(7))["size"].sum()
            before = c[c[ts] < cut].sort_values(ts, kind="stable")
            last = None
            if not before.empty:
                last = (int(before[ts].iloc[-1].value), float(before["price"].iloc[-1]))
            entry[str(inst)] = {"at": {f"{p:.7f}": int(s) for p, s in at.items()},
                                "last": last}
    return out


def merge_busy(into, part):
    """Fold one frame's counts into another, for files read in pieces."""
    for ds, insts in part.items():
        day = into.setdefault(ds, {})
        for inst, e in insts.items():
            if inst == "*":
                day["*"] = day.get("*", 0) + e
                continue
            have = day.get(inst)
            if have is None:
                day[inst] = {"at": dict(e["at"]), "last": e["last"]}
                continue
            for p, s in e["at"].items():
                have["at"][p] = have["at"].get(p, 0) + s
            if e["last"] and (not have["last"] or e["last"][0] >= have["last"][0]):
                have["last"] = e["last"]
    return into


def store_busy(busy, root, counts, only=None, expect=None):
    """
    Write days into the cache, replacing whatever was there.

    Replacing rather than adding means reading the same trades twice can
    never double a count. Every download covers whole UTC days, so each
    day arrives complete. only limits the write to the days given.

    expect is each day's total from the delta cache. A file on disk can be
    cut short - an interrupted copy - and still read without an error,
    handing back some days in part. A day is only kept when its total
    matches, so a broken file can never pass for a complete one.
    """
    bucket = busy.setdefault(root, {})
    n = 0
    for ds, insts in counts.items():
        if only is not None and ds not in only:
            continue
        if expect is not None and insts.get("*") != expect.get(ds):
            continue
        bucket[ds] = {inst: {"vol": sum(e["at"].values()),
                             "close": None if not e["last"] else e["last"][1],
                             "at": e["at"]}
                      for inst, e in insts.items() if inst != "*"}
        n += 1
    return n


def aggregate_busy(df, busy, root):
    """Contracts traded at each price, by day and contract month."""
    return store_busy(busy, root, busy_counts(df))


def half_up(x):
    """Round to the nearest whole number, halves always up, so every band is
    the same width. Python's round() sends halves to the even number, which
    would give some bands two price steps and others one."""
    return int(math.floor(x + 0.5 + 1e-9))


def week_levels(busy_days, day_list, end_day, root):
    """
    (busy_pips, average_pips) for the days given, counted from end_day's
    close on your chart. Plus is above the close, minus below.

    busy: the price where the most contracts traded. Trades are grouped in
    bands one chart pip wide, laid evenly on the future's own price steps.
    Banding on the chart's scale instead would give some bands more price
    steps than others on the three turned-over pairs, and those bands
    would win for no real reason.

    average: the average price of every contract traded.

    None when the week can't be measured cleanly: a day of it has not been
    counted yet, or the front month changed and the month at the close
    holds under half the week.
    """
    if not busy_days or not day_list:
        return None, None
    if any(ds not in busy_days for ds in day_list):
        return None, None
    inverted, pip = CHART.get(root, (False, 0.0001))

    def chart(p):
        return 1.0 / p if inverted else p

    vol = {}
    for ds in day_list:
        for inst, e in busy_days[ds].items():
            vol[inst] = vol.get(inst, 0) + e.get("vol", 0)
    total = sum(vol.values())
    if not total:
        return None, None

    # The close to measure from: the end day's, or the last one before it.
    # The contract month trading at that close is the one the week is
    # measured in.
    inst = close = None
    for ds in sorted((x for x in day_list if x <= end_day), reverse=True):
        closes = [(vol.get(i, 0), i) for i, e in busy_days[ds].items() if e.get("close")]
        if closes:
            inst = max(closes)[1]
            close = busy_days[ds][inst]["close"]
            break
    if close is None or vol.get(inst, 0) < BUSY_MIN_SHARE * total:
        return None, None

    at = {}
    for ds in day_list:
        e = busy_days[ds].get(inst)
        if e:
            for p, s in e["at"].items():
                p = float(p)
                at[p] = at.get(p, 0) + s
    prices = sorted(at)
    steps = [round(b - a, 9) for a, b in zip(prices, prices[1:])]
    tick = min((s for s in steps if s > 0), default=None)
    pip_future = pip * close * close if inverted else pip     # one chart pip, in futures units
    width = pip_future if not tick else max(1, round(pip_future / tick)) * tick

    bands, wsum, vsum = {}, 0.0, 0
    for p, s in at.items():
        b = half_up((p - close) / width)
        bands[b] = bands.get(b, 0) + s
        wsum += chart(p) * s
        vsum += s
    average = wsum / vsum
    top = max(bands.values())
    best = min((b for b, s in bands.items() if s == top),
               key=lambda b: abs(chart(close + b * width) - average))
    return (half_up((chart(close + best * width) - chart(close)) / pip),
            half_up((average - chart(close)) / pip))


def as_pips(v):
    """A missing level reads as a dash."""
    return "-" if v is None else f"{v:+d} pips"


# ------------------------------------------------------------------- pilot

def cmd_pilot(args):
    """Cheap end-to-end test on one currency before committing the budget."""
    cli = client()
    root = CONTRACTS[args.ccy][1]
    end = date.today() - timedelta(days=1)
    start = end - timedelta(days=args.days)
    oi_start = end - timedelta(days=max(args.oi_days or 0, args.days))
    symbols, stype = symbol_for(root, False)

    q = dict(dataset=DATASET, symbols=symbols, stype_in=stype,
             start=start.isoformat(), end=end.isoformat())

    trade_cost = cli.metadata.get_cost(schema="trades", **q)
    bar_cost = cli.metadata.get_cost(schema="ohlcv-1d", **q)
    total = trade_cost + bar_cost

    print(f"Pilot: {args.ccy} ({symbols[0]}), {start} to {end}")
    print(f"  trades   ${trade_cost:.2f}")
    print(f"  daily bars ${bar_cost:.2f}")
    print(f"  total    ${total:.2f}")
    if not args.yes and input("Proceed? [y/N] ").strip().lower() != "y":
        sys.exit("Cancelled. Nothing charged.")

    flow, prices = load(FLOW_CACHE), load(PRICE_CACHE)

    print("\nDownloading trades...")
    n = aggregate_trades(cli.timeseries.get_range(schema="trades", **q).to_df(), flow, root)
    print(f"  {n:,} trade records")
    save(FLOW_CACHE, flow)

    print("Downloading daily bars...")
    aggregate_bars(cli.timeseries.get_range(schema="ohlcv-1d", **q).to_df(), prices, root)
    save(PRICE_CACHE, prices)

    validate(root, flow, prices)


def validate(root, flow, prices):
    """
    The check that matters: on days price rose, was delta usually positive?

    If this comes back inverted, the side convention is not what I assumed
    and every downstream number has the wrong sign. Better to find out now.
    """
    days = flow.get(root, {})
    px = prices.get(root, {})
    label = f"{ROOT_TO_CCY.get(root, '?')} ({root})"
    dates = sorted(set(days) & set(px))
    if len(dates) < 5:
        print(f"\n{label}: not enough overlapping days to validate.")
        return

    agree = disagree = flat = 0
    unknown_share = 0.0
    for i in range(1, len(dates)):
        d, p = dates[i], dates[i - 1]
        delta = days[d]["buy"] - days[d]["sell"]
        ret = px[d] - px[p]
        tot = days[d]["buy"] + days[d]["sell"]
        if tot:
            unknown_share += days[d]["unknown"] / (tot + days[d]["unknown"])
        if delta == 0 or ret == 0:
            flat += 1
        elif (delta > 0) == (ret > 0):
            agree += 1
        else:
            disagree += 1

    n = agree + disagree
    rate = 100.0 * agree / n if n else 0.0
    print("\n" + "=" * 60)
    print(f"VALIDATION - {label}")
    print("=" * 60)
    print(f"Date range:           {dates[0]} to {dates[-1]}")
    print(f"Days compared:        {n}")
    print(f"Delta agreed with price direction: {agree}  ({rate:.1f}%)")
    print(f"Disagreed:            {disagree}")
    print(f"Unclassified volume:  {100 * unknown_share / max(len(dates) - 1, 1):.2f}% average")
    print("-" * 60)
    if rate >= 60:
        print("Delta tracks daily price direction.")
    elif rate <= 40:
        print("Delta runs OPPOSITE to daily price direction.")
        print("Check the sign convention with signcheck.py before trusting this currency.")
    else:
        print("No clear daily relationship. Expected - daily aggregation is a weak test.")
        print("Run signcheck.py if you want a definitive read on the sign convention.")
    print("=" * 60)


# ------------------------------------------------------------------- fetch

def cmd_fetch(args):
    """Batch pull. Submits jobs, polls, downloads, aggregates, caches."""
    cli = client()
    jobs = load(JOBS_FILE)
    end = date.today() - timedelta(days=1)
    start = end - timedelta(days=int(365.25 * args.years))
    os.makedirs(DOWNLOAD_DIR, exist_ok=True)

    # Price only what is missing. Anything already cached is skipped,
    # so re-running never pays twice for the same day.
    flow = load(FLOW_CACHE)
    print(f"Pricing {start} to {end}, skipping cached days (free)...\n")
    grand = 0.0
    plan = []
    for ccy in args.ccy:
        root = CONTRACTS[ccy][1]
        symbols, stype = symbol_for(root, args.parent)
        spans = uncached_spans(root, start, end, flow)
        if not spans:
            print(f"  {ccy:<5} fully cached, nothing to buy")
            continue

        sub = 0.0
        for s, e in spans:
            c = cli.metadata.get_cost(
                dataset=DATASET, symbols=symbols, stype_in=stype, schema="trades",
                start=s.isoformat(), end=(e + timedelta(days=1)).isoformat(),
            )
            sub += c
            plan.append((ccy, root, symbols, stype, "trades", s, e))

        b = cli.metadata.get_cost(
            dataset=DATASET, symbols=symbols, stype_in=stype, schema="ohlcv-1d",
            start=start.isoformat(), end=end.isoformat(),
        )
        plan.append((ccy, root, symbols, stype, "ohlcv-1d", start, end))

        cached = len(flow.get(root, {}))
        note = f"  ({cached} days already cached)" if cached else ""
        print(f"  {ccy:<5} trades ${sub:>7.2f}   bars ${b:>5.2f}   "
              f"{len(spans)} span(s){note}")
        grand += sub + b

    if not plan:
        print("\nEverything is already cached. Nothing to buy.")
        return

    print(f"\n  TOTAL ${grand:.2f}")
    if grand > args.budget:
        print(f"  OVER your ${args.budget:.2f} budget by ${grand - args.budget:.2f}")
    else:
        print(f"  Leaves ${args.budget - grand:.2f} of your budget")
    if not args.yes and input("\nSubmit these jobs? [y/N] ").strip().lower() != "y":
        sys.exit("Cancelled. Nothing charged.")

    recent_cutoff = date.today() - timedelta(days=4)
    flow = load(FLOW_CACHE)
    submitted = skipped = 0

    for ccy, root, symbols, stype, schema, s, e in plan:
        key = f"{ccy}:{schema}:{s}:{e}:{stype}"
        if key in jobs:
            print(f"Already submitted: {key} -> {jobs[key]['id']}")
            continue
        try:
            job = cli.batch.submit_job(
                dataset=DATASET, symbols=symbols, stype_in=stype, schema=schema,
                start=s.isoformat(), end=(e + timedelta(days=1)).isoformat(),
                encoding="dbn", compression="zstd", split_duration="month",
            )
        except Exception as exc:
            if "no_data" in str(exc) or "422" in str(exc):
                # Holiday, or a day too recent to have settled. Not an error.
                n = mark_empty_days(flow, root, s, e, recent_cutoff) if schema == "trades" else 0
                note = f", marked {n} day(s) as holiday" if n else ", too recent - will retry later"
                print(f"  {ccy} {schema} {s}..{e}: no data{note}")
                skipped += 1
                continue
            print(f"  {ccy} {schema} {s}..{e}: submit failed - {exc}", file=sys.stderr)
            skipped += 1
            continue
        jobs[key] = {"id": job["id"], "ccy": ccy, "root": root,
                     "schema": schema, "done": False}
        save(JOBS_FILE, jobs)
        submitted += 1
        print(f"Submitted {key} -> {job['id']}")

    save(FLOW_CACHE, flow)
    if skipped:
        print(f"\n{submitted} job(s) submitted, {skipped} span(s) had no data.")
    if not submitted:
        print("Nothing to download. Your cache is already current.")
        return

    poll_and_process(cli, jobs, args.poll)


def poll_and_process(cli, jobs, poll_secs):
    pending = [k for k, v in jobs.items() if not v["done"]]
    if not pending:
        print("\nAll jobs already processed.")
        return

    print(f"\nWaiting on {len(pending)} job(s). Safe to Ctrl-C and re-run later.")
    flow, prices = load(FLOW_CACHE), load(PRICE_CACHE)

    while pending:
        ready = {j["id"] for j in cli.batch.list_jobs(states="done")}
        progressed = False
        for key in list(pending):
            info = jobs[key]
            if info["id"] not in ready:
                continue
            print(f"\nReady: {key}")
            paths = cli.batch.download(job_id=info["id"], output_dir=DOWNLOAD_DIR)
            import databento as db
            for path in paths:
                if not str(path).endswith((".dbn", ".dbn.zst")):
                    continue
                df = db.DBNStore.from_file(path).to_df()
                if info["schema"] == "trades":
                    n = aggregate_trades(df, flow, info["root"])
                    print(f"  {os.path.basename(str(path))}: {n:,} trades")
                else:
                    aggregate_bars(df, prices, info["root"])
            save(FLOW_CACHE, flow)
            save(PRICE_CACHE, prices)
            info["done"] = True
            save(JOBS_FILE, jobs)
            pending.remove(key)
            progressed = True

        if pending and not progressed:
            print(f"  {len(pending)} still processing... waiting {poll_secs}s")
            time.sleep(poll_secs)

    print("\nAll jobs downloaded and cached.")
    for root in flow:
        validate(root, flow, prices)


# ------------------------------------------------------------------ tables

def weekly_close(px_map, cot_dates):
    """The settlement price on each COT Tuesday, or the nearest earlier one."""
    have = sorted(px_map)
    out = {}
    for tue in cot_dates:
        earlier = [x for x in have if x <= tue.isoformat()]
        out[tue] = px_map[earlier[-1]] if earlier else None
    return out


def usd(contracts, root, close):
    """
    Contracts to dollars.

    A contract is a fixed quantity of the foreign currency - 125,000 euros,
    12,500,000 yen - and the futures price is dollars per unit of it. So
    contracts x size x price gives the dollar face value of the position.
    This is why contract counts cannot be compared across currencies: 10,000
    euro contracts is roughly $1.4bn, 10,000 yen contracts about $0.8bn.
    """
    if contracts is None or close is None or root not in CONTRACT_SIZE:
        return None
    return contracts * CONTRACT_SIZE[root] * close


def fmt_usd(v):
    if v is None:
        return "-"
    if abs(v) >= 1e9:
        return f"{v / 1e9:+,.1f}bn"
    if abs(v) >= 1e6:
        return f"{v / 1e6:+,.0f}m"
    return f"{v / 1e6:+,.1f}m"


def weekly_price(px_map, cot_dates):
    """
    Close-to-close price change across each COT window.

    Measured on exactly the same Tuesday-to-Tuesday boundary as the
    positioning change, so the two columns describe the same stretch of
    time. Falls back to the nearest earlier close when a Tuesday is a
    holiday.
    """
    have = sorted(px_map)

    def close_at(d):
        earlier = [x for x in have if x <= d.isoformat()]
        return px_map[earlier[-1]] if earlier else None

    out = {}
    for i, tue in enumerate(cot_dates):
        prev = cot_dates[i - 1] if i else tue - timedelta(days=7)
        a, b = close_at(prev), close_at(tue)
        out[tue] = ((b - a) / a * 100.0) if (a and b) else None
    return out


def weekly_delta(day_cache, cot_dates):
    """
    COT is as of Tuesday close, so each flow window runs Wednesday to Tuesday.
    Misaligning this makes the two columns disagree for no real reason.
    """
    out = {}
    for i, tue in enumerate(cot_dates):
        start = cot_dates[i - 1] + timedelta(days=1) if i else tue - timedelta(days=6)
        buy = sell = unknown = covered = 0
        d = start
        while d <= tue:
            e = day_cache.get(d.isoformat())
            if e:
                buy += e["buy"]
                sell += e["sell"]
                unknown += e["unknown"]
                if not e.get("empty"):
                    covered += 1
            d += timedelta(days=1)
        out[tue] = {"buy": buy, "sell": sell, "delta": buy - sell,
                    "total": buy + sell, "unknown": unknown, "days": covered}
    return out


def fmt(n, signed=False):
    if n is None:
        return "-"
    return f"{n:+,}" if signed else f"{n:,}"


def pct(part, whole):
    return f"{100.0 * part / whole:+.1f}%" if whole else "-"


def dominant(rec):
    """
    Which group holds the biggest one-way position this week, and how big.
    Uses all five groups including Other, which the table does not print.
    """
    scored = [(abs(rec[g]), g) for g in GROUPS if rec.get(g) is not None]
    if not scored:
        return "-"
    _, group = max(scored)
    net = rec[group]
    return f"{group} {'long' if net > 0 else 'short'} {abs(net):,}"


def reading(rec, f):
    if not f or not f["days"]:
        return "no flow data"
    lev, oi = rec.get("LevFunds_chg"), rec.get("oi_chg")
    if lev is None or oi is None:
        return "no prior week"
    side = "buying" if f["delta"] > 0 else "selling"
    pos = "added long" if lev > 0 else "added short"
    if rec.get("roll"):
        oiw = "ROLL WEEK - ignore OI"
    else:
        oiw = "new positions" if oi > 0 else "positions closing"
    if (f["delta"] > 0) == (lev > 0):
        return f"agree: aggressive {side}, funds {pos}, {oiw}"
    return f"CONFLICT: aggressive {side} but funds {pos}, {oiw}"


def cmd_tables(args):
    code, root, name = CONTRACTS[args.ccy]
    records = fetch_cot_cached(code, args.weeks)
    if not records:
        sys.exit("No COT rows returned. Check the contract code.")
    integrity_check(records, name)
    mark_rolls(records)
    flow = weekly_delta(load(FLOW_CACHE).get(root, {}), [r["date"] for r in records])

    print(f"\n\nTABLE A - aggression and open interest: {name}")
    print("=" * 84)
    print(f"{'Week end':<12}{'Dy':>4}{'Aggr buy':>12}{'Aggr sell':>12}{'Delta':>11}{'Delta %':>9}{'Open int':>11}{'OI Δ':>10}{'':>5}")
    print("-" * 84)

    # CME runs a Sunday evening session, so a Wed-to-Tue window normally holds
    # six UTC days: Wed, Thu, Fri, Sun, Mon, Tue. Holidays make it five.
    # Take the typical count from the data rather than assuming a number.
    counts = [f["days"] for f in flow.values() if f["days"]]
    normal = max(set(counts), key=counts.count) if counts else None

    odd_days = False
    for r in records:
        tag = " ROLL" if r.get("roll") else ""
        f = flow.get(r["date"])
        if not f or not f["days"]:
            print(f"{str(r['date']):<12}{'-':>4}{'no flow data':>35}{'':>9}"
                  f"{fmt(r['oi']):>11}{fmt(r['oi_chg'], True):>10}{tag}")
            continue
        if normal and f["days"] != normal:
            odd_days = True
            tag += " *"
        print(f"{str(r['date']):<12}{f['days']:>4}{fmt(f['buy']):>12}{fmt(f['sell']):>12}"
              f"{fmt(f['delta'], True):>11}{pct(f['delta'], f['total']):>9}"
              f"{fmt(r['oi']):>11}{fmt(r['oi_chg'], True):>10}{tag}")

    if any(r.get("roll") for r in records) or odd_days:
        print("-" * 84)
    if any(r.get("roll") for r in records):
        print("ROLL = quarterly expiry. The OI drop is mechanical, not traders leaving.")
    if odd_days:
        print(f"* = short week ({normal} days is normal here). Holiday, or a gap in the cache.")
        print("  Its volume is not comparable to a full week.")

    px_map = load(PRICE_CACHE).get(root, {})
    closes = weekly_close(px_map, [r["date"] for r in records])

    print(f"\n\nTABLE B - COT net positions: {name}")
    print("=" * 96)
    print(f"{'Week end':<12}{'LevFunds':>13}{'AssetMgr':>13}{'Dealer':>13}{'Small':>13}   {'Dominant group'}")
    print("-" * 96)
    for r in records:
        c = closes.get(r["date"])
        print(f"{str(r['date']):<12}{fmt(r['LevFunds']):>13}{fmt(r['AssetMgr']):>13}"
              f"{fmt(r['Dealer']):>13}{fmt(r['Small']):>13}   {dominant(r)}")
        print(f"{'  change':<12}{fmt(r['LevFunds_chg'], True):>13}{fmt(r['AssetMgr_chg'], True):>13}"
              f"{fmt(r['Dealer_chg'], True):>13}{fmt(r['Small_chg'], True):>13}")
        if c:
            print(f"{'  in USD':<12}"
                  f"{fmt_usd(usd(r['LevFunds'], root, c)):>13}"
                  f"{fmt_usd(usd(r['AssetMgr'], root, c)):>13}"
                  f"{fmt_usd(usd(r['Dealer'], root, c)):>13}"
                  f"{fmt_usd(usd(r['Small'], root, c)):>13}")
    print("-" * 96)
    print(f"One {root} contract = {CONTRACT_SIZE.get(root, 0):,} units. "
          "USD is the face value of the position, not profit or loss.")
    print("Dominant is the biggest net position of all five groups, 'Other' included.")

    prices = weekly_price(load(PRICE_CACHE).get(root, {}), [r["date"] for r in records])

    print(f"\n\nTABLE C - combined: {name}")
    print("=" * 96)
    print(f"{'Week end':<12}{'Price %':>9}{'Delta':>12}{'LevFund Δ':>12}{'OI Δ':>11}   Reading")
    print("-" * 96)
    agree_px = disagree_px = 0
    for r in records:
        f = flow.get(r["date"])
        d = fmt(f["delta"], True) if f and f["days"] else "-"
        pxc = prices.get(r["date"])
        # Price is meaningless across a roll: the continuous contract jumps
        # from one expiry to the next, so the move is bookkeeping, not market.
        if r.get("roll"):
            pxs = "roll"
        elif pxc is None:
            pxs = "-"
        else:
            pxs = f"{pxc:+.2f}%"
            lev = r.get("LevFunds_chg")
            if lev is not None and pxc != 0 and lev != 0:
                if (pxc > 0) == (lev > 0):
                    agree_px += 1
                else:
                    disagree_px += 1
        print(f"{str(r['date']):<12}{pxs:>9}{d:>12}{fmt(r['LevFunds_chg'], True):>12}"
              f"{fmt(r['oi_chg'], True):>11}   {reading(r, f)}")
    print("-" * 96)
    print("Price % is measured Tuesday to Tuesday - the same window as the position change.")
    total = agree_px + disagree_px
    if total:
        print(f"Funds moved the same way as price in {agree_px} of {total} weeks "
              f"({100.0 * agree_px / total:.0f}%). 50% would mean no relationship.")
    print("Delta is flow during the week. LevFund Δ is what they held at the end of it.")
    print("Different measures, so CONFLICT is normal, not an error.")

    out = args.out or f"cot_flow_{args.ccy}.csv"
    fields = ["currency", "week_end", "aggr_buy", "aggr_sell", "delta", "delta_usd_m",
              "delta_pct", "flow_days", "open_interest", "open_interest_usd_m",
              "oi_change", "oi_change_usd_m", "oi_change_pct",
              "roll_week", "settle_price"]
    for g in GROUPS:
        fields += [f"{g}_long", f"{g}_short", f"{g}_spread", f"{g}_spread_pct",
                   f"{g}_net", f"{g}_tilt_pct", f"{g}_tilt_change", f"{g}_net_usd_m",
                   f"{g}_change", f"{g}_change_usd_m",
                   f"{g}_long_change", f"{g}_long_change_pct",
                   f"{g}_short_change", f"{g}_short_change_pct"]
    fields += ["dominant", "price_pct", "reading",
               "pre_roll", "spread_total", "spread_change",
               "oi_change_ex_spread", "oi_change_ex_spread_pct"]

    sp_tot, sp_chg, ex_chg = ex_spread(records)

    def m(v):
        """USD in millions, so Excel shows a readable number not 4.77E+09."""
        return None if v is None else round(v / 1e6)

    def write_rows(path):
        with open(path, "w", newline="") as fh:
            w = csv.DictWriter(fh, fieldnames=fields)
            w.writeheader()
            for r in records:
                f = flow.get(r["date"], {})
                c = closes.get(r["date"])
                row = {"currency": args.ccy, "week_end": str(r["date"]),
                       "aggr_buy": f.get("buy"), "aggr_sell": f.get("sell"),
                       "delta": f.get("delta"),
                       "delta_usd_m": m(usd(f.get("delta"), root, c)),
                       "delta_pct": round(100 * f["delta"] / f["total"], 2) if f.get("total") else None,
                       "flow_days": f.get("days"), "open_interest": r["oi"],
                       "open_interest_usd_m": m(usd(r["oi"], root, c)),
                       "oi_change": r["oi_chg"],
                       "oi_change_usd_m": m(usd(r["oi_chg"], root, c)),
                       # Against the previous week's open interest, so +46,888
                       # reads as +5.7% rather than as a bare count.
                       "oi_change_pct": (round(100.0 * r["oi_chg"] / (r["oi"] - r["oi_chg"]), 2)
                                         if r["oi_chg"] is not None and (r["oi"] - r["oi_chg"])
                                         else None),
                       "roll_week": r.get("roll", False),
                       "settle_price": c,
                       "dominant": dominant(r),
                       "price_pct": (None if r.get("roll") or prices.get(r["date"]) is None
                                     else round(prices[r["date"]], 3)),
                       "reading": reading(r, f if f.get("days") else None),
                       "pre_roll": r.get("pre_roll", False),
                       "spread_total": sp_tot.get(r["date"]),
                       "spread_change": sp_chg.get(r["date"]),
                       "oi_change_ex_spread": ex_chg.get(r["date"]),
                       "oi_change_ex_spread_pct": (
                           round(100.0 * ex_chg[r["date"]] / (r["oi"] - r["oi_chg"]), 2)
                           if ex_chg.get(r["date"]) is not None
                           and r["oi_chg"] is not None and (r["oi"] - r["oi_chg"])
                           else None)}
                for g in GROUPS:
                    t, sp = tilt(r, g), spread_share(r, g)
                    tc = r.get(g + "_tilt_chg")
                    lp, spp = r.get(g + "_long_chg_pct"), r.get(g + "_short_chg_pct")
                    row[f"{g}_long"] = r.get(g + "_long")
                    row[f"{g}_short"] = r.get(g + "_short")
                    row[f"{g}_spread"] = r.get(g + "_spread")
                    row[f"{g}_spread_pct"] = None if sp is None else round(sp, 2)
                    row[f"{g}_net"] = r.get(g)
                    row[f"{g}_tilt_pct"] = None if t is None else round(t, 2)
                    row[f"{g}_tilt_change"] = None if tc is None else round(tc, 2)
                    row[f"{g}_net_usd_m"] = m(usd(r.get(g), root, c))
                    row[f"{g}_change"] = r.get(g + "_chg")
                    row[f"{g}_change_usd_m"] = m(usd(r.get(g + "_chg"), root, c))
                    row[f"{g}_long_change"] = r.get(g + "_long_chg")
                    row[f"{g}_long_change_pct"] = None if lp is None else round(lp, 2)
                    row[f"{g}_short_change"] = r.get(g + "_short_chg")
                    row[f"{g}_short_change_pct"] = None if spp is None else round(spp, 2)
                w.writerow(row)

    try:
        write_rows(out)
        print(f"\nSaved: {out}")
    except PermissionError:
        # Windows locks a file that Excel has open, so the old version survives
        # and looks like the new columns never appeared. Write beside it instead.
        alt = out.replace(".csv", f"_{datetime.now():%H%M%S}.csv")
        try:
            write_rows(alt)
            print("\n" + "!" * 70)
            print(f"COULD NOT WRITE {out} - the file is open in Excel.")
            print(f"Saved as {alt} instead.")
            print("Close Excel and re-run to write the normal filename.")
            print("!" * 70)
        except Exception as exc:
            print(f"\nCould not save {out} or {alt}: {exc}", file=sys.stderr)

    last = records[-1]
    f = flow.get(last["date"])
    if not f or not f["days"]:
        return None
    return {
        "ccy": args.ccy,
        "week": str(last["date"]),
        "delta": fmt(f["delta"], True),
        "lev": fmt(last["LevFunds_chg"], True),
        "oi": fmt(last["oi_chg"], True),
        "dom": dominant(last),
        "agree": "no" if reading(last, f).startswith("CONFLICT") else "yes",
    }


# --------------------------------------------------------------------- main

def integrity_check(records, name):
    """
    Every contract has a long and a short, so the five TFF groups must net
    to zero each week. If they do not, the file was parsed wrong - most
    likely the Legacy report was read with TFF column names.
    """
    bad = []
    for r in records:
        vals = [r.get(g) for g in GROUPS]
        if any(v is None for v in vals):
            continue
        total = sum(vals)
        if r["oi"] and abs(total) > 0.02 * r["oi"]:
            bad.append((r["date"], total, r["oi"]))
    if bad:
        print(f"\n  WARNING - {name}: groups do not net to zero in {len(bad)} week(s).")
        for d, t, oi in bad[:3]:
            print(f"    {d}: sum {t:+,} against OI {oi:,}")
        print("    The COT columns are probably mismapped. Do not trust table B.")
    return not bad


def third_wednesday(year, month):
    first = date(year, month, 1)
    return first + timedelta(days=(2 - first.weekday()) % 7) + timedelta(days=14)


def roll_window(d, before=2, after=7):
    """
    Is this COT Tuesday one of the two reports around a quarterly expiry?

    Expiry is the third Wednesday of March, June, September and December.
    EUR, GBP, AUD, CHF and NZD stop trading two business days before it, so
    their drop lands in the Tuesday report just before. CAD stops one
    business day before, so its drop lands in the Tuesday report after.
    """
    for y in (d.year - 1, d.year, d.year + 1):
        for m in (3, 6, 9, 12):
            if -before <= (d - third_wednesday(y, m)).days <= after:
                return True
    return False


def spread_total(rec):
    """Contracts held long and short at once. Rolling shows up here first."""
    vals = [rec.get(g + "_spread") for g in TFF_SPREAD_POS]
    vals = [v for v in vals if v is not None]
    return sum(vals) if vals else None


def ex_spread(records):
    """
    Open interest with the roll taken out.

    Rolling shows up as spreading - one contract long in the old month and
    short in the new one - and spreading counts inside open interest. So a
    week can read +7.7% when almost all of it is the roll being opened, as
    EUR did on 2024-12-10. Subtracting the change in spreading leaves the
    part that is genuinely new risk.
    """
    totals, changes, ex = {}, {}, {}
    prev = None
    for r in records:
        t = spread_total(r)
        totals[r["date"]] = t
        c = None if (t is None or prev is None) else t - prev
        changes[r["date"]] = c
        ex[r["date"]] = (None if (c is None or r["oi_chg"] is None)
                         else r["oi_chg"] - c)
        if t is not None:
            prev = t
    return totals, changes, ex


def mark_rolls(records, threshold=0.05):
    """
    FX futures expire quarterly - March, June, September, December.

    A pure size threshold does not work: the June 2026 drop ranged from 8%
    in GBP to 30% in CAD, so any cutoff either misses GBP or falsely flags
    ordinary weeks. The calendar window separates them cleanly.

    Two fixes over the first version. The old window started on the 17th of
    the month, but the report Tuesday before a third Wednesday can fall on
    the 14th, 15th or 16th - that is why EUR's 2025-09-16 roll was missed.
    The window is now anchored to the third Wednesday itself. And a roll can
    hide behind new positions: on that same week EUR spreading collapsed by
    53,361 while open interest fell only 2.6%, under any sensible threshold.
    So a collapse in spreading now counts as a roll on its own.

    pre_roll marks the report a week earlier, where the roll positions are
    being opened and open interest is inflated rather than drained.
    """
    prev_sp = None
    for i, r in enumerate(records):
        prev = records[i - 1] if i else None
        sp = spread_total(r)
        dropped = bool(prev and prev["oi"] and r["oi_chg"] is not None
                       and r["oi_chg"] < -threshold * prev["oi"])
        # Half the spreading gone, and the drop big enough to matter against
        # open interest, so ordinary wobble in a small spread book is ignored.
        collapsed = bool(prev_sp and sp is not None and sp < 0.5 * prev_sp
                         and prev and prev["oi"]
                         and (prev_sp - sp) > 0.01 * prev["oi"])
        # The oldest record in the window has nothing to compare against, so
        # the drop test cannot fire. Fall back to the calendar there, or a
        # mechanical -16.91% gets read as traders leaving.
        r["roll"] = roll_window(r["date"]) and (dropped or collapsed or prev is None)
        if sp is not None:
            prev_sp = sp

    for i, r in enumerate(records):
        nxt = records[i + 1] if i + 1 < len(records) else None
        r["pre_roll"] = bool(nxt and nxt.get("roll") and not r.get("roll")
                             and 0 < (nxt["date"] - r["date"]).days <= 8)
    return records


def tilt(rec, g):
    """
    How lopsided a group's book is, from -100 (all short) to +100 (all long).

    Same idea as delta_pct: net divided by the total it came from. A net of
    -38,173 says nothing about size. -17% says that group is only mildly
    short; -71% says it is almost entirely on one side.
    """
    lng, sht = rec.get(g + "_long"), rec.get(g + "_short")
    if lng is None or sht is None or (lng + sht) == 0:
        return None
    return 100.0 * (lng - sht) / (lng + sht)


def spread_share(rec, g):
    """Spreading as a share of the group's whole book - the non-directional part."""
    lng, sht, spd = rec.get(g + "_long"), rec.get(g + "_short"), rec.get(g + "_spread")
    if lng is None or sht is None or spd is None:
        return None
    total = lng + sht + spd
    return 100.0 * spd / total if total else None


def dominant(rec):
    """Which group holds the biggest one-way bet, and how big against open interest."""
    scored = [(abs(rec[g]), g) for g in GROUPS if rec.get(g) is not None]
    if not scored:
        return "-"
    _, group = max(scored)
    net = rec[group]
    side = "long" if net > 0 else "short"
    share = f" ({100 * abs(net) / rec['oi']:.0f}% OI)" if rec.get("oi") else ""
    return f"{group} {side} {abs(net):,}{share}"


CONTRACT_SIZE = {
    "6E": 125_000, "6J": 12_500_000, "6B": 62_500, "6A": 100_000,
    "6C": 100_000, "6S": 125_000, "6N": 100_000,
}


def percentile(value, history):
    """Where this week sits in its own past. 0 = most short ever, 100 = most long."""
    if not history:
        return None
    below = sum(1 for h in history if h < value)
    equal = sum(1 for h in history if h == value)
    return 100.0 * (below + 0.5 * equal) / len(history)


def cmd_compare(args):
    """
    Raw net positions mean nothing on their own. -38,359 is large for the
    Swiss franc and small for the euro. This ranks each group's current
    position against its own history, which is the comparable number.
    """
    prices = load(PRICE_CACHE)
    groups = ["LevFunds", "AssetMgr", "Dealer"]

    print(f"\nPOSITIONING vs OWN HISTORY - last {args.lookback} weeks")
    print("=" * 92)
    print(f"{'Ccy':<5}{'Group':<10}{'Net now':>11}{'Tilt':>8}{'Low':>11}{'High':>11}{'Pctile':>8}{'Notional':>13}   Read")
    print("-" * 100)

    for ccy in args.ccy:
        code, root, name = CONTRACTS[ccy]
        try:
            records = fetch_cot(code, args.lookback)
        except Exception as exc:
            print(f"{ccy:<5} failed - {exc}")
            continue
        if len(records) < 10:
            print(f"{ccy:<5} not enough history ({len(records)} weeks)")
            continue

        last = records[-1]
        px = prices.get(root, {})
        close = px.get(str(last["date"]))
        if close is None and px:
            close = px[max(px)]

        for g in groups:
            series = [r[g] for r in records if r.get(g) is not None]
            if len(series) < 10 or last.get(g) is None:
                continue
            now = last[g]
            p = percentile(now, series[:-1])

            if close and root in CONTRACT_SIZE:
                usd = now * CONTRACT_SIZE[root] * close / 1e9
                notional = f"${usd:+,.1f}bn"
            else:
                notional = "-"

            if p is None:
                read = ""
            elif p >= 90:
                read = "crowded long"
            elif p <= 10:
                read = "crowded short"
            elif p >= 75:
                read = "leaning long"
            elif p <= 25:
                read = "leaning short"
            else:
                read = "middle of range"

            t = tilt(last, g)
            tstr = "-" if t is None else f"{t:+.0f}%"
            print(f"{ccy:<5}{g:<10}{now:>11,}{tstr:>8}{min(series):>11,}{max(series):>11,}"
                  f"{p:>7.0f}%{notional:>13}   {read}")
        print()

    print("-" * 100)
    print("Tilt is net as a share of that group's long plus short. -71% means")
    print("almost the whole book is on one side; -17% means it is barely leaning.")
    print("Percentile is against this contract's own history, not other currencies.")
    print("Long euro futures = long EUR/USD. Same for every pair against the dollar.")
    print("Crowded does not mean wrong. It means the exit is narrow if it turns.")


def cmd_tables_multi(args):
    """Run the three tables for each requested currency, then a summary row."""
    ccys = args.ccy if isinstance(args.ccy, list) else [args.ccy]
    summary, failed = [], []
    for ccy in ccys:
        one = argparse.Namespace(ccy=ccy, weeks=args.weeks,
                                 out=(args.out if len(ccys) == 1 else None))
        try:
            summary.append(cmd_tables(one))
        except SystemExit as exc:
            failed.append((ccy, str(exc)))
        except Exception as exc:
            failed.append((ccy, str(exc)))

    if len(summary) > 1:
        print("\n\nLATEST WEEK ACROSS ALL CURRENCIES")
        print("=" * 100)
        print(f"{'Ccy':<6}{'Week end':<12}{'Delta':>12}{'LevFund Δ':>12}{'OI Δ':>11}{'Agree':>7}   Dominant group")
        print("-" * 100)
        for s in summary:
            if s:
                print(f"{s['ccy']:<6}{s['week']:<12}{s['delta']:>12}"
                      f"{s['lev']:>12}{s['oi']:>11}{s['agree']:>7}   {s['dom']}")
        print("-" * 100)

    if failed:
        print("\n" + "!" * 70)
        print(f"{len(failed)} CURRENCY/CURRENCIES DID NOT COMPLETE")
        for ccy, msg in failed:
            print(f"  {ccy}: {msg}")
        print("!" * 70)


# ------------------------------------------------------------------ update

_COT_MEMO = {}


def fetch_cot_cached(code, weeks):
    """One CFTC pull per contract per run, however many times it is asked for."""
    key = (code, weeks)
    if key not in _COT_MEMO:
        _COT_MEMO[key] = fetch_cot(code, weeks)
    return _COT_MEMO[key]


STAT_OPEN_INTEREST = 9   # Databento StatType. 3 = settlement, 6 = volume.


def aggregate_oi(df, oi_cache, root, window_end=None):
    """
    Daily open interest, summed across every contract month.

    COT gives one figure a week, as of Tuesday's close, published Friday.
    The exchange publishes its own figure every day, and Databento carries
    it in the statistics schema, so this is the same account and the same
    dataset as the trades - no second source to reconcile.

    Two things to respect. The figure belongs to the session before the one
    it is published in, so ts_ref is used rather than ts_event. And calendar
    spread instruments carry their own open interest, which would double
    count against the outright months, so they are dropped.

    A day's first figure lands that evening, Chicago time, and the confirmed
    one the next morning. When the request stopped before the confirmed one
    could be out (window_end), the day is kept but flagged provisional, and
    the next run asks for it again.
    """
    if df is None or getattr(df, "empty", True):
        return 0
    df = df.reset_index()
    if "stat_type" not in df.columns:
        return 0
    rows = df[df["stat_type"] == STAT_OPEN_INTEREST].copy()
    if "update_action" in rows.columns:
        rows = rows[rows["update_action"] != 2]          # 2 = deleted
    if rows.empty:
        return 0

    when = "ts_ref" if "ts_ref" in rows.columns and rows["ts_ref"].notna().any() else "ts_event"
    rows = rows[rows[when].notna()]
    if rows.empty:
        return 0
    rows["day"] = rows[when].dt.tz_convert("America/Chicago").dt.date
    # A Sunday evening publication belongs to the Friday that preceded it.
    rows["day"] = rows["day"].map(lambda x: x if x.weekday() < 5 else prev_trade_day(x))

    key = "symbol" if "symbol" in rows.columns else "instrument_id"
    if key == "symbol":
        rows = rows[~rows["symbol"].astype(str).str.contains(r"[-:]", regex=True)]
    # Undefined quantities come through as a huge sentinel, not as null.
    rows = rows[(rows["quantity"] > 0) & (rows["quantity"] < 1e12)]
    if rows.empty:
        return 0

    bucket = oi_cache.setdefault(root, {})
    n = 0
    for day, chunk in rows.groupby("day"):
        per = chunk.groupby(key)["quantity"].last()
        entry = {"oi": int(per.sum()), "months": int(len(per)),
                 "by": {str(k): int(v) for k, v in per.items()}}
        if window_end is not None and window_end < oi_final_due(day):
            entry["provisional"] = True
        bucket[day.isoformat()] = entry
        n += 1
    return n


def prev_trade_day(d):
    """The session before this one, skipping the weekend."""
    d -= timedelta(days=1)
    while d.weekday() >= 5:
        d -= timedelta(days=1)
    return d


def next_trade_day(d):
    d += timedelta(days=1)
    while d.weekday() >= 5:
        d += timedelta(days=1)
    return d


# How long after a trade date its figures can still arrive. The first comes
# that evening, the confirmed one the next trading morning - for a Friday,
# that can be Monday. Five days also clears a holiday in between.
STAT_TAIL_DAYS = 5
# The newest minutes are skipped, so a release caught half-published is
# never stored as a whole day.
STAT_SETTLE_MINUTES = 10


def oi_trade_date(key_day):
    """The trade date an open interest cache key describes (see aligned_oi)."""
    return next_trade_day(key_day)


def oi_final_due(key_day):
    """
    When the confirmed figure behind a cache key is safely out.

    It arrives about 9am Chicago the next trading day: 14:00 UTC in summer,
    15:00 in winter. 18:00 UTC leaves room for a slow morning.
    """
    return datetime.combine(next_trade_day(oi_trade_date(key_day)), dtime(18, 0),
                            tzinfo=timezone.utc)


def oi_published_at(trade_day, late=False):
    """
    When the venue puts out the first figure for a trade date.

    Around 20:30 Chicago time that evening, but not to the minute: measured
    arrivals ran from 20:32 to 20:48. late=True gives the far end of that
    window, 21:00, which is what to wait for before calling a day missing.
    """
    try:
        import pandas as pd
        ts = pd.Timestamp(datetime.combine(trade_day, dtime(21, 0) if late else dtime(20, 30)))
        return ts.tz_localize("America/Chicago").tz_convert("UTC").to_pydatetime()
    except Exception:
        hours = 3 if late else 2
        return at_midnight(trade_day + timedelta(days=1)) + timedelta(hours=hours)


def as_pct(v):
    """A missing number reads as a dash, not as None%."""
    return "-" if v is None else f"{v}%"


def oi_window(s, e, limit):
    """
    The arrival window that holds every figure for cache keys s to e.

    Databento filters on when a record arrived, not on the day it
    describes. A day's figures arrive that evening and the next morning,
    so a window that stops at midnight after the last day misses them.
    That is what left 21/09/2026 blank, and what left holes where separate
    downloads met. The window runs from the first trade date to
    STAT_TAIL_DAYS past the last one, cut at what Databento has (limit).
    """
    start = at_midnight(oi_trade_date(s))
    end = at_midnight(oi_trade_date(e) + timedelta(days=STAT_TAIL_DAYS))
    return start, (end if limit is None else min(end, limit))


def aligned_oi(oi_days, offset=1):
    """
    The figures keyed by the session they describe.

    ts_ref points at the start of a session, and CME sessions open the
    evening before, so a figure for Friday carries a Sunday 19:00 timestamp
    once it is republished. Rolling a weekend stamp back to the Friday
    fixes that, and no further shift is needed.

    That is settled by EUR on 2026-09-15: the record carried 106,297
    contracts still open in the September month. September stopped trading
    on the 14th, and nothing like 106,000 contracts ever goes to physical
    delivery, so the figure has to predate expiry rather than follow it.

    The default of one session forward is measured, not assumed. Scored
    against COT over 49 weeks on all eight currencies, it lands within
    0.00% to 0.02%; leaving it unshifted misses by 0.8% to 3.1%. ts_ref
    marks when a session opens, and CME sessions open the evening before
    the trade date they belong to, which is exactly one session.

    Run oifit to score it again on more history, or after a venue change.
    """
    out = {}
    for ds in sorted(oi_days):
        e = oi_days[ds]
        if not e or e.get("empty"):
            continue
        d = date.fromisoformat(ds)
        for _ in range(abs(offset)):
            d = prev_trade_day(d) if offset < 0 else next_trade_day(d)
        out[d.isoformat()] = e      # later publications overwrite earlier ones
    return out


def normalize_oi_cache(ois):
    """
    Move weekend-stamped figures onto the Friday they belong to.

    Runs that happened before the weekend fix stored Sunday keys, which left
    every Friday looking missing. Moving them locally costs nothing, where
    re-buying those days would.
    """
    moved = 0
    for root, days in ois.items():
        for ds in sorted(days):
            d = date.fromisoformat(ds)
            if d.weekday() < 5:
                continue
            entry = days.pop(ds)
            key = prev_trade_day(d).isoformat()
            if key not in days or days[key].get("empty"):
                days[key] = entry
                moved += 1
    return moved


def mark_empty_oi(ois, root, start, end, window_end, cutoff):
    """
    Days the venue published nothing. Recorded so they are not re-bought.

    Only a day whose whole arrival window was actually asked for can be
    judged. A day whose figures could still arrive after the window closed
    is left open - otherwise a download that stopped too early turns a real
    trading day into a holiday for good, which is how 11/08 and 12/08/2025,
    and 14/08 and 17/08/2026, went missing.
    """
    bucket = ois.setdefault(root, {})
    marked = 0
    d = start
    while d <= end:
        whole = at_midnight(oi_trade_date(d) + timedelta(days=STAT_TAIL_DAYS)) <= window_end
        if d.weekday() < 5 and d.isoformat() not in bucket and d < cutoff and whole:
            bucket[d.isoformat()] = {"empty": True}
            marked += 1
        d += timedelta(days=1)
    return marked


def oi_vs_cot(records, oi_days, weeks=6, offset=1):
    """
    Does the daily figure match what COT reports for the same Tuesday?

    Printed for both alignments - the date Databento stamped, and that date
    shifted back one session - because the shift is the thing most likely to
    be wrong, and COT is the only independent check available.

    Expiry weeks are expected to disagree: COT still counts a contract that
    stopped trading, so ignore those rows and read the ordinary weeks.
    """
    raw, shifted = aligned_oi(oi_days, offset), aligned_oi(oi_days, offset - 1)
    rows = []
    for r in records[-weeks:]:
        ds = r["date"].isoformat()
        if not r["oi"]:
            continue
        a, b = raw.get(ds), shifted.get(ds)
        rows.append((r["date"], r["oi"],
                     None if not a else a["oi"],
                     None if not b else b["oi"],
                     None if not a else 100.0 * (a["oi"] - r["oi"]) / r["oi"],
                     None if not b else 100.0 * (b["oi"] - r["oi"]) / r["oi"],
                     roll_window(r["date"])))
    return rows


def print_oi_check(ccy, rows):
    if not rows:
        return
    print(f"        {'week':<12}{'COT':>10}{'daily OI':>12}{'gap':>8}"
          f"{'one back':>10}{'gap':>8}")
    for d, cot, a, b, ga, gb, roll in rows:
        f = lambda v, p: ("-" if v is None else (f"{v:,.0f}" if not p else f"{v:+.1f}%"))
        print(f"        {str(d):<12}{cot:>10,}{f(a, False):>12}{f(ga, True):>8}"
              f"{f(b, False):>10}{f(gb, True):>8}{'  expiry week' if roll else ''}")
    a_ok = [abs(ga) for _, _, _, _, ga, _, roll in rows if ga is not None and not roll]
    b_ok = [abs(gb) for _, _, _, _, _, gb, roll in rows if gb is not None and not roll]
    if a_ok:
        line = (f"        outside expiry weeks: daily OI off by "
                f"{sum(a_ok) / len(a_ok):.1f}% on average")
        if b_ok:
            line += f", one back {sum(b_ok) / len(b_ok):.1f}%"
        print(line)


def week_end_for(d):
    """
    The COT Tuesday a trading day belongs to.

    The flow window runs Wednesday to Tuesday because COT is as of Tuesday's
    close, so Wednesday's trades are the first day of the *next* report.
    """
    return d + timedelta(days=(1 - d.weekday()) % 7)


def safe_write(path, write_rows):
    """
    Windows locks a file Excel has open. Writing beside it beats failing,
    because a silent failure looks exactly like the script not running.
    """
    try:
        write_rows(path)
        return path
    except PermissionError:
        alt = path.replace(".csv", f"_{datetime.now():%H%M%S}.csv")
        write_rows(alt)
        print(f"  {path} is open in Excel - saved as {alt} instead")
        return alt


def write_daily(ccy, root, days, px, records, oi_days=None, oi_offset=1, full=False,
                busy_days=None):
    """
    One row per trading day: the three numbers for that day, and on the
    report day only, the same three for the week just closed, plus the
    week's busy and average prices (see week_levels).

    Deliberately narrow. These are the numbers the weekly table is read on,
    so the daily file is the same read at a shorter interval rather than a
    new thing to learn. --daily-full adds the working columns behind them:
    raw buy and sell, the week building up, the open interest total, and
    which COT week was current.
    """
    rows = []
    oi_days = aligned_oi(oi_days or {}, oi_offset)
    if not days:
        return rows

    closes = sorted(px)
    rec_dates = [r["date"] for r in records]
    by_date = {r["date"]: r for r in records}
    first = (rec_dates[0] - timedelta(days=6)) if rec_dates else None

    def cot_week(d):
        """
        The report a day belongs to, taken from the published dates.

        Reports are usually Tuesday, but not always: the CFTC moved
        2025-11-10 to a Monday for the holiday, which made that window six
        days and the next one eight. Assuming Tuesday put the wrong days in
        both weeks and made this file disagree with the weekly one.
        """
        i = bisect.bisect_left(rec_dates, d)
        if i < len(rec_dates):
            return rec_dates[i], (rec_dates[i - 1] if i else None)
        # Past the last published report. Each day belongs to its own coming
        # Tuesday. This used to send every such day to the first one, so
        # from Wednesday until Friday's COT, the new week's days were filed
        # under the week before. A Tuesday under five days after the last
        # report (one the CFTC moved to a Monday) is skipped, as COT skips it.
        last = rec_dates[-1]
        wk = week_end_for(d)
        while (wk - last).days < 5:
            wk += timedelta(days=7)
        prev = wk - timedelta(days=7)
        return wk, (prev if (prev - last).days >= 5 else last)

    def close_at(ds):
        earlier = [x for x in closes if x <= ds]
        return px[earlier[-1]] if earlier else None

    def last_published(wk):
        """The COT week already out while wk is still being traded."""
        prior = [r for r in records if r["date"] < wk]
        return prior[-1] if prior else None

    wtd = {}
    for ds in sorted(days):
        d = date.fromisoformat(ds)
        if first and d < first:
            continue
        e = days[ds]
        if e.get("empty"):
            continue

        wk, prev_cot = cot_week(d)
        acc = wtd.setdefault(wk, {"buy": 0, "sell": 0, "days": 0, "dates": []})
        acc["buy"] += e["buy"]
        acc["sell"] += e["sell"]
        acc["days"] += 1
        acc["dates"].append(ds)

        c = close_at(ds)
        delta, total = e["buy"] - e["sell"], e["buy"] + e["sell"]

        # Exchange open interest, which moves every day, unlike the COT
        # columns below it. Compared against the previous session that has
        # a figure, so a holiday gap does not read as a collapse.
        oi_now = oi_days.get(ds)
        oi_prev = None
        for back in range(1, 8):
            got = oi_days.get((d - timedelta(days=back)).isoformat())
            if got:
                oi_prev = got
                break
        oi_chg = (oi_now["oi"] - oi_prev["oi"]) if (oi_now and oi_prev) else None
        oi_chg_pct = (round(100.0 * oi_chg / oi_prev["oi"], 2)
                      if oi_chg is not None and oi_prev["oi"] else None)

        # Week so far, measured off last week's COT Tuesday. On the Tuesday
        # itself this equals the weekly oi_change_pct, so you watch the
        # weekly number form instead of waiting for it.
        base = None
        for back in range(0, 4):
            if prev_cot is None:
                break
            got = oi_days.get((prev_cot - timedelta(days=back)).isoformat())
            if got:
                base = got
                break
        wtd_oi_pct = (round(100.0 * (oi_now["oi"] - base["oi"]) / base["oi"], 2)
                      if (oi_now and base and base["oi"]) else None)
        wdelta, wtotal = acc["buy"] - acc["sell"], acc["buy"] + acc["sell"]
        prev = last_published(wk)
        oi_pct = None
        if prev and prev["oi_chg"] is not None and (prev["oi"] - prev["oi_chg"]):
            oi_pct = round(100.0 * prev["oi_chg"] / (prev["oi"] - prev["oi_chg"]), 2)

        # The same three numbers the weekly table is read on, one row per
        # day, plus the roll flag - which is knowable in advance, so it
        # answers the roll question before the week is traded, not after.
        # The week columns are filled on the report day only. A running
        # total on every row reads like the weekly number changing daily,
        # which is not what it is.
        # The report day closes the week whether or not COT has published
        # it yet. The exchange's figure for Tuesday lands about 2:30am
        # Wednesday Lagos time; COT repeats it on Friday evening. Waiting
        # for COT would throw away two and a half days.
        done = d == wk
        rec = by_date.get(wk)
        # Once COT is out, take its figure - same number by definition, and
        # it fills the rare day the daily series is missing. Before that,
        # the daily series gives it early.
        week_oi = None
        if done and rec and rec["oi_chg"] is not None and (rec["oi"] - rec["oi_chg"]):
            week_oi = round(100.0 * rec["oi_chg"] / (rec["oi"] - rec["oi_chg"]), 2)
        elif done:
            week_oi = wtd_oi_pct
        # Where the week's contracts changed hands, in pips from this row's
        # close. Measured on the same days as the week's delta.
        busy, average = (week_levels(busy_days, acc["dates"], ds, root)
                         if done else (None, None))

        row = {"date": ds,
               "week_end": str(wk),
               "week_complete": done,
               "delta_pct": round(100.0 * delta / total, 2) if total else None,
               "delta_usd_m": None if usd(delta, root, c) is None else round(usd(delta, root, c) / 1e6),
               "oi_change_pct": oi_chg_pct,
               "week_delta_pct": (round(100.0 * wdelta / wtotal, 2) if done and wtotal else None),
               "week_delta_usd_m": (None if not done or usd(wdelta, root, c) is None
                                    else round(usd(wdelta, root, c) / 1e6)),
               "week_oi_change_pct": week_oi,
               "busy_pips": busy,
               "average_pips": average,
               "days_so_far": acc["days"] if done else None,
               # Published weeks take the weekly file's flag, so the two
               # agree. Weeks not yet published fall back to the calendar,
               # which is what makes it knowable in advance.
               "roll_week": (bool(by_date[wk].get("roll")) if wk in by_date
                             else roll_window(wk))}
        if full:
            row.update({
                "currency": ccy,
                "weekday": d.strftime("%a"),
                "aggr_buy": e["buy"],
                "aggr_sell": e["sell"],
                "delta": delta,
                "settle_price": c,
                "wtd_delta": wdelta,
                "oi_total": None if not oi_now else oi_now["oi"],
                "oi_months": None if not oi_now else oi_now["months"],
                "oi_change": oi_chg,
                "cot_week": None if prev is None else str(prev["date"]),
                "cot_oi_change_pct": oi_pct,
            })
        rows.append(row)

    fields = list(rows[0]) if rows else []

    def write_rows(path):
        with open(path, "w", newline="") as fh:
            w = csv.DictWriter(fh, fieldnames=fields)
            w.writeheader()
            w.writerows(rows)

    if rows:
        safe_write(f"daily_flow_{ccy}.csv", write_rows)
    return rows


def merge_around(start, end, skip):
    """The stretches of start..end left once failed spans are cut out."""
    out, cur = [], start
    for s, e in sorted(skip):
        if s > cur:
            out.append((cur, s - timedelta(days=1)))
        cur = max(cur, e + timedelta(days=1))
    if cur <= end:
        out.append((cur, end))
    return out


def contains_expiry(m):
    """Does the week ending on this day contain a quarterly expiry Wednesday?"""
    for y in (m.year - 1, m.year, m.year + 1):
        for mo in (3, 6, 9, 12):
            if m - timedelta(days=6) <= third_wednesday(y, mo) <= m:
                return True
    return False


def write_weekly_pair(ccy, root, days, px, oi_days, daily_rows, oi_offset=1,
                      busy_days=None):
    """
    Two weekly files with the same layout, for comparing side by side.

    weekly_tue_<CCY>.csv  weeks ending on the COT report day, usually
                          Tuesday. Same numbers as the weekly file.
    weekly_mon_<CCY>.csv  weeks ending Monday, Tuesday to Monday. Built
                          from the daily data alone, so it has no COT
                          behind it - but Monday's open interest arrives
                          Monday evening Chicago time, a day before
                          Tuesday's does.

    holiday is True when a week had to borrow a neighbouring day: a
    report moved off Tuesday, or a Monday with no open interest, where
    the last trading day before it stands in.

    busy_pips and average_pips are counted from each week's own closing
    day: the report day in the Tuesday file, the Monday in the Monday one.
    """
    fields = ["week_end", "days", "delta_pct", "delta_usd_m",
              "oi_change_pct", "busy_pips", "average_pips", "roll_week", "holiday"]

    tue = [{"week_end": r["week_end"], "days": r["days_so_far"],
            "delta_pct": r["week_delta_pct"], "delta_usd_m": r["week_delta_usd_m"],
            "oi_change_pct": r["week_oi_change_pct"],
            "busy_pips": r.get("busy_pips"), "average_pips": r.get("average_pips"),
            "roll_week": r["roll_week"],
            "holiday": date.fromisoformat(r["week_end"]).weekday() != 1}
           for r in daily_rows if r["week_complete"]]

    aligned = aligned_oi(oi_days or {}, oi_offset)
    newest = max(aligned) if aligned else None
    closes = sorted(px)

    def close_at(d):
        earlier = [x for x in closes if x <= d.isoformat()]
        return px[earlier[-1]] if earlier else None

    def oi_at(d):
        # A day newer than the newest figure is not published yet. Borrowing
        # the Friday before would print a number that looks final and is
        # not, flagged as a holiday. Leave it blank until it lands.
        if newest is None or d.isoformat() > newest:
            return None, False
        for back in range(4):
            got = aligned.get((d - timedelta(days=back)).isoformat())
            if got:
                return got, back > 0
        return None, False

    traded = sorted(k for k, e in days.items() if not e.get("empty"))
    mon = []
    if traded:
        first, last = date.fromisoformat(traded[0]), date.fromisoformat(traded[-1])
        m = first + timedelta(days=(0 - first.weekday()) % 7)
        if m - timedelta(days=6) < first:
            m += timedelta(days=7)          # only full weeks
        prev_oi, prev_moved = oi_at(m - timedelta(days=7))
        while m <= last:
            buy = sell = n = 0
            for back in range(6, -1, -1):   # Tuesday through Monday
                e = days.get((m - timedelta(days=back)).isoformat())
                if e and not e.get("empty"):
                    buy += e["buy"]
                    sell += e["sell"]
                    n += 1
            cur_oi, cur_moved = oi_at(m)
            c = close_at(m)
            delta, total = buy - sell, buy + sell
            traded_days = [(m - timedelta(days=back)).isoformat() for back in range(6, -1, -1)]
            traded_days = [x for x in traded_days if days.get(x) and not days[x].get("empty")]
            busy, average = week_levels(busy_days, traded_days, m.isoformat(), root)
            mon.append({
                "week_end": str(m), "days": n,
                "delta_pct": round(100.0 * delta / total, 2) if total else None,
                "delta_usd_m": None if usd(delta, root, c) is None else round(usd(delta, root, c) / 1e6),
                "oi_change_pct": (round(100.0 * (cur_oi["oi"] - prev_oi["oi"]) / prev_oi["oi"], 2)
                                  if cur_oi and prev_oi and prev_oi["oi"] else None),
                "busy_pips": busy,
                "average_pips": average,
                "roll_week": contains_expiry(m),
                "holiday": cur_moved or prev_moved,
            })
            prev_oi, prev_moved = cur_oi, cur_moved
            m += timedelta(days=7)

    for name, rows in ((f"weekly_tue_{ccy}.csv", tue), (f"weekly_mon_{ccy}.csv", mon)):
        def write_rows(path, rows=rows):
            with open(path, "w", newline="") as fh:
                w = csv.DictWriter(fh, fieldnames=fields)
                w.writeheader()
                w.writerows(rows)
        if rows:
            safe_write(name, write_rows)
    return tue, mon


def trade_spans(have, start, end):
    """
    Days to ask for, in runs that never cross a day already cached.

    The trade cache adds up what it is given, so a run that crossed a
    cached day would count that day twice. Sundays are trading days here:
    CME opens on Sunday at 22:00 UTC, and those hours land on the Sunday
    UTC day. The old span finder looked at weekdays only, so a run that
    began on a Monday skipped the Sunday before it - 06/09 and 20/09/2026
    have no Sunday row. Saturdays have no session: they can sit inside a
    run, but never start or end one.
    """
    spans, cur = [], None
    d = start
    while d <= end:
        if d.weekday() != 5:
            if d.isoformat() in have:
                if cur:
                    spans.append(tuple(cur))
                    cur = None
            else:
                cur = [d, d] if cur is None else [cur[0], d]
        d += timedelta(days=1)
    if cur:
        spans.append(tuple(cur))
    return spans


def cmd_update(args):
    """
    Daily top-up: buy only what is missing, then rewrite the CSVs.

    Safe to run as often as you like. Trade days already cached are never
    bought twice. Open interest is the one thing asked for again: a figure
    fetched before its confirmed version was out is flagged provisional
    and fetched once more on the next run, for a fraction of a cent.

    Dates run on UTC, the clock Databento and the exchange keep. Lagos is
    an hour ahead, so between midnight and 1am there, the local date has
    already moved on while the UTC day is still trading.
    """
    warnings.filterwarnings("ignore", message=".*did not resolve.*")
    warnings.filterwarnings("ignore", message=".*reduced quality.*")
    today = utc_today()
    end = today - timedelta(days=1)
    flow, prices = load(FLOW_CACHE), load(PRICE_CACHE)
    ois = load(OI_CACHE)
    busy = load(BUSY_CACHE)
    # A day recorded as a holiday is never asked for again. --retry clears
    # that mark for the given dates, and only the mark - real data is never
    # touched - so the normal gap check requests them once more.
    for ds in (args.retry or []):
        cleared = 0
        for cache in (flow, ois):
            for root in list(cache):
                e = cache[root].get(ds)
                if e is not None and e.get("empty"):
                    del cache[root][ds]
                    cleared += 1
        print(f"Cleared the holiday mark on {ds} in {cleared} place(s).")
        if not args.days or date.fromisoformat(ds) < end - timedelta(days=args.days):
            args.days = (end - date.fromisoformat(ds)).days + 1
    # Worked out after --retry, so a retried date older than the window
    # really is inside it. It used to be worked out before, and missed.
    start = end - timedelta(days=args.days)
    oi_start = end - timedelta(days=max(args.oi_days or 0, args.days))
    moved = normalize_oi_cache(ois)
    if moved:
        save(OI_CACHE, ois)
        print(f"Moved {moved} weekend-stamped open interest day(s) onto their "
              f"Friday. Nothing re-bought.\n")

    # --repair-oi: every open interest holiday mark is cleared, and the gap
    # search starts from the first figure held. Each gap is then asked for
    # with a window long enough to hold it. Real holidays come back empty
    # and are marked again; days that were wrongly marked fill in.
    oi_first = {}
    if getattr(args, "repair_oi", False):
        if args.no_fetch or args.no_oi:
            print("--repair-oi has to fetch open interest, so it does nothing here.\n")
        else:
            cleared = 0
            for ccy in args.ccy:
                root = CONTRACTS[ccy][1]
                bucket = ois.get(root, {})
                marks = [k for k, v in bucket.items() if v.get("empty")]
                for k in marks:
                    del bucket[k]
                cleared += len(marks)
                if bucket:
                    oi_first[root] = min(oi_start, date.fromisoformat(min(bucket)))
            print(f"Repair: cleared {cleared} open interest holiday mark(s). Every gap "
                  f"back to the first figure will be asked for again.\n")

    plan, grand, cli, failed = [], 0.0, None, []
    trade_end, lag, newest_day = end, None, None
    if not args.no_fetch:
        cli = client()
        newest_trades = available_end(cli, "trades")
        newest_stats = available_end(cli, "statistics")
        # Trades and daily bars are only asked for in whole UTC days: the
        # trade cache adds up what it is given, so a half day cached now
        # would stay half for good.
        if newest_trades is not None:
            trade_end = min(end, newest_trades.date() - timedelta(days=1))
        # Open interest reaches up to whatever Databento has now. Stopping
        # at midnight, as before, stops before any day's figure is out.
        stat_limit = (newest_stats - timedelta(minutes=STAT_SETTLE_MINUTES)
                      if newest_stats is not None else at_midnight(today))
        # How far behind the present this account is served. It is not the
        # clock: Databento hands this account data on a delay, so a figure
        # published an hour ago may still be out of reach.
        lag = None if newest_stats is None else utc_now() - newest_stats
        behind = ("" if lag is None or lag < timedelta(minutes=30) else
                  f", so your access runs about {round(lag.total_seconds() / 3600)}h behind")
        newest_day = trade_end
        while newest_day.weekday() >= 5:
            newest_day -= timedelta(days=1)
        first_oi = min([oi_start] + list(oi_first.values()))
        print(f"Looking for missing days, {start} to {trade_end}"
              + (f" (open interest from {first_oi})" if first_oi < start else "")
              + f".\nDatabento has data up to {stat_limit:%a %d/%m %H:%M} UTC, "
              + f"{stat_limit.astimezone():%H:%M} your time{behind}. Pricing is free.\n")
        for ccy in args.ccy:
            root = CONTRACTS[ccy][1]
            symbols, stype = symbol_for(root, False)
            wanted = []
            for s, e in trade_spans(flow.get(root, {}), start, trade_end):
                wanted.append(("trades", symbols, stype, s, e, s.isoformat(),
                               (e + timedelta(days=1)).isoformat(),
                               at_midnight(e + timedelta(days=1))))
            for s, e in uncached_spans(root, start, trade_end, prices, merge_gap=3):
                wanted.append(("ohlcv-1d", symbols, stype, s, e, s.isoformat(),
                               (e + timedelta(days=1)).isoformat(),
                               at_midnight(e + timedelta(days=1))))
            if not args.no_oi:
                # A provisional figure counts as missing, so the next run
                # swaps in the confirmed one.
                firm = {root: {k: v for k, v in ois.get(root, {}).items()
                               if not v.get("provisional")}}
                for s, e in uncached_spans(root, oi_first.get(root, oi_start), end,
                                           firm, merge_gap=3):
                    w_start, w_end = oi_window(s, e, stat_limit)
                    if w_end <= w_start:
                        continue        # nothing for these days can have arrived yet
                    # Open interest is per contract month, so ask for the
                    # whole parent rather than the front month alone.
                    wanted.append(("statistics", [f"{root}.FUT"], "parent", s, e,
                                   w_start.isoformat(), w_end.isoformat(), w_end))
            sub, asked = 0.0, 0
            for schema, syms, st, s, e, q_start, q_end, w_end in wanted:
                try:
                    sub += cli.metadata.get_cost(
                        dataset=DATASET, symbols=syms, stype_in=st,
                        schema=schema, start=q_start, end=q_end)
                except Exception as exc:
                    print(f"  {ccy:<5} could not price {schema} {s} to {e}: {exc}")
                    # Not asked for, so it must not be judged a holiday below.
                    failed.append((root, schema, s, e))
                    continue
                asked += 1
                plan.append((ccy, root, syms, st, schema, s, e, q_start, q_end, w_end))
            print(f"  {ccy:<5} {'up to date' if not asked else f'{asked} request(s)   ${sub:.2f}'}")
            grand += sub

    if plan:
        print(f"\n  TOTAL ${grand:.2f}")
        if grand > args.max_cost and not args.yes:
            if input(f"Over your ${args.max_cost:.2f} limit. Proceed? [y/N] ").strip().lower() != "y":
                sys.exit("Cancelled. Nothing charged.")
        oi_marked = {}
        cutoff = today - timedelta(days=4)
        for ccy, root, symbols, stype, schema, s, e, q_start, q_end, w_end in plan:
            q = dict(dataset=DATASET, symbols=symbols, stype_in=stype, schema=schema,
                     start=q_start, end=q_end)
            try:
                df = cli.timeseries.get_range(**q).to_df()
            except Exception as exc:
                # No data usually means a holiday. Not an error worth stopping
                # for. A transport failure is different: those days must stay
                # unmarked, or one bad connection turns a real trading day
                # into a permanent zero. Asking past what Databento has is
                # refused with a 422 as well, and that is no holiday either.
                msg = str(exc).lower()
                too_new = "available_end" in msg or "after the available" in msg
                empty = not too_new and ("no data" in msg or "422" in msg or "not found" in msg)
                print(f"  {ccy} {schema} {s} to {e}: "
                      f"{'no data' if empty else 'FAILED - will retry next run'} "
                      f"({type(exc).__name__})")
                if not empty:
                    failed.append((root, schema, s, e))
                continue
            if schema == "trades":
                n = aggregate_trades(df, flow, root)
                # The same trades, counted by price. Already paid for.
                aggregate_busy(df, busy, root)
                print(f"  {ccy} trades {s} to {e}: {n:,} records")
            elif schema == "statistics":
                n = aggregate_oi(df, ois, root, window_end=w_end)
                oi_marked[root] = (oi_marked.get(root, 0)
                                   + mark_empty_oi(ois, root, s, e, w_end, cutoff))
                print(f"  {ccy} open interest {s} to {e}: {n} day(s)")
            else:
                aggregate_bars(df, prices, root)
        # Trade days that came back empty are holidays. Record them, or they
        # are asked for on every run. The last four days are left alone, to
        # retry later.
        for ccy in args.ccy:
            root = CONTRACTS[ccy][1]
            spans = [(s, e) for r, sch, s, e in failed if r == root and sch == "trades"]
            marked = 0
            for a, b in merge_around(start, trade_end, spans):
                marked += mark_empty_days(flow, root, a, b, cutoff, sundays=True)
            if marked:
                print(f"  {ccy} {marked} day(s) recorded as holidays")
            if oi_marked.get(root):
                print(f"  {ccy} {oi_marked[root]} open interest day(s) recorded as holidays")
        if getattr(args, "repair_oi", False) and any(sch == "statistics" for _, sch, _, _ in failed):
            print("\n  Some open interest requests failed. Run --repair-oi again to finish.")
        save(FLOW_CACHE, flow)
        save(PRICE_CACHE, prices)
        save(OI_CACHE, ois)
        save(BUSY_CACHE, busy, compact=True)

    print("\nWriting CSVs...")
    for ccy in args.ccy:
        code, root, name = CONTRACTS[ccy]
        try:
            records = fetch_cot_cached(code, args.weeks)
        except Exception as exc:
            print(f"  {ccy:<5} COT fetch failed: {exc}")
            continue
        if not records:
            print(f"  {ccy:<5} no COT rows")
            continue
        mark_rolls(records)
        oi_days = ois.get(root, {})
        rows = write_daily(ccy, root, flow.get(root, {}), prices.get(root, {}),
                           records, oi_days, getattr(args, "oi_offset", 1),
                           getattr(args, "daily_full", False), busy.get(root, {}))
        tue, mon = write_weekly_pair(ccy, root, flow.get(root, {}), prices.get(root, {}),
                                     oi_days, rows, getattr(args, "oi_offset", 1),
                                     busy.get(root, {}))

        buf = io.StringIO()
        one = argparse.Namespace(ccy=ccy, weeks=args.weeks, out=None)
        try:
            with contextlib.redirect_stdout(buf):
                cmd_tables(one)
            weekly = "cot_flow_%s.csv" % ccy
        except Exception as exc:
            weekly = f"FAILED ({exc})"
        for line in buf.getvalue().splitlines():
            if "COULD NOT WRITE" in line or line.startswith("Saved as"):
                print("  " + line.strip())
        last = rows[-1] if rows else None
        done = [r for r in rows if r["week_complete"]]
        tail = "" if not last else (f"  last day {last['date']}  "
                                    f"delta {as_pct(last['delta_pct'])}  "
                                    f"OI {as_pct(last['oi_change_pct'])}")
        if done:
            f = done[-1]
            tail += (f"  |  week to {f['week_end']}: delta {as_pct(f['week_delta_pct'])}  "
                     f"OI {as_pct(f['week_oi_change_pct'])}  "
                     f"busy {as_pips(f['busy_pips'])}, average {as_pips(f['average_pips'])}")
        print(f"  {ccy:<5} daily_flow_{ccy}.csv + {weekly}{tail}")
        if mon:
            f = mon[-1]
            print(f"        weekly_mon_{ccy}.csv  week to Mon {f['week_end']}: "
                  f"delta {as_pct(f['delta_pct'])}  OI {as_pct(f['oi_change_pct'])}  "
                  f"busy {as_pips(f['busy_pips'])}, average {as_pips(f['average_pips'])}"
                  f"{'  (holiday)' if f['holiday'] else ''}")

        if oi_days:
            print_oi_check(ccy, oi_vs_cot(records, oi_days,
                                              offset=getattr(args, "oi_offset", 1)))

    # A blank newest day looks like a fault. It usually just means the figure
    # has not reached this account yet, so say when it will.
    if lag is not None and newest_day is not None:
        offset = getattr(args, "oi_offset", 1)
        have = any(newest_day.isoformat() in aligned_oi(ois.get(CONTRACTS[c][1], {}), offset)
                   for c in args.ccy)
        if not have:
            out = oi_published_at(newest_day)
            # The far end of the publishing window, plus the newest minutes
            # this run deliberately skipped. Before that, a blank day is
            # simply early, not a fault.
            ready = (oi_published_at(newest_day, late=True) + lag
                     + timedelta(minutes=STAT_SETTLE_MINUTES))
            if ready <= utc_now():
                print(f"\n  {newest_day:%d/%m} open interest was within reach and came back "
                      f"empty. If the next run is the same, something else is wrong.")
            else:
                print(f"\n  {newest_day:%d/%m} open interest is not in reach yet. The venue "
                      f"publishes it between about {out.astimezone():%H:%M} and "
                      f"{oi_published_at(newest_day, late=True).astimezone():%H:%M} your time, "
                      f"and your Databento access runs about "
                      f"{round(lag.total_seconds() / 3600)}h behind, so it arrives for you from "
                      f"about {ready.astimezone():%H:%M}. Run again after that.")

    if args.full_tables:
        print()
        cmd_tables_multi(argparse.Namespace(ccy=args.ccy, weeks=args.weeks, out=None))


def dbn_trade_files(roots):
    """
    Trade files from the big two-year download still on this computer, as
    (root, path, first day, last day).

    fetch saved them under dbn_files/<job id>/. Each file names its own
    contract and schema in its header, so no job list is needed to use them.
    """
    found = []
    if not os.path.isdir(DOWNLOAD_DIR):
        return found
    import databento as db
    for folder, _, names in os.walk(DOWNLOAD_DIR):
        for name in sorted(names):
            if not name.endswith((".dbn", ".dbn.zst")):
                continue
            path = os.path.join(folder, name)
            try:
                store = db.DBNStore.from_file(path)
                schema = str(store.schema or "")
                symbols = list(store.symbols or [])
                first = store.start.date() if store.start is not None else None
                # The end is the first moment not included.
                last = ((store.end - timedelta(microseconds=1)).date()
                        if store.end is not None else None)
            except Exception as exc:
                print(f"  Skipping {path}: could not read it ({type(exc).__name__}).")
                continue
            if "trades" not in schema.lower() or not symbols:
                continue
            root = str(symbols[0]).split(".")[0]
            if root in roots:
                found.append((root, path, first, last))
    return found


def day_runs(days, traded, max_days=7):
    """
    Missing days grouped into requests of up to a week.

    Two missing days share a request only if every day between them is one
    that didn't trade - a Saturday or a holiday - so a day already counted
    is never paid for twice.
    """
    runs = []
    for ds in sorted(days):
        d = date.fromisoformat(ds)
        if runs:
            s, e = runs[-1]
            between = [(e + timedelta(days=k)).isoformat() for k in range(1, (d - e).days)]
            if (d - s).days < max_days and not any(x in traded for x in between):
                runs[-1] = (s, d)
                continue
        runs.append((d, d))
    return runs


def read_counts(open_store):
    """
    Busy counts for a whole file or download, read in pieces.

    Returns the counts, and whether the file turned out to be cut short.
    Databento only warns about that, and carries on.
    """
    counts = {}
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        store = open_store()
        try:
            parts = store.to_df(count=BUSY_CHUNK)
        except TypeError:             # an older databento without count=
            parts = [store.to_df()]
        for df in parts:
            merge_busy(counts, busy_counts(df))
    short = any("truncat" in str(w.message).lower() or "incomplete" in str(w.message).lower()
                for w in caught)
    return counts, short


def cmd_busyfill(args):
    """
    Fill the busy and average prices for weeks already in your files.

    From now on the daily update counts trades by price as it downloads
    them, at no extra cost. Earlier weeks need their trades read again.
    First choice is the files from the two-year download, still in
    dbn_files: reading them is free. Any day they don't cover is priced,
    and bought only after asking. Safe to stop and run again: every day
    counted is saved as it goes, and never bought twice.
    """
    warnings.filterwarnings("ignore", message=".*did not resolve.*")
    warnings.filterwarnings("ignore", message=".*reduced quality.*")
    flow, busy = load(FLOW_CACHE), load(BUSY_CACHE)
    end = utc_today() - timedelta(days=1)
    start = end - timedelta(days=args.days)
    roots = {CONTRACTS[c][1]: c for c in args.ccy}

    traded, missing = {}, {}
    for root in roots:
        traded[root] = {ds for ds, e in flow.get(root, {}).items()
                        if not e.get("empty") and start.isoformat() <= ds <= end.isoformat()}
        missing[root] = traded[root] - set(busy.get(root, {}))
    if not any(missing.values()):
        print("Every traded day already has its prices counted. Nothing to do.")
        return
    print("Days still to count: "
          + ", ".join(f"{roots[r]} {len(v)}" for r, v in missing.items() if v) + "\n")

    # ------------------------------------------------ 1. old download files, free
    from_files = 0
    files = dbn_trade_files(set(roots))
    if files:
        import databento as db
    for root, ccy in roots.items():
        want = missing[root]
        mine = [(p, a, b) for r, p, a, b in files if r == root and any(
            (a is None or a.isoformat() <= d) and (b is None or d <= b.isoformat()) for d in want)]
        if not mine:
            continue
        print(f"  {ccy:<5} reading {len(mine)} file(s) from your old download, free...")
        counts = {}
        for path, a, b in mine:
            try:
                part, short = read_counts(lambda: db.DBNStore.from_file(path))
            except Exception as exc:
                print(f"        {os.path.basename(path)}: could not read it "
                      f"({type(exc).__name__}), skipped")
                continue
            if short:
                print(f"        {os.path.basename(path)}: file is cut short. Only its "
                      f"complete days are used.")
            merge_busy(counts, {d: v for d, v in part.items() if d in want})
        # Each day has to add up to the same total as your delta cache,
        # which was built from these same files.
        expect = {d: e["buy"] + e["sell"] + e.get("unknown", 0)
                  for d, e in flow.get(root, {}).items() if not e.get("empty")}
        n = store_busy(busy, root, counts, only=want, expect=expect)
        save(BUSY_CACHE, busy, compact=True)
        missing[root] = traded[root] - set(busy.get(root, {}))
        from_files += n
        off = sum(1 for d in counts if d in want) - n
        print(f"        {n} day(s) counted"
              + (f", {off} didn't add up and will be bought instead" if off > 0 else ""))

    # ------------------------------------------------ 2. buy what the files don't cover
    bought = 0
    left = {r: v for r, v in missing.items() if v}
    if left and args.no_buy:
        print("\n" + ", ".join(f"{roots[r]} {len(v)}" for r, v in left.items())
              + " day(s) are not in any old file. Run without --no-buy to price them.")
    elif left:
        cli = client()
        print("\nNot in any old file, so they would have to be bought again. Pricing is free.\n")
        plan, grand, by_root = [], 0.0, {}
        for root, want in left.items():
            symbols, stype = symbol_for(root, False)
            for s, e in day_runs(want, traded[root]):
                try:
                    cost = cli.metadata.get_cost(
                        dataset=DATASET, symbols=symbols, stype_in=stype, schema="trades",
                        start=s.isoformat(), end=(e + timedelta(days=1)).isoformat())
                except Exception as exc:
                    print(f"  {roots[root]:<5} could not price {s} to {e}: {exc}")
                    continue
                plan.append((root, symbols, stype, s, e))
                grand += cost
                by_root[root] = by_root.get(root, 0.0) + cost
        for root, cost in by_root.items():
            print(f"  {roots[root]:<5} {len(left[root])} day(s)   ${cost:.2f}")
        print(f"\n  TOTAL ${grand:.2f}")
        if plan and grand > args.max_cost and not args.yes:
            if input(f"Over your ${args.max_cost:.2f} limit. Buy them? [y/N] ").strip().lower() != "y":
                sys.exit("Cancelled. Nothing charged. Days already counted are kept.")
        for root, symbols, stype, s, e in plan:
            want = {d for d in left[root] if s.isoformat() <= d <= e.isoformat()}
            try:
                counts, _ = read_counts(lambda: cli.timeseries.get_range(
                    dataset=DATASET, symbols=symbols, stype_in=stype, schema="trades",
                    start=s.isoformat(), end=(e + timedelta(days=1)).isoformat()))
            except Exception as exc:
                print(f"  {roots[root]} {s} to {e}: FAILED, run busyfill again "
                      f"({type(exc).__name__})")
                continue
            n = store_busy(busy, root, counts, only=want)
            save(BUSY_CACHE, busy, compact=True)
            bought += n
            print(f"  {roots[root]} {s} to {e}: {n} day(s) counted")

    still = sum(len(traded[r] - set(busy.get(r, {}))) for r in roots)
    print(f"\nDone. {from_files} day(s) counted from your old files, free, "
          f"and {bought} bought.")
    if still:
        print(f"{still} day(s) still not counted. Run busyfill again to finish.")
    print("Now run this to write the columns:  python pipeline.py update --no-fetch")


def cmd_oicheck(args):
    """
    When did each day's open interest actually arrive?

    Every record carries the moment Databento received it. That is the
    honest answer to "could I have seen this number before I traded" -
    better than any published schedule, because it is what the pipeline
    itself would have had.

    Figures are grouped by the trade date they describe, using the same
    alignment the daily file uses, so the dates line up with its rows.
    --months prints the contract-month breakdown as well.
    """
    root = CONTRACTS[args.ccy][1]
    day = date.fromisoformat(args.date)
    cli = client()
    q_end = at_midnight(day + timedelta(days=args.days))
    newest = available_end(cli, "statistics")
    if newest is not None and q_end > newest:
        q_end = newest          # asking past what Databento has is refused
    if q_end <= at_midnight(day):
        print("Nothing can have arrived for that date yet.")
        return
    q = dict(dataset=DATASET, symbols=[f"{root}.FUT"], stype_in="parent",
             schema="statistics", start=day.isoformat(), end=q_end.isoformat())
    print(f"Cost ${cli.metadata.get_cost(**q):.4f}")
    df = cli.timeseries.get_range(**q).to_df().reset_index()
    rows = df[df["stat_type"] == STAT_OPEN_INTEREST].copy()
    if "symbol" in rows.columns:
        rows = rows[~rows["symbol"].astype(str).str.contains(r"[-:]", regex=True)]
    rows = rows[(rows["quantity"] > 0) & (rows["quantity"] < 1e12)]
    if rows.empty:
        print("No open interest records arrived in that window.")
        return

    when = "ts_ref" if "ts_ref" in rows.columns and rows["ts_ref"].notna().any() else "ts_event"
    stamped = rows[when].dt.tz_convert("America/Chicago").dt.date
    stamped = stamped.map(lambda x: x if x.weekday() < 5 else prev_trade_day(x))
    rows["trade_date"] = stamped.map(next_trade_day)      # same +1 the daily file uses
    rows["arrived_ct"] = rows["ts_recv"].dt.tz_convert("America/Chicago")
    rows["arrived_you"] = rows["ts_recv"].dt.tz_convert(args.tz)

    print(f"\n{args.ccy} open interest, by the day it describes and when it arrived\n")
    print(f"{'describes':<16}{'first arrived (CT)':<22}{'your time':<22}"
          f"{'last arrived (CT)':<22}{'total':>12}")
    for td, chunk in rows.groupby("trade_date"):
        first, last = chunk["arrived_ct"].min(), chunk["arrived_ct"].max()
        mine = chunk["arrived_you"].min()
        key = "symbol" if "symbol" in chunk.columns else "instrument_id"
        total = int(chunk.sort_values("ts_recv").groupby(key)["quantity"].last().sum())
        print(f"{td.strftime('%a %Y-%m-%d'):<16}{first.strftime('%a %d %H:%M'):<22}"
              f"{mine.strftime('%a %d %H:%M'):<22}{last.strftime('%a %d %H:%M'):<22}"
              f"{total:>12,}")

    if args.months:
        print(f"\n{'symbol':<12}{'describes':<14}{'quantity':>12}   arrived (CT)")
        for _, r in rows.sort_values(["trade_date", "quantity"], ascending=[True, False]).iterrows():
            print(f"{str(r.get('symbol', r.get('instrument_id'))):<12}"
                  f"{r['trade_date'].isoformat():<14}{int(r['quantity']):>12,}   "
                  f"{r['arrived_ct'].strftime('%a %d %H:%M')}")


def cmd_oifit(args):
    """
    Score each alignment against COT and say which one fits.

    The daily figure and the COT figure describe the same thing, so on an
    ordinary week they should agree within a fraction of a percent. If the
    daily series is a session or two out of step, the gap grows exactly
    where open interest is moving fastest - which is what the first run
    showed. Expiry weeks are left out: there the two disagree by design,
    because COT still counts a contract that has stopped trading.
    """
    ois = load(OI_CACHE)
    normalize_oi_cache(ois)
    print(f"\n{'Ccy':<6}{'weeks':>7}{'two back':>11}{'one back':>11}{'as is':>11}"
          f"{'one on':>11}{'two on':>11}   best")
    print("-" * 84)
    for ccy in args.ccy:
        code, root, _ = CONTRACTS[ccy]
        try:
            records = fetch_cot_cached(code, args.weeks)
        except Exception as exc:
            print(f"{ccy:<6} COT fetch failed: {exc}")
            continue
        days = ois.get(root, {})
        scores, counts = {}, {}
        for off in (-2, -1, 0, 1, 2):
            series = aligned_oi(days, off)
            gaps = [abs(100.0 * (series[r["date"].isoformat()]["oi"] - r["oi"]) / r["oi"])
                    for r in records
                    if r["oi"] and not roll_window(r["date"])
                    and r["date"].isoformat() in series]
            scores[off] = (sum(gaps) / len(gaps)) if gaps else None
            counts[off] = len(gaps)
        best = min((o for o in scores if scores[o] is not None),
                   key=lambda o: scores[o], default=None)
        cells = "".join(f"{scores[o]:>10.2f}%" if scores[o] is not None else f"{'-':>11}"
                        for o in (-2, -1, 0, 1, 2))
        n = max(counts.values())
        note = "" if best is None else (f"   {best:+d} sessions" if best else "   as is")
        print(f"{ccy:<6}{n:>7}{cells}{note}")
    print("-" * 84)
    print("Average gap against COT, expiry weeks excluded. Lower is better.")
    print("Under about 1% means the two sources agree. Run update --days 400")
    print("first if the week count is small - open interest history is cheap.")


def main():
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)

    p = sub.add_parser("pilot", help="cheap end-to-end test, run this first")
    p.add_argument("--ccy", default="EUR")
    p.add_argument("--days", type=int, default=120)
    p.add_argument("--yes", action="store_true")
    p.set_defaults(func=cmd_pilot)

    f = sub.add_parser("fetch", help="full batch pull")
    f.add_argument("--ccy", nargs="+",
                   default=["EUR", "JPY", "GBP", "AUD", "CAD", "CHF", "NZD"])
    f.add_argument("--years", type=float, default=2)
    f.add_argument("--budget", type=float, default=100.0)
    f.add_argument("--parent", action="store_true")
    f.add_argument("--poll", type=int, default=60)
    f.add_argument("--yes", action="store_true")
    f.set_defaults(func=cmd_fetch)

    t = sub.add_parser("tables", help="build tables from cache, free")
    t.add_argument("--ccy", nargs="+", default=["EUR"])
    t.add_argument("--weeks", type=int, default=12)
    t.add_argument("--out", default=None)
    t.set_defaults(func=cmd_tables_multi)

    u = sub.add_parser("update", help="daily top-up: missing days, then both CSVs")
    u.add_argument("--ccy", nargs="+",
                   default=["EUR", "JPY", "GBP", "AUD", "CAD", "CHF", "NZD"])
    u.add_argument("--days", type=int, default=30,
                   help="how far back to look for gaps (default 30)")
    u.add_argument("--retry", nargs="+", metavar="YYYY-MM-DD",
                   help="ask again for days wrongly recorded as holidays")
    u.add_argument("--repair-oi", action="store_true", dest="repair_oi",
                   help="once: re-check every open interest day marked as a holiday")
    u.add_argument("--oi-days", type=int, default=0, dest="oi_days",
                   help="how far back to fill open interest only (it is cheap)")
    u.add_argument("--weeks", type=int, default=104)
    u.add_argument("--max-cost", type=float, default=1.0, dest="max_cost",
                   help="ask before spending more than this (default $1)")
    u.add_argument("--yes", action="store_true", help="never ask, for scheduled runs")
    u.add_argument("--no-fetch", action="store_true", dest="no_fetch",
                   help="rewrite CSVs from cache only, buy nothing")
    u.add_argument("--no-oi", action="store_true", dest="no_oi",
                   help="skip daily exchange open interest")
    u.add_argument("--oi-offset", type=int, default=1, dest="oi_offset",
                   help="shift daily open interest this many sessions (see oifit)")
    u.add_argument("--full-tables", action="store_true", dest="full_tables")
    u.add_argument("--daily-full", action="store_true", dest="daily_full",
                   help="write every working column in the daily file")
    u.set_defaults(func=cmd_update)

    o = sub.add_parser("oicheck", help="dump one day of open interest, month by month")
    o.add_argument("--ccy", default="EUR")
    o.add_argument("--date", required=True, help="first day to look at, YYYY-MM-DD")
    o.add_argument("--days", type=int, default=3, help="how many days from --date")
    o.add_argument("--tz", default="Africa/Lagos", help="your time zone")
    o.add_argument("--months", action="store_true", help="show each contract month")
    o.set_defaults(func=cmd_oicheck)

    ft = sub.add_parser("oifit", help="score daily open interest against COT")
    ft.add_argument("--ccy", nargs="+",
                    default=["EUR", "JPY", "GBP", "AUD", "CAD", "CHF", "NZD"])
    ft.add_argument("--weeks", type=int, default=104)
    ft.set_defaults(func=cmd_oifit)

    bf = sub.add_parser("busyfill", help="give past weeks their busy and average prices")
    bf.add_argument("--ccy", nargs="+",
                    default=["EUR", "JPY", "GBP", "AUD", "CAD", "CHF", "NZD"])
    bf.add_argument("--days", type=int, default=800,
                    help="how far back to fill (default 800, about two years)")
    bf.add_argument("--max-cost", type=float, default=1.0, dest="max_cost",
                    help="ask before spending more than this (default $1)")
    bf.add_argument("--yes", action="store_true", help="never ask")
    bf.add_argument("--no-buy", action="store_true", dest="no_buy",
                    help="only read the old download files, buy nothing")
    bf.set_defaults(func=cmd_busyfill)

    c = sub.add_parser("compare", help="rank current positioning against its own history")
    c.add_argument("--ccy", nargs="+",
                   default=["EUR", "JPY", "GBP", "AUD", "CAD", "CHF", "NZD"])
    c.add_argument("--lookback", type=int, default=104)
    c.set_defaults(func=cmd_compare)

    args = ap.parse_args()
    if getattr(args, "ccy", None):
        if isinstance(args.ccy, list):
            args.ccy = [c.upper() for c in args.ccy]
            bad = [c for c in args.ccy if c not in CONTRACTS]
        else:
            args.ccy = args.ccy.upper()
            bad = [args.ccy] if args.ccy not in CONTRACTS else []
        if bad:
            sys.exit(f"Unknown currency: {', '.join(bad)}. Choose from: {', '.join(CONTRACTS)}")
    args.func(args)


if __name__ == "__main__":
    main()
