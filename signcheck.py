#!/usr/bin/env python3
"""
Definitive check on the delta sign convention.

The daily-delta-versus-price test is too noisy to settle this. This one
uses the bid-ask spread instead, which is mechanical.

Logic:
    If side 'B' means buy aggressor, those trades print at the ASK.
    If side 'A' means sell aggressor, those trades print at the BID.
    So within any one minute, mean price of B trades must exceed
    mean price of A trades, by roughly the spread.

    Correct convention   -> positive in nearly every minute
    Inverted convention  -> negative in nearly every minute
    Neither              -> something else is wrong

Only needs a couple of days of data. Costs pennies.

    python signcheck.py
    python signcheck.py --ccy JPY --days 3
"""

import argparse
import sys

try:
    import databento as db
    import pandas as pd
except ImportError:
    sys.exit("Missing dependency. Run:  pip install databento pandas")

from datetime import date, timedelta

DATASET = "GLBX.MDP3"
ROOTS = {"EUR": "6E", "JPY": "6J", "GBP": "6B", "AUD": "6A",
         "CAD": "6C", "CHF": "6S", "NZD": "6N", "MXN": "6M"}


def check(df, min_trades):
    """Per-minute mean price of B trades minus mean price of A trades."""
    df = df.reset_index()
    ts = "ts_recv" if "ts_recv" in df.columns else "ts_event"
    df = df[df["side"].isin(["A", "B"])].copy()
    if df.empty:
        sys.exit("No classified trades returned. Nothing to test.")
    df["minute"] = df[ts].dt.floor("min")

    grouped = df.groupby(["minute", "side"])["price"].agg(["mean", "count"]).unstack("side")
    means, counts = grouped["mean"], grouped["count"]

    both = counts.get("A", pd.Series(dtype=float)).fillna(0).ge(min_trades) & \
        counts.get("B", pd.Series(dtype=float)).fillna(0).ge(min_trades)
    usable = means[both]
    if usable.empty:
        sys.exit(f"No minutes had at least {min_trades} trades on both sides. "
                 f"Try --min-trades 1 or a longer window.")

    diff = (usable["B"] - usable["A"]).dropna()
    return diff


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--ccy", default="EUR")
    ap.add_argument("--days", type=int, default=2)
    ap.add_argument("--min-trades", type=int, default=3,
                    help="minimum trades per side per minute (default 3)")
    ap.add_argument("--yes", action="store_true")
    args = ap.parse_args()

    ccy = args.ccy.upper()
    if ccy not in ROOTS:
        sys.exit(f"Unknown currency. Choose from: {', '.join(ROOTS)}")

    end = date.today() - timedelta(days=1)
    start = end - timedelta(days=args.days)
    q = dict(dataset=DATASET, symbols=[f"{ROOTS[ccy]}.v.0"], stype_in="continuous",
             schema="trades", start=start.isoformat(), end=end.isoformat())

    client = db.Historical()
    cost = client.metadata.get_cost(**q)
    print(f"Sign check: {ccy} ({ROOTS[ccy]}.v.0), {start} to {end}")
    print(f"Cost: ${cost:.4f}")
    if not args.yes and input("Proceed? [y/N] ").strip().lower() != "y":
        sys.exit("Cancelled.")

    print("\nDownloading...")
    df = client.timeseries.get_range(**q).to_df()
    print(f"  {len(df):,} trade records")

    diff = check(df, args.min_trades)
    positive = int((diff > 0).sum())
    negative = int((diff < 0).sum())
    zero = int((diff == 0).sum())
    total = positive + negative
    rate = 100.0 * positive / total if total else 0.0

    print("\n" + "=" * 62)
    print("SIGN CHECK  (mean price of B trades minus mean price of A trades)")
    print("=" * 62)
    print(f"Minutes tested:        {len(diff):,}")
    print(f"  B priced above A:    {positive:,}  ({rate:.1f}%)")
    print(f"  B priced below A:    {negative:,}")
    print(f"  Identical:           {zero:,}")
    print(f"Median difference:     {diff.median():+.6f}")
    print(f"Mean difference:       {diff.mean():+.6f}")
    print("-" * 62)
    if rate >= 80:
        print("PASS. 'B' trades print higher, as buy aggressors should.")
        print("The convention in pipeline.py is correct. Delta signs are right.")
    elif rate <= 20:
        print("INVERTED. 'B' trades print LOWER than 'A' trades.")
        print("Swap the mapping in pipeline.py aggregate_trades():")
        print("    buy  <- side == 'A'")
        print("    sell <- side == 'B'")
        print("Then delete flow_cache.json and re-run the pilot.")
    else:
        print("UNCLEAR. Neither side dominates.")
        print("Possible causes: too few trades per minute (try --min-trades 1),")
        print("a very wide or crossed market, or a roll day mixing two contracts.")
    print("=" * 62)
    print("\nThis test is mechanical - it only measures the spread.")
    print("It says nothing about whether delta predicts anything.")


if __name__ == "__main__":
    main()
