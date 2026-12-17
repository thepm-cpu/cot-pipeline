#!/usr/bin/env python3
"""
Price a Databento request before spending anything.

Cost checks are free and unmetered. This script downloads NO data.
It asks Databento what the request would cost, broken down by currency
and by year, then tells you whether it fits your budget.

    pip install databento
    export DATABENTO_API_KEY=db-xxxxxxxx
    python cost_check.py --years 5 --budget 100

Options:
    --front     front month only (default, cheapest)
    --parent    every expiry - matches COT scope, costs several times more
    --ccy       limit to specific currencies, e.g. --ccy EUR JPY
"""

import argparse
import sys
from datetime import date, timedelta

try:
    import databento as db
except ImportError:
    sys.exit("Missing dependency. Run:  pip install databento")

DATASET = "GLBX.MDP3"

ROOTS = {
    "EUR": ("6E", "Euro FX"),
    "JPY": ("6J", "Japanese yen"),
    "GBP": ("6B", "British pound"),
    "AUD": ("6A", "Australian dollar"),
    "CAD": ("6C", "Canadian dollar"),
    "CHF": ("6S", "Swiss franc"),
    "NZD": ("6N", "New Zealand dollar"),
    "MXN": ("6M", "Mexican peso"),
}


def price(client, root, start, end, use_parent, schema="trades"):
    """Free metadata call. Returns dollars, or None if the query is rejected."""
    if use_parent:
        symbols, stype = [f"{root}.FUT"], "parent"
    else:
        symbols, stype = [f"{root}.v.0"], "continuous"
    try:
        return client.metadata.get_cost(
            dataset=DATASET,
            symbols=symbols,
            stype_in=stype,
            schema=schema,
            start=start.isoformat(),
            end=end.isoformat(),
        )
    except Exception as exc:
        print(f"    {root} {start.year}: query rejected - {exc}", file=sys.stderr)
        return None


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--years", type=int, default=5)
    ap.add_argument("--budget", type=float, default=100.0)
    ap.add_argument("--ccy", nargs="+", default=None)
    ap.add_argument("--parent", action="store_true",
                    help="all expiries instead of front month")
    args = ap.parse_args()

    wanted = [c.upper() for c in (args.ccy or ROOTS)]
    bad = [c for c in wanted if c not in ROOTS]
    if bad:
        sys.exit(f"Unknown: {', '.join(bad)}. Choose from: {', '.join(ROOTS)}")

    end = date.today()
    start = end - timedelta(days=365 * args.years)
    scope = "all expiries" if args.parent else "front month"

    print(f"Pricing {args.years} years of '{'trades'}' data, {scope}")
    print(f"Range: {start} to {end}")
    print(f"Currencies: {', '.join(wanted)}")
    print("Nothing is downloaded. Cost checks are free.\n")

    client = db.Historical()

    # Year-by-year so you can see which periods are expensive,
    # and so one failure does not kill the whole estimate.
    years = []
    y_start = start
    while y_start < end:
        y_end = min(date(y_start.year + 1, y_start.month, 1), end)
        years.append((y_start, y_end))
        y_start = y_end

    print(f"{'Currency':<10}" + "".join(f"{s.year:>10}" for s, _ in years) + f"{'Total':>12}")
    print("-" * (10 + 10 * len(years) + 12))

    grand = 0.0
    unknown = False
    for ccy in wanted:
        root, _ = ROOTS[ccy]
        row, subtotal = [], 0.0
        for s, e in years:
            c = price(client, root, s, e, args.parent)
            if c is None:
                row.append("   err")
                unknown = True
            else:
                row.append(f"{c:>10.2f}")
                subtotal += c
        grand += subtotal
        print(f"{ccy:<10}" + "".join(row) + f"{subtotal:>12.2f}")

    print("-" * (10 + 10 * len(years) + 12))
    print(f"{'TOTAL':<10}" + " " * (10 * len(years)) + f"{grand:>12.2f}")

    # Daily bars are cheap and make the flow data usable for backtesting.
    ohlcv = 0.0
    for ccy in wanted:
        c = price(client, ROOTS[ccy][0], start, end, args.parent, schema="ohlcv-1d")
        if c:
            ohlcv += c
    print(f"{'+ daily bars':<10}" + " " * (10 * len(years)) + f"{ohlcv:>12.2f}")
    print(f"{'GRAND':<10}" + " " * (10 * len(years)) + f"{grand + ohlcv:>12.2f}")

    print()
    total = grand + ohlcv
    if unknown:
        print("Some queries failed, so this total is incomplete. Treat it as a floor.")
    if total <= args.budget:
        headroom = args.budget - total
        print(f"FITS your ${args.budget:.0f} budget. ${headroom:.2f} left over.")
    else:
        over = total - args.budget
        print(f"OVER budget by ${over:.2f}.")
        print("Cut in this order, cheapest sacrifice first:")
        print("  1. Drop MXN, NZD, CHF - thin contracts, weakest signal")
        print("  2. Shorten to 3 years - still ~150 weekly observations")
        print("  3. Front month only, if you used --parent")


if __name__ == "__main__":
    main()
