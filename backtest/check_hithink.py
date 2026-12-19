"""Read-only cross-check against the Hithink Financial API."""

import argparse
import json
import math
import os
from collections import Counter
from datetime import datetime, time, timedelta, timezone
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import HTTPRedirectHandler, Request, build_opener


import pandas as pd


CHINA = timezone(timedelta(hours=8))
BASE_URL = "https://fuyao.aicubes.cn"


class CheckError(RuntimeError):
    pass


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def fetch(key, endpoint, **params):
    request = Request(f"{BASE_URL}{endpoint}?{urlencode(params)}", headers={"X-api-key": key})
    try:
        with build_opener(NoRedirect).open(request, timeout=20) as response:
            payload = json.load(response)
    except HTTPError as exc:
        raise CheckError(f"{endpoint}: HTTP {exc.code}") from exc
    except (URLError, TimeoutError, ValueError) as exc:
        raise CheckError(f"{endpoint}: {type(exc).__name__}") from exc
    if not isinstance(payload, dict) or type(payload.get("code")) is not int:
        raise CheckError(f"{endpoint}: invalid response envelope")
    if payload["code"] != 0:
        raise CheckError(f"{endpoint}: API code {payload['code']}")
    data = payload.get("data")
    if not isinstance(data, dict) or not isinstance(data.get("item"), list):
        raise CheckError(f"{endpoint}: invalid data.item")
    return data["item"]


def positive_number(value):
    return type(value) in (int, float) and math.isfinite(value) and value > 0


def summarize(args, result):
    args.report.parent.mkdir(parents=True, exist_ok=True)
    args.report.write_text(json.dumps(result, indent=2, allow_nan=False) + "\n", encoding="utf-8")
    counts = result.get("counts", {})
    line = "Hithink cross-check: " + result["status"]
    if counts:
        line += " (" + ", ".join(f"{label}={count}" for label, count in sorted(counts.items())) + ")"
    if result.get("reason"):
        line += ". " + result["reason"]
    print(line)
    if os.environ.get("GITHUB_STEP_SUMMARY"):
        with Path(os.environ["GITHUB_STEP_SUMMARY"]).open("a", encoding="utf-8") as summary:
            summary.write(line + "\n")


def run(args, check):
    key = os.environ.get("HITHINK_FINANCE_API_KEY", "").strip()
    if not key:
        summarize(args, {"status": "skipped", "reason": "HITHINK_FINANCE_API_KEY is unset"})
        return 0
    try:
        rows = check(args, key)
    except CheckError as exc:
        summarize(args, {"status": "error", "reason": str(exc)})
        return 2
    counts = Counter(row["status"] for row in rows)
    passed = bool(counts["match"]) and set(counts) <= {"match", "unsupported"}
    summarize(args, {"status": "pass" if passed else "review", "counts": dict(counts), "rows": rows})
    return 0 if passed else 2


def parser():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--input", type=Path, required=True)
    cli.add_argument("--report", type=Path, required=True)
    return cli


def request_window(sessions):
    def millis(day, boundary):
        return int(datetime.combine(day, boundary, CHINA).timestamp() * 1000)
    return {"start": millis(sessions[0], time.min), "end": millis(sessions[-1], time.max), "interval": "1d"}


def day_bars(rows, symbol, sessions):
    prices = {}
    for row in rows:
        stamp = row.get("date_ms")
        if type(stamp) is not int:
            raise CheckError(f"{symbol}: invalid bar date_ms")
        session = datetime.fromtimestamp(stamp / 1000, CHINA).date()
        if not sessions[0] <= session <= sessions[-1]:
            raise CheckError(f"{symbol}: bar outside the requested window ({session})")
        if session in prices:
            raise CheckError(f"{symbol}: duplicate bar for {session}")
        prices[session] = row.get("close_price")
    return prices


def compare_returns(symbol, local, remote, sessions):
    # Use returns between the same observations since providers use different adjustment anchors.
    rows = []
    previous = None
    for session in sessions:
        row = {"symbol": symbol, "date": session.isoformat()}
        if not positive_number(local.get(session)):
            rows.append({**row, "status": "missing_primary"})
        elif not positive_number(remote.get(session)):
            rows.append({**row, "status": "missing_secondary"})
        elif previous is not None:
            delta = (remote[session] / remote[previous] - local[session] / local[previous]) * 10000
            rows.append({**row, "from_date": previous.isoformat(), "difference_bp": round(delta, 4),
                         "status": "match" if abs(delta) <= 10 else "difference"})
        previous = session if positive_number(local.get(session)) and positive_number(remote.get(session)) else None
    if all(positive_number(local.get(s)) and positive_number(remote.get(s)) for s in sessions):
        first, last = sessions[0], sessions[-1]
        delta = (remote[last] / remote[first] - local[last] / local[first]) * 10000
        rows.append({"symbol": symbol, "from_date": first.isoformat(), "date": last.isoformat(),
                     "period": "window", "difference_bp": round(delta, 4),
                     "status": "match" if abs(delta) <= 10 else "difference"})
    return rows


UNSUPPORTED = {}


def read_primary(path):
    return pd.read_csv(path, usecols=["trade_date", "ts_code", "adjusted_close"]).rename(
        columns={"trade_date": "date", "ts_code": "symbol", "adjusted_close": "close"}
    )


def check(args, key):
    data = read_primary(args.input)
    data["date"] = pd.to_datetime(data["date"], errors="raise").dt.date
    sessions = sorted(data["date"].unique())[-6:]
    if len(sessions) != 6:
        raise CheckError("Primary ETF data needs six observed trading sessions")
    symbols = set(data["symbol"])
    data = data[data["date"].isin(sessions)]
    if data.duplicated(["symbol", "date"]).any():
        raise CheckError("Primary ETF data has duplicate symbol/date rows")
    observed = {symbol: dict(zip(group["date"], group["close"])) for symbol, group in data.groupby("symbol")}
    codes = sorted(symbols - UNSUPPORTED.keys())
    rows = [{"symbol": code, "status": "unsupported", "reason": reason}
            for code, reason in UNSUPPORTED.items() if code in symbols]
    endpoint = "/api/fund/market/historical-batch"
    for start in range(0, len(codes), 10):
        batch = codes[start:start + 10]
        groups = {}
        for group in fetch(key, endpoint, thscodes=",".join(batch), **request_window(sessions)):
            code = group.get("thscode")
            if code not in batch or code in groups or not isinstance(group.get("item"), list):
                raise CheckError(f"{endpoint}: unexpected or duplicate symbol group")
            groups[code] = day_bars(group["item"], code, sessions)
        for code in batch:
            rows.extend(compare_returns(code, observed.get(code, {}), groups.get(code, {}), sessions))
    return rows


if __name__ == "__main__":
    raise SystemExit(run(parser().parse_args(), check))
