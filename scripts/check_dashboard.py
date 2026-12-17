"""Run every query of the provisioned Grafana dashboard through Grafana.

Reads the dashboard as Grafana loaded it (not the file), resolves its
variables, sends each panel query to /api/ds/query (the same endpoint the
browser uses, so Grafana's macros such as $__timeFilter are applied), and
fails if any query errors or returns no rows.

Usage (inside the Compose network): python scripts/check_dashboard.py
"""

from __future__ import annotations

import base64
import json
import os
import re
import sys
import urllib.error
import urllib.request
from typing import Any

GRAFANA_URL = os.environ.get("GRAFANA_URL", "http://grafana:3000")
DASHBOARD_UID = os.environ.get("DASHBOARD_UID", "crypto-pipeline")
TIME_RANGE = {"from": "now-1h", "to": "now"}


def api(path: str, body: dict[str, Any] | None = None) -> Any:
    credentials = f"{os.environ['GRAFANA_ADMIN_USER']}:{os.environ['GRAFANA_ADMIN_PASSWORD']}"
    request = urllib.request.Request(
        GRAFANA_URL + path,
        data=json.dumps(body).encode() if body is not None else None,
        headers={
            "Authorization": "Basic " + base64.b64encode(credentials.encode()).decode(),
            "Content-Type": "application/json",
        },
    )
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            return json.load(response)
    except urllib.error.HTTPError as exc:
        # /api/ds/query answers 400 with the per-query errors in the body.
        return json.load(exc)


def run_query(datasource: dict[str, Any], sql: str, fmt: str) -> tuple[int, str | None]:
    """Returns (rows, error)."""
    query = {"refId": "A", "datasource": datasource, "rawSql": sql, "format": fmt, "rawQuery": True}
    result = api("/api/ds/query", {"queries": [query], **TIME_RANGE})
    answer = result.get("results", {}).get("A", {})
    if "error" in answer:
        return 0, answer["error"]
    if "results" not in result:
        return 0, result.get("message", json.dumps(result)[:300])
    frames = [frame["data"]["values"] for frame in answer.get("frames", [])]
    rows = sum(len(values[0]) for values in frames if values)
    return rows, None


def resolve_variables(dashboard: dict[str, Any]) -> dict[str, str]:
    """First value of single-value variables, every value of multi-value ones,
    formatted the way Grafana's SQL data sources interpolate them."""
    values: dict[str, str] = {}
    for variable in dashboard["templating"]["list"]:
        if variable["type"] == "custom":
            options = [o.strip() for o in variable["query"].split(",")]
        else:
            sql = variable["query"] if isinstance(variable["query"], str) else variable["query"]["rawSql"]
            query = {"refId": "A", "datasource": variable["datasource"], "rawSql": sql, "format": "table"}
            result = api("/api/ds/query", {"queries": [query], **TIME_RANGE})
            frames = result["results"]["A"].get("frames", [])
            options = [str(v) for v in frames[0]["data"]["values"][0]] if frames else []
        if not options:
            raise SystemExit(f"Variable ${variable['name']} has no values")
        if variable.get("multi"):
            # Multi-value variables are quoted and comma-separated.
            values[variable["name"]] = ",".join("'" + o.replace("'", "''") + "'" for o in options)
        else:
            values[variable["name"]] = options[0]
        print(f"${variable['name']} = {values[variable['name']]}")
    return values


def interpolate(sql: str, values: dict[str, str]) -> str:
    # Longest names first, and never touch Grafana macros ($__timeFilter).
    for name in sorted(values, key=len, reverse=True):
        sql = re.sub(rf"\$\{{{name}\}}|\${name}\b", lambda _m, n=name: values[n], sql)
    return sql


def main() -> int:
    dashboard = api(f"/api/dashboards/uid/{DASHBOARD_UID}").get("dashboard")
    if not dashboard:
        print(f"Dashboard {DASHBOARD_UID} is not provisioned")
        return 1
    print(f"Dashboard: {dashboard['title']} (version {dashboard['version']})")
    values = resolve_variables(dashboard)

    failures = 0
    for panel in dashboard["panels"]:
        if panel["type"] == "row":
            continue
        for target in panel.get("targets", []):
            sql = interpolate(target["rawSql"], values)
            rows, error = run_query(target["datasource"], sql, target.get("format", "time_series"))
            status = "ok" if error is None and rows > 0 else "FAIL"
            failures += status == "FAIL"
            detail = f"error: {error}" if error else f"{rows} rows"
            print(f"  [{status}] {panel['title']} / {target['refId']}: {detail}")
    print(f"{failures} failing quer{'y' if failures == 1 else 'ies'}")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
