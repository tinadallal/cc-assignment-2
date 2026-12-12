#!/usr/bin/env python3
"""Start the pipeline over HTTP for a blob that is already in `uploads/`, follow it to the
end, and print the result. Adapted from the Session 8 lab's run.py. Standard library only.

    python3 tools/run.py sales.csv                                   # local, func start
    python3 tools/run.py sales.csv --base https://$APP.azurewebsites.net --key $KEY
"""
import argparse
import json
import sys
import time
import urllib.parse
import urllib.request
from datetime import datetime


def call(method: str, url: str) -> dict:
    req = urllib.request.Request(url, method=method, data=b"" if method == "POST" else None)
    with urllib.request.urlopen(req, timeout=60) as r:
        return json.load(r)


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("blob")
    p.add_argument("--base", default="http://localhost:7071")
    p.add_argument("--key", help="function key; not needed locally")
    a = p.parse_args()

    q = f"?{urllib.parse.urlencode({'code': a.key})}" if a.key else ""
    began = time.monotonic()
    links = call("POST", f"{a.base}/api/process/{urllib.parse.quote(a.blob)}{q}")
    print(f"instance  {links['id']}")
    last = None
    while True:
        status = call("GET", links["statusQueryGetUri"])
        if status["runtimeStatus"] != last:
            last = status["runtimeStatus"]
            print(f"{time.monotonic() - began:6.1f} s  {last}")
        if last in ("Completed", "Failed", "Terminated"):
            break
        time.sleep(0.5)

    parse = lambda s: datetime.fromisoformat(s.replace("Z", "+00:00"))
    took = (parse(status["lastUpdatedTime"]) - parse(status["createdTime"])).total_seconds()
    out = status["output"]
    if isinstance(out, dict):
        brief = {k: out[k] for k in ("source", "chunks", "rows", "valid", "invalid", "revenue",
                                     "activity_ms_total", "activity_ms_max", "summary_blob")
                 if k in out}
        print("\n" + json.dumps(brief, indent=2))
    else:
        print(f"\noutput    {out}")
    print(f"\ntook      {took:.1f} s inside the orchestration, "
          f"{time.monotonic() - began:.1f} s for you")
    sys.exit(0 if last == "Completed" else 1)


if __name__ == "__main__":
    main()
