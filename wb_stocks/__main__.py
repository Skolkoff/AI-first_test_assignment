import argparse
import asyncio
import sys
from pathlib import Path
from tempfile import TemporaryDirectory

import uvicorn

from .config import Settings
from .demo import demo_service
from .service import Service
from .web import create_app


def main():
    parser = argparse.ArgumentParser(prog="python -m wb_stocks")
    commands = parser.add_subparsers(dest="command", required=True)
    once = commands.add_parser("once", help="Run one synchronization pass")
    modes = once.add_mutually_exclusive_group()
    modes.add_argument("--dry-run", action="store_true", help="Build a plan without stock writes")
    modes.add_argument("--verify", action="store_true", help="Read back quantities after writing")
    modes.add_argument("--demo", action="store_true", help="Run against an in-memory Wildberries simulation")
    once.add_argument("--reconcile", action="store_true", help="Compare saved quantities with WB before updating")
    once.add_argument("--approve-mass-change", metavar="RUN_ID",
                      help="Approve the exact inventory plan of the given blocked run")
    serve = commands.add_parser("serve", help="Start the dashboard and scheduler")
    serve_modes = serve.add_mutually_exclusive_group()
    serve_modes.add_argument("--demo", action="store_true", help="Preview using an isolated local simulation")
    serve_modes.add_argument("--status-only", action="store_true", help="Open the saved report without running a sync")
    serve.add_argument("--port", type=int, default=8000)
    args = parser.parse_args()
    if args.command == "once" and (args.dry_run or args.demo) and (args.reconcile or args.approve_mass_change):
        parser.error("--reconcile and --approve-mass-change require a normal or verified write pass")
    try:
        if args.demo:
            with TemporaryDirectory(prefix="webstocks-demo-") as directory:
                return execute(args, demo_service(Path(directory)))
        return execute(args, Service(Settings.load()))
    except (ValueError, OSError) as exc:
        print(f"WebStocks configuration: {exc}", file=sys.stderr)
        return 2


def execute(args, service):
    if args.command == "serve":
        uvicorn.run(create_app(service, demo=args.demo, status_only=args.status_only), host="127.0.0.1", port=args.port,
                    proxy_headers=False, access_log=False)
        return 0
    report = asyncio.run(service.run(dry=args.dry_run, verify=args.verify,
                                     mode="demo" if args.demo else "once",
                                     reconcile=args.reconcile, approve=args.approve_mass_change))
    print(f"{report['status']} • run {report['id']} • {report['rows']} rows • "
          f"{report['planned']} planned • {report['accepted']} accepted • "
          f"{len(report['issues'])} exclusions")
    if report["skipped"]:
        print(f"{report['skipped']} unchanged")
    if report["reconciled"]:
        print(f"{report['reconciled']} reconciled • {report['drift']} differences")
    if report["guard"]:
        guard = report["guard"]
        print(f"Mass change: {guard['new_zeros']} new zeros, {guard['missing']} absent "
              f"({guard['percent']}% of last confirmed CSV)")
    if report["verified"] is not None:
        print(f"{report['verified']} verified")
    if report["warehouse"]:
        print(f"Warehouse {report['warehouse']['id']}: {report['warehouse']['name']}")
    if report["incident"] and report["incident"] != report["error"]:
        print(f"CSV state: {report['incident']}")
    if report["error"]:
        print(f"Reason: {report['error']}" + (f" (HTTP {report['http']})" if report.get("http") else ""))
    if report.get("detail"):
        print(f"Details: {report['detail']}")
    for diagnostic in report["issues"][:15]:
        print(f"  {diagnostic['code']}: {', '.join(diagnostic['barcodes'])} "
              f"(lines {', '.join(map(str, diagnostic['lines'])) or '–'})")
    for batch in report["batches"]:
        if batch["status"] != "accepted":
            print(f"  Batch {batch['number']}: {batch['status']} ({batch.get('http') or '–'})")
    return 0 if report["status"] in {"success", "planned"} else 1


if __name__ == "__main__":
    raise SystemExit(main())
