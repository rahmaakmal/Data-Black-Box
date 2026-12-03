#!/usr/bin/env python3
"""Data Black Box - Fault Injector CLI (owner: Menna).

Break the Bronze layer on purpose, in a controlled and fully reversible way,
so the team can prove that Data Quality, Incident Management, RCA, Impact
Analysis, alerts and Grafana react correctly.

Examples
--------
  python inject.py list                                  # the 6 fault types
  python inject.py scenarios                             # the scenario catalogue
  python inject.py inject schema_drift --dataset bronze.plant1_generation \
         --field DC_POWER --new-field DC_POWER_KW --pct 10 --yes
  python inject.py status
  python inject.py evaluate fault-schema-drift-1a2b3c4d5e
  python inject.py reset fault-schema-drift-1a2b3c4d5e
  python inject.py reset --all
  python inject.py run-scenario api_schema_change        # full drill
  python inject.py run-all                               # every scenario

Database settings come from DB_HOST, DB_PORT, DB_NAME, DB_USER, DB_PASSWORD
(same names as data_quality and incident_intelligence). Only databases in
FAULT_INJECTOR_ALLOWED_DBS (default: the team's test databases) are accepted.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from dbb_faults import config, evaluation, injector                     # noqa: E402
from dbb_faults.drill import DrillOptions, run_drill                     # noqa: E402
from dbb_faults.faults import DATASETS, FAULT_TYPES, FaultSpec, describe_fault_types  # noqa: E402
from dbb_faults.scenarios import load_catalog                            # noqa: E402

EXIT_OK, EXIT_FAIL, EXIT_ERROR = 0, 1, 2


def _print(obj, as_json: bool) -> None:
    if as_json:
        print(json.dumps(obj, ensure_ascii=False, indent=2, default=str))
    elif isinstance(obj, list):
        for item in obj:
            print("  " + "  ".join(f"{k}={v}" for k, v in item.items()))
    elif isinstance(obj, dict):
        for k, v in obj.items():
            if isinstance(v, (dict, list)):
                v = json.dumps(v, ensure_ascii=False, default=str)
            print(f"  {k}: {v}")
    else:
        print(obj)


def _connect():
    conn = config.connect()
    config.ensure_ledger(conn)
    return conn


def _confirm(spec: FaultSpec, args) -> None:
    if args.yes or args.dry_run:
        return
    if not sys.stdin.isatty():
        raise SystemExit("Refusing to inject without --yes in a non-interactive shell.")
    answer = input(f"Inject {spec.fault_type} into {spec.dataset}? Type the dataset name to confirm: ")
    if answer.strip() != spec.dataset:
        raise SystemExit("Not confirmed; nothing changed.")


# ------------------------------------------------------------------ commands

def cmd_list(args) -> int:
    _print(describe_fault_types(), args.json)
    return EXIT_OK


def cmd_scenarios(args) -> int:
    catalog = load_catalog(args.scenarios)
    rows = [{"scenario": s.name, "fault": s.fault.get("type"), "dataset": s.fault.get("dataset"),
             "expected_root": s.expected_root, "title": s.title} for s in catalog.values()]
    _print(rows, args.json)
    return EXIT_OK


def cmd_init(args) -> int:
    conn = _connect()
    conn.close()
    _print({"ledger": "obs.fault_injections / obs.fault_injection_rows ready"}, args.json)
    return EXIT_OK


def cmd_inject(args) -> int:
    spec = FaultSpec(
        fault_type=args.fault_type, dataset=args.dataset, pct=args.pct, count=args.count,
        field=args.field, new_field=args.new_field, value=args.value,
        multiplier=args.multiplier, source_key=args.source_key, seed=args.seed, mode=args.mode,
    ).resolved(force=args.force)
    _confirm(spec, args)
    sender = injector.make_kafka_sender(args.kafka_server) if spec.mode == "kafka" and not args.dry_run else None
    conn = _connect()
    try:
        result = injector.inject(conn, spec, actor=config.actor_name(), dry_run=args.dry_run,
                                 notes=args.notes, kafka_sender=sender)
    finally:
        conn.close()
        if sender is not None:
            sender.close()
    _print(result, args.json)
    if not args.json and not args.dry_run:
        print(f"\nNext: run Data Quality with run id {result['fault_key']}, e.g.\n"
              f"  python ../data_quality/runner.py --layer all --run-id {result['fault_key']}\n"
              f"Then: python inject.py reset {result['fault_key']}")
    return EXIT_OK


def cmd_reset(args) -> int:
    conn = _connect()
    try:
        if args.all:
            results = injector.reset_all(conn, actor=config.actor_name(), force=args.force)
        elif args.fault_key:
            results = [injector.reset(conn, args.fault_key, actor=config.actor_name(), force=args.force)]
        else:
            raise SystemExit("Give a fault key or --all.")
    finally:
        conn.close()
    _print(results if results else [{"message": "no active faults"}], args.json)
    return EXIT_OK if all(r["status"] == "reset" for r in results) else EXIT_FAIL


def cmd_status(args) -> int:
    conn = _connect()
    try:
        rows = injector.fault_status(conn, args.limit)
    finally:
        conn.close()
    _print(rows if rows else [{"message": "no faults recorded yet"}], args.json)
    return EXIT_OK


def cmd_evaluate(args) -> int:
    conn = _connect()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT dataset_name, expected_signals FROM obs.fault_injections "
                        "WHERE fault_key = %s", (args.fault_key,))
            row = cur.fetchone()
        conn.commit()
        if row is None:
            raise SystemExit(f"Unknown fault {args.fault_key}")
        dataset, expected = row
        phase = args.phase
        expected = [e for e in expected if e.get("phase", "bronze") == phase]
        run_id = args.run_id or (args.fault_key if phase == "bronze" else f"{args.fault_key}-etl")
        anomalies = evaluation.fetch_run_anomalies(conn, run_id)
        result = evaluation.evaluate_signals(
            [{k: v for k, v in e.items() if k != "phase"} for e in expected],
            anomalies, evaluation.blast_radius(conn, dataset))
        result["run_id"] = run_id
    finally:
        conn.close()
    _print(result, args.json)
    return EXIT_OK if result["verdict"] in ("DETECTED", "NO_EXPECTATION") else EXIT_FAIL


def _drill_options(args) -> DrillOptions:
    return DrillOptions(
        with_incidents=not args.no_incidents, with_etl=args.with_etl,
        etl_command=args.etl_command, keep_fault=args.keep, live_alerts=args.live_alerts,
        resolve_incidents=not args.no_resolve,
        evidence_dir=Path(args.evidence_dir) if args.evidence_dir else config.DEFAULT_EVIDENCE_DIR,
        actor=config.actor_name(),
    )


def _drill_summary(report: dict) -> dict:
    steps = report.get("steps", {})
    return {
        "scenario": report["scenario"],
        "fault_key": (report.get("fault") or {}).get("fault_key"),
        "rows": (report.get("fault") or {}).get("affected_rows"),
        "detection": (steps.get("detect") or {}).get("verdict"),
        "found": f"{(steps.get('detect') or {}).get('found_count')}/"
                 f"{(steps.get('detect') or {}).get('expected_count')}",
        "root_cause": (steps.get("root_cause") or {}).get("verdict"),
        "after_etl": ((steps.get("after_etl") or {}).get("dq") or {}).get("verdict"),
        "reset": (steps.get("reset") or {}).get("status"),
        "recovery": (steps.get("recovery") or {}).get("verdict"),
        "verdict": report["verdict"],
        "error": report.get("error"),
    }


def cmd_run_scenario(args) -> int:
    catalog = load_catalog(args.scenarios)
    if args.name not in catalog:
        raise SystemExit(f"Unknown scenario {args.name}. Known: {', '.join(catalog)}")
    config.connect().close()             # fail fast on DB / allow-list problems
    _connect().close()
    report = run_drill(_connect, catalog[args.name], _drill_options(args),
                       log=(lambda m: None) if args.json else print)
    _print(report if args.json else _drill_summary(report), args.json)
    if not args.json:
        print(f"  evidence: {report.get('evidence_file')}")
    return EXIT_OK if report["verdict"] in ("PASS", "KEPT_ACTIVE") else EXIT_FAIL


def cmd_run_all(args) -> int:
    catalog = load_catalog(args.scenarios)
    _connect().close()
    names = args.only.split(",") if args.only else list(catalog)
    summaries = []
    for name in names:
        if not args.json:
            print(f"\n=== {name} ===")
        args.keep = False
        report = run_drill(_connect, catalog[name], _drill_options(args),
                           log=(lambda m: None) if args.json else print)
        summaries.append(_drill_summary(report))
    if args.json:
        _print(summaries, True)
    else:
        print("\n=== DRILL SUMMARY ===")
        width = max(len(s["scenario"]) for s in summaries)
        for s in summaries:
            print(f"  {s['scenario']:<{width}}  detect={str(s['detection']):<9} root={str(s['root_cause']):<13} "
                  f"recovery={str(s['recovery']):<13} -> {s['verdict']}" + (f"  ({s['error']})" if s['error'] else ""))
    return EXIT_OK if all(s["verdict"] in ("PASS", "SKIPPED_NEEDS_ETL") for s in summaries) else EXIT_FAIL


# --------------------------------------------------------------------- parser

def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--json", action="store_true", help="machine-readable output")
    p.add_argument("--scenarios", default=None, help="alternative scenarios.yaml")
    sub = p.add_subparsers(dest="command", required=True)
    # Accept --json after the sub-command too (python inject.py status --json).
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument("--json", action="store_true", default=argparse.SUPPRESS)
    common.add_argument("--scenarios", default=argparse.SUPPRESS)
    _orig_add = sub.add_parser

    def _add(name, **kw):
        kw.setdefault("parents", [common])
        return _orig_add(name, **kw)

    sub.add_parser = _add  # type: ignore[assignment]

    sub.add_parser("list", help="show the 6 fault types").set_defaults(func=cmd_list)
    sub.add_parser("scenarios", help="show the scenario catalogue").set_defaults(func=cmd_scenarios)
    sub.add_parser("init", help="create the ledger tables").set_defaults(func=cmd_init)

    i = sub.add_parser("inject", help="apply one fault")
    i.add_argument("fault_type", choices=sorted(FAULT_TYPES))
    i.add_argument("--dataset", required=True, choices=sorted(DATASETS))
    g = i.add_mutually_exclusive_group()
    g.add_argument("--pct", type=float, help="percent of the dataset's rows (default per fault)")
    g.add_argument("--count", type=int, help="exact number of rows")
    i.add_argument("--field", help="JSON field to corrupt (default per fault)")
    i.add_argument("--new-field", help="schema_drift: new field name (default <field>_V2)")
    i.add_argument("--value", help="out_of_range: fixed number / type_corruption: text")
    i.add_argument("--multiplier", type=float, help="out_of_range: multiply the reading")
    i.add_argument("--source-key", help="only rows of one inverter / sensor (SOURCE_KEY)")
    i.add_argument("--seed", default="dbb", help="row-selection seed (same seed -> same rows)")
    i.add_argument("--mode", choices=["db", "kafka"], default="db",
                   help="db: change Bronze directly (default); kafka: publish corrupted messages")
    i.add_argument("--kafka-server", default=None, help="kafka mode bootstrap server")
    i.add_argument("--notes", default=None)
    i.add_argument("--dry-run", action="store_true", help="show what would change; change nothing")
    i.add_argument("--yes", action="store_true", help="do not ask for confirmation")
    i.add_argument("--force", action="store_true", help=f"allow more than {config.MAX_PCT_WITHOUT_FORCE}%%")
    i.set_defaults(func=cmd_inject)

    r = sub.add_parser("reset", help="undo a fault (or all active faults)")
    r.add_argument("fault_key", nargs="?")
    r.add_argument("--all", action="store_true")
    r.add_argument("--force", action="store_true", help="restore even rows changed after injection")
    r.set_defaults(func=cmd_reset)

    s = sub.add_parser("status", help="recent faults and their state")
    s.add_argument("--limit", type=int, default=20)
    s.set_defaults(func=cmd_status)

    e = sub.add_parser("evaluate", help="compare expected signals with detected anomalies")
    e.add_argument("fault_key")
    e.add_argument("--phase", choices=["bronze", "after_etl"], default="bronze")
    e.add_argument("--run-id", default=None, help="DQ run to evaluate (default: the fault key)")
    e.set_defaults(func=cmd_evaluate)

    for name, func, helptext in (("run-scenario", cmd_run_scenario, "run one full drill"),
                                 ("run-all", cmd_run_all, "run every scenario as a drill")):
        d = sub.add_parser(name, help=helptext)
        if name == "run-scenario":
            d.add_argument("name")
            d.add_argument("--keep", action="store_true", help="leave the fault active (demo mode)")
        else:
            d.add_argument("--only", default=None, help="comma-separated scenario names")
        d.add_argument("--no-incidents", action="store_true", help="skip Incident Intelligence")
        d.add_argument("--no-resolve", action="store_true", help="leave drill incidents open")
        d.add_argument("--live-alerts", action="store_true",
                       help="queue alerts for the real 'operations' recipient (Telegram)")
        d.add_argument("--with-etl", action="store_true",
                       help="also run the Silver/Gold ETL to watch the fault propagate")
        d.add_argument("--etl-command", default=None, help="ETL command (default $DBB_ETL_COMMAND)")
        d.add_argument("--evidence-dir", default=None)
        d.set_defaults(func=func)
    return p


def main(argv=None) -> int:
    args = build_parser().parse_args(argv)
    if not hasattr(args, "keep"):
        args.keep = False
    try:
        return args.func(args)
    except SystemExit:
        raise
    except Exception as exc:
        print(f"[ERROR] {type(exc).__name__}: {exc}", file=sys.stderr)
        return EXIT_ERROR


if __name__ == "__main__":
    raise SystemExit(main())
