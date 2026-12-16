"""Exercise two consumer-side quality gates in an isolated local release sink.

This demonstration reads ORIGINAL Parquet partitions, not previous research
outputs or reports. It publishes only freshly validated, admitted canonical
records to a run-scoped curated directory. It cannot publish to production:
the research contracts are still drafts and this is a local demonstration.
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

import duckdb

from harmonize_trip_data import (
    SOURCES, TARGET_CONTRACT, SCHEMA_FILE, require, sha256_file, read_yaml,
    custom_properties, contract_validator, check_contract, prepare_source,
)
from verify_contract import (
    stamp, configure, raw_contract, raw_name, source_evaluation, evaluate_partition,
    write_report,
)


def policy_for(contract, harmonisation=False):
    """Fail closed on any policy semantics that this implementation cannot enforce."""
    policy = custom_properties(contract)["enforcementPolicy"]
    supported = {
        "structuralFailure": "block_partition",
        "errorSeverityFailure": "quarantine_partition",
        "warningSeverityFailure": "alert_steward",
        "diagnosticFailure": "alert_steward",
        "validationError": "block_partition",
        "unimplementedRule": "block_partition",
        "excludeDiagnosticsFromConformance": True,
        "preserveRawData": True,
        "preserveSourceVerdict": True,
        "quarantineIneligibleRecords": True,
        "requireRevalidationBeforeRelease": True,
        "recordValidationResults": True,
    }
    if harmonisation:
        supported.update(upstreamBlockingFailure="quarantine_partition",
                         automaticHistoricalSubstitution=False,
                         releaseOnlyAfterValidation=True)
    require(policy == supported, "Unsupported or changed enforcement policy")
    return policy


def decision(result, policy):
    """Separate rule verdicts from declared release actions."""
    rules = result["rules"]
    summary = result["summary"]
    require(rules and len(rules) == summary["rules_evaluated"], "Incomplete validation evidence")
    alerts = []
    blockers = []
    errors = []
    for r in rules:
        status = r["status"]
        require(status in {"PASS", "FAIL", "REVIEW", "REPORTED", "ERROR"},
                "Unrecognised validation status")
        if status == "ERROR":
            errors.append(r["id"])
        elif status == "FAIL" and r["severity"] == "error":
            blockers.append(r["id"])
        elif status == "FAIL" and r["severity"] == "warning":
            alerts.append(r["id"])
        elif status == "REVIEW":
            alerts.append(r["id"])
        elif status == "FAIL":
            raise ValueError("Failed rule has no declared enforcement action")
    if errors or summary["execution_errors"] or summary["mandatory_quality_rules"] == "NOT_ESTABLISHED":
        return {"action": policy["validationError"], "failed_mandatory_rules": blockers,
                "execution_errors": errors, "steward_review_rule_ids": alerts}
    if blockers or summary["mandatory_quality_rules"] == "VIOLATED":
        return {"action": policy["errorSeverityFailure"], "failed_mandatory_rules": blockers,
                "execution_errors": errors, "steward_review_rule_ids": alerts}
    require(summary["mandatory_quality_rules"] == "SATISFIED",
            "Mandatory quality verdict not established")
    return {"action": "proceed", "failed_mandatory_rules": [],
            "execution_errors": [], "steward_review_rule_ids": alerts}


def check_inputs(root, label, raw_hash, source_hash, target_hash, binding_hash, zone_hash, schema_hash):
    expected = {
        SOURCES[label][0]: raw_hash,
        raw_name(label): source_hash,
        TARGET_CONTRACT: target_hash,
        SOURCES[label][1]: binding_hash,
        "taxi_zone_lookup.csv": zone_hash,
        SCHEMA_FILE: schema_hash,
    }
    for filename, digest in expected.items():
        require(sha256_file(root / filename) == digest, f"Input changed during gate execution: {filename}")


def quarantine(run, record, stage_dir):
    """In the file-based demonstration, preserve raw bytes in place, deny release,
    and store a blocked-partition pointer plus any staged/quarantined evidence."""
    label = record["source"]
    destination = run / "quarantine" / label
    destination.mkdir(parents=True, exist_ok=True)
    if stage_dir.exists():
        stage_dir.rename(destination / "blocked_staging")
    write_report(destination / "partition.json", record)
    record["quarantine_evidence"] = f"quarantine/{label}/partition.json"
    require(not (run / "curated" / label).exists(), "Blocked partition appeared in curated output")


def gate_partition(root, run, label, validator, target, target_hash,
                   target_policy, zone_hash, schema_hash, memory_limit):
    stage_root = run / "_staging"
    stage_dir = stage_root / label
    reports = run / "reports"
    record = {
        "source": label, "raw_file": SOURCES[label][0],
        "source_gate": "NOT_EVALUATED", "harmonisation_gate": "NOT_EVALUATED",
        "publication": "NOT_AUTHORISED",
        "release_scope": "isolated_local_gate_demonstration",
        "released_records": 0,
    }
    print(f"\n{'=' * 60}\nGATE PARTITION: {label}\n{'=' * 60}", flush=True)
    try:
        source, source_hash = raw_contract(root, validator, label)
        source_policy = policy_for(source)
        binding, binding_hash = read_yaml(root / SOURCES[label][1])
        raw_path = root / SOURCES[label][0]
        raw_hash = sha256_file(raw_path)
        record.update(raw_sha256=raw_hash, source_contract_sha256=source_hash,
                      source_contract_version=source["version"],
                      target_contract_sha256=target_hash, target_contract_version=target["version"],
                      binding_sha256=binding_hash, binding_version=binding["binding"]["version"],
                      raw_preserved_in_place=True)
        with duckdb.connect() as con:
            configure(con, root, memory_limit)
            source_result = source_evaluation(con, root, raw_path, source)
        check_inputs(root, label, raw_hash, source_hash, target_hash, binding_hash, zone_hash, schema_hash)
        record["source_validation"] = source_result
        first_decision = decision(source_result, source_policy)
        record["source_gate_decision"] = first_decision
        record["source_gate"] = first_decision["action"]
        print("SOURCE GATE:", record["source_gate"], flush=True)

        if first_decision["action"] != "proceed":
            record["harmonisation_gate"] = "SKIPPED_UPSTREAM_BLOCK"
            record["partition_outcome"] = ("QUARANTINED" if first_decision["action"] == "quarantine_partition" else "BLOCKED")
            quarantine(run, record, stage_dir)
            print(f"{label}: {record['partition_outcome']}; no downstream transformation or release.", flush=True)
            return record

        # Fresh candidate from raw data; never reuse the research staging run.
        print("Source admitted. Preparing a fresh candidate for gate validation.", flush=True)
        entry = prepare_source(root, stage_root, label, validator, target, target_hash, memory_limit)
        record["preparation"] = entry
        require(entry["raw_sha256"] == raw_hash and
                entry["source_contract"]["sha256"] == source_hash and
                entry["target_contract"]["sha256"] == target_hash and
                entry["binding"]["sha256"] == binding_hash, "Input changed after source gate")

        # Existing contract engine independently verifies original rows, eligibility,
        # canonical data, rule outcomes and input hashes, and rechecks the source.
        validated = evaluate_partition(root, stage_root, entry, target, target_hash,
                                       validator, memory_limit, reports, zone_hash, schema_hash)
        record["validation"] = validated
        require(validated["evidence_verification"] == "PASS" and
                validated["reconciliation"]["status"] == "PASS" and
                validated["harmonisation_physical_schema"] == "PASS",
                "Required validation evidence failed")
        repeat_source = decision(validated["source_validation"], source_policy)
        record["source_revalidation_decision"] = repeat_source
        if repeat_source["action"] != "proceed":
            record["source_gate"] = repeat_source["action"]
            record["harmonisation_gate"] = "UPSTREAM_REVALIDATION_BLOCK"
            record["partition_outcome"] = ("QUARANTINED" if repeat_source["action"] == "quarantine_partition" else "BLOCKED")
            quarantine(run, record, stage_dir)
            print(f"{label}: {record['partition_outcome']}; source revalidation failed.", flush=True)
            return record

        final_decision = decision(validated["harmonisation_validation"], target_policy)
        record["harmonisation_gate_decision"] = final_decision
        record["harmonisation_gate"] = final_decision["action"]
        print("HARMONISATION GATE:", record["harmonisation_gate"], flush=True)
        if final_decision["action"] != "proceed":
            record["partition_outcome"] = ("QUARANTINED" if final_decision["action"] == "quarantine_partition" else "BLOCKED")
            quarantine(run, record, stage_dir)
            print(f"{label}: {record['partition_outcome']}; no curated data.", flush=True)
            return record

        # Only a freshly validated candidate can reach the run-scoped curated sink.
        check_inputs(root, label, raw_hash, source_hash, target_hash, binding_hash, zone_hash, schema_hash)
        stage_file = stage_dir / "harmonized.parquet"
        excluded_file = stage_dir / "excluded_records.parquet"
        require(sha256_file(stage_file) == validated["staged_sha256"], "Staged bytes changed")
        require(sha256_file(excluded_file) == entry["excluded_evidence"]["sha256"], "Excluded evidence changed")
        require(entry["staged_records"] > 0, "No eligible records to publish")
        q = run / "quarantine" / label
        q.mkdir(parents=True, exist_ok=True)
        excluded_file.rename(q / "excluded_records.parquet")
        record["excluded_records"] = entry["excluded_records"]
        record["excluded_evidence"] = f"quarantine/{label}/excluded_records.parquet"

        curated = run / "curated" / label
        curated.mkdir(parents=True, exist_ok=False)
        stage_file.rename(curated / "harmonized.parquet")
        require(sha256_file(curated / "harmonized.parquet") == validated["staged_sha256"],
                "Published bytes differ from the validated candidate")
        record["partition_outcome"] = "ACCEPT_WITH_QUARANTINED_RECORDS" if entry["excluded_records"] else "ACCEPT"
        record["publication"] = "RELEASED_TO_DEMONSTRATION_CURATED_STORAGE"
        record["released_records"] = entry["staged_records"]
        record["curated_file"] = f"curated/{label}/harmonized.parquet"
        record["curated_sha256"] = validated["staged_sha256"]
        stage_dir.rmdir()
        print(f"{label}: {record['partition_outcome']}; {record['released_records']:,} records released to demo sink.", flush=True)
        return record
    except Exception as exc:
        # Fail closed even if an exception occurred during the rename/check.
        curated = run / "curated" / label
        if curated.exists():
            blocked = run / "quarantine" / label / "failed_publication"
            blocked.parent.mkdir(parents=True, exist_ok=True)
            curated.rename(blocked)
        record.update(partition_outcome="BLOCKED", publication="NOT_AUTHORISED",
                      released_records=0, error=str(exc))
        record.pop("curated_file", None)
        record.pop("curated_sha256", None)
        quarantine(run, record, stage_dir)
        print(f"{label}: BLOCKED due to execution or evidence error: {exc}", flush=True)
        return record


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--demo", action="store_true", help="Required: isolated local gate demonstration")
    parser.add_argument("--source", choices=["both", "hvfhv", "yellow_taxi"], default="both")
    parser.add_argument("--project-dir", type=Path, default=Path(__file__).resolve().parent)
    parser.add_argument("--memory-limit", help="Optional DuckDB memory limit, e.g. 4GB")
    args = parser.parse_args()
    if not args.demo:
        parser.error("--demo is required; production release is not implemented")
    root = args.project_dir.resolve()
    validator, schema_hash = contract_validator(root)
    target, target_hash = read_yaml(root / TARGET_CONTRACT)
    check_contract(validator, target, TARGET_CONTRACT)
    target_policy = policy_for(target, harmonisation=True)
    # Explicitly acknowledge draft/research status rather than lifting restrictions.
    require(custom_properties(target)["experimentalPolicy"]["operationalReleaseAllowed"] is False,
            "Unexpected research release policy")
    zone_hash = sha256_file(root / "taxi_zone_lookup.csv")

    gate_root = root / "gate_runs"
    gate_root.mkdir(exist_ok=True)
    run_id = stamp()
    incomplete = gate_root / ("." + run_id + ".incomplete")
    final = gate_root / run_id
    incomplete.mkdir(exist_ok=False)
    for directory in ("_staging", "reports", "curated", "quarantine"):
        (incomplete / directory).mkdir()
    chosen = list(SOURCES) if args.source == "both" else [args.source]
    results = [gate_partition(root, incomplete, label, validator, target, target_hash,
                              target_policy, zone_hash, schema_hash, args.memory_limit)
               for label in chosen]

    # Commit only when the on-disk inventory agrees with the decisions.
    expected = {r["curated_file"] for r in results if r["publication"] == "RELEASED_TO_DEMONSTRATION_CURATED_STORAGE"}
    actual = {p.relative_to(incomplete).as_posix() for p in (incomplete / "curated").rglob("*.parquet")}
    require(expected == actual, "Curated inventory violates release decisions")
    for r in results:
        if r["publication"] == "RELEASED_TO_DEMONSTRATION_CURATED_STORAGE":
            require(sha256_file(incomplete / r["curated_file"]) == r["curated_sha256"],
                    "Curated file changed before run completion")
        write_report(incomplete / "reports" / f"{r['source']}_gate_decision.json", r)
    report = {
        "run_id": run_id, "scope": "isolated_local_gate_demonstration",
        "production_release": "NOT_AUTHORISED",
        "odcs_schema_sha256": schema_hash, "zone_lookup_sha256": zone_hash,
        "duckdb_version": duckdb.__version__, "partitions": results,
        "released_records": sum(r["released_records"] for r in results),
        "curated_files": sorted(actual), "curated_inventory_verified": True,
    }
    write_report(incomplete / "gate_report.json", report)
    # Run-scoped atomic directory rename. An incomplete run is not a release.
    incomplete.rename(final)
    print("\n" + "=" * 60 + "\nQUALITY GATE SUMMARY\n" + "=" * 60)
    for r in results:
        print(f"{r['source']}: {r['partition_outcome']} | released records: {r['released_records']:,}")
    print(f"Total records released to local demo sink: {report['released_records']:,}")
    print("Gate report:", final / "gate_report.json")
    print("Curated directory:", final / "curated")
    print("Quarantine directory:", final / "quarantine")
    print("Production release: NOT AUTHORISED")
    # A policy quarantine is an expected containment outcome, but the workflow
    # must not represent all partitions as successful.
    if any(r.get("error") or r["partition_outcome"] == "BLOCKED" for r in results):
        return 1
    if any(r["partition_outcome"] == "QUARANTINED" for r in results):
        return 2
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as exc:
        print("QUALITY GATE FAILED:", exc, file=sys.stderr)
        sys.exit(1)
