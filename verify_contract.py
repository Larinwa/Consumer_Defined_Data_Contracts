"""Shared ODCS/DuckDB validator for raw and research-staged trip data.

This is validation, not release enforcement. A research run can contain a
source partition that fails its upstream contract, but cannot authorise release.
"""
from __future__ import annotations

import argparse
import json
import math
import operator
import sys
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

import duckdb

from harmonize_trip_data import (
    SOURCES, TARGET_CONTRACT, SCHEMA_FILE, require, sha256_file, sql_string,
    sql_identifier, read_yaml, custom_properties, single_object, schema_fields,
    physical_types, actual_types, scalar, contract_validator, check_contract,
    checked_expression, eligibility_rules, binding_projection, check_source_structure,
)

OPS = {
    "mustBe": operator.eq, "mustNotBe": operator.ne,
    "mustBeGreaterThan": operator.gt, "mustBeGreaterOrEqualTo": operator.ge,
    "mustBeLessThan": operator.lt, "mustBeLessOrEqualTo": operator.le,
}


def stamp():
    return datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "_" + uuid4().hex[:8]


def query_for(rule, obj):
    if rule["type"] == "sql":
        return checked_expression(rule["query"], rule["id"]).replace(
            "{object}", sql_identifier(obj))
    if rule["type"] == "library" and rule.get("metric") == "rowCount":
        return f"SELECT COUNT(*) FROM {sql_identifier(obj)}"
    raise ValueError(f"Unsupported rule type/metric: {rule['id']}")


def evaluate(con, contract):
    obj = single_object(contract)
    results = []
    for rule in obj.get("quality", []):
        diagnostic = custom_properties(rule).get("diagnosticOnly", False)
        severity = rule.get("severity", "error")
        item = {
            "id": rule["id"], "name": rule["name"], "severity": severity,
            "diagnostic_only": diagnostic, "unit": rule.get("unit"),
            "requirements": {k: rule[k] for k in OPS if k in rule},
        }
        print(f"  {rule['name']} ...", end=" ", flush=True)
        try:
            require(isinstance(diagnostic, bool), "diagnosticOnly must be Boolean")
            require(severity in {"error", "warning", "info"}, "Unsupported severity")
            require(bool(item["requirements"]), "No supported comparison operator")
            value = scalar(con, query_for(rule, obj["name"]))
            require(value is not None and math.isfinite(value), "Invalid scalar metric")
            # All current queries give integer or floating-point metrics;
            # decimal conversion only for report serialization.
            item["value"] = value if isinstance(value, (int, float)) else float(value)
            passed = all(OPS[k](value, threshold) for k, threshold in item["requirements"].items())
            item["status"] = ("REPORTED" if passed else "REVIEW") if diagnostic else ("PASS" if passed else "FAIL")
            print(f"{item['status']} ({value})", flush=True)
        except Exception as exc:
            item.update(status="ERROR", error=str(exc))
            print("ERROR:", exc, flush=True)
        results.append(item)
    require(bool(results), "No rules evaluated")
    errors = sum(r["status"] == "ERROR" for r in results)
    failed = sum(r["status"] == "FAIL" for r in results)
    blocking = sum(r["status"] == "FAIL" and r["severity"] == "error" for r in results)
    summary = {
        "rules_evaluated": len(results),
        "requirements_satisfied": sum(r["status"] == "PASS" for r in results),
        "requirements_violated": failed,
        "diagnostics_evaluated": sum(r["diagnostic_only"] for r in results),
        "diagnostics_requiring_review": sum(r["status"] == "REVIEW" for r in results),
        "execution_errors": errors,
        "blocking_failures": blocking,
        "quality_conformance": "NOT_ESTABLISHED" if errors else ("VIOLATED" if failed else "SATISFIED"),
        "mandatory_quality_rules": "NOT_ESTABLISHED" if errors else ("VIOLATED" if blocking else "SATISFIED"),
    }
    return {"rules": results, "summary": summary}


def raw_name(label):
    return "hvfhv_data_contract.yaml" if label == "hvfhv" else "yellow_taxi_data_contract.yaml"


def configure(con, root, memory_limit):
    if memory_limit:
        con.execute("SET memory_limit = " + sql_string(memory_limit))
    temp = root / "staging" / "duckdb_temp" / stamp()
    temp.mkdir(parents=True)
    con.execute("SET temp_directory = " + sql_string(temp))
    zones = root / "taxi_zone_lookup.csv"
    require(zones.is_file(), f"Missing zone lookup: {zones}")
    con.execute(f"CREATE VIEW zones AS SELECT * FROM read_csv_auto({sql_string(zones)})")
    # Lookup must not introduce ambiguous/doubled identities.
    require(scalar(con, "SELECT COUNT(*) - COUNT(DISTINCT LocationID) FROM zones") == 0,
            "Zone reference has duplicate or null LocationID")
    require(scalar(con, "SELECT COUNT(*) FROM zones WHERE LocationID IN (264,265)") == 2,
            "Zone reference missing documented special codes 264/265")


def raw_contract(root, validator, label):
    name = raw_name(label)
    c, digest = read_yaml(root / name)
    check_contract(validator, c, name)
    return c, digest


def source_evaluation(con, root, raw_path, contract):
    raw_sql = f"SELECT * FROM read_parquet({sql_string(raw_path)})"
    actual = check_source_structure(con, raw_sql, contract)
    obj = single_object(contract)["name"]
    con.execute(f"CREATE OR REPLACE VIEW {sql_identifier(obj)} AS {raw_sql}")
    print("\nSOURCE QUALITY RULES (original unfiltered partition)", flush=True)
    result = evaluate(con, contract)
    result["physical_schema"] = actual
    result["physical_schema_validation"] = "PASS"
    return result


def verified_file(root, name, expected_hash):
    path = (root / name).resolve()
    require(path.is_relative_to(root.resolve()), f"File escapes expected directory: {name}")
    require(path.is_file(), f"Missing file: {path}")
    require(sha256_file(path) == expected_hash, f"SHA-256 mismatch: {path}")
    return path


def independent_reference(con, label, raw_path, digest, predicates):
    """Independent case-study oracle: no binding SQL or staged values consumed."""
    criteria = " AND ".join(f"COALESCE(({p}), FALSE)" for p in predicates.values())
    failures = ", ".join(
        f"CASE WHEN NOT COALESCE(({p}), FALSE) THEN {sql_string(k)} ELSE NULL END"
        for k, p in predicates.items()
    )
    con.execute(f"""
        CREATE VIEW reference_raw AS
        SELECT *, concat({sql_string(label + ':' + digest + ':')},
                         file_row_number::VARCHAR) AS source_record_id
        FROM read_parquet({sql_string(raw_path)}, file_row_number=true)
    """)
    con.execute(f"""
        CREATE VIEW reference_admitted AS
        SELECT * FROM reference_raw WHERE {criteria}
    """)
    con.execute(f"""
        CREATE VIEW reference_excluded AS
        SELECT source_record_id, file_row_number AS original_row_number,
               list_filter([{failures}], lambda x: x IS NOT NULL) AS failed_rule_ids
        FROM reference_raw WHERE NOT ({criteria})
    """)
    # Explicit, separately authored expected expressions for the TWO published
    # schemas. An additional source needs its own independent reference mapping.
    # They intentionally do not read or execute the binding transformations.
    if label == "hvfhv":
        select = """
        'hvfhv' AS source, source_record_id,
        PULocationID AS pickup_location_id, DOLocationID AS dropoff_location_id,
        pickup_datetime, dropoff_datetime,
        epoch(dropoff_datetime - pickup_datetime) / 60.0 AS trip_duration_minutes,
        trip_miles AS trip_distance_miles,
        epoch(pickup_datetime - request_datetime) / 60.0 AS request_to_pickup_minutes,
        base_passenger_fare, CAST(NULL AS DOUBLE) AS yellow_taxi_selected_fare_components
        """
    elif label == "yellow_taxi":
        select = """
        'yellow_taxi' AS source, source_record_id,
        PULocationID AS pickup_location_id, DOLocationID AS dropoff_location_id,
        tpep_pickup_datetime AS pickup_datetime, tpep_dropoff_datetime AS dropoff_datetime,
        epoch(tpep_dropoff_datetime - tpep_pickup_datetime) / 60.0 AS trip_duration_minutes,
        trip_distance AS trip_distance_miles,
        CAST(NULL AS DOUBLE) AS request_to_pickup_minutes,
        CAST(NULL AS DOUBLE) AS base_passenger_fare,
        fare_amount + extra + mta_tax + tolls_amount + improvement_surcharge
          + congestion_surcharge AS yellow_taxi_selected_fare_components
        """
    else:
        raise ValueError("Unknown source for independent reference")
    con.execute(f"CREATE VIEW expected_harmonized_trip_events AS SELECT {select} FROM reference_admitted")


def check_excluded(con, path, predicates, entry):
    """Verify the excluded multiset and its reasons, independent of staged values."""
    con.execute(f"CREATE VIEW recorded_excluded AS SELECT * FROM read_parquet({sql_string(path)})")
    cols = "source_record_id, original_row_number, failed_rule_ids"
    expected = scalar(con, "SELECT COUNT(*) FROM reference_excluded")
    observed = scalar(con, "SELECT COUNT(*) FROM recorded_excluded")
    raw = scalar(con, "SELECT COUNT(*) FROM reference_raw")
    admitted = scalar(con, "SELECT COUNT(*) FROM reference_admitted")
    mismatch = scalar(con, f"""
        WITH counts AS (
          SELECT {cols}, SUM(delta) AS net_count
          FROM (
            SELECT {cols}, 1 AS delta FROM reference_excluded
            UNION ALL
            SELECT {cols}, -1 AS delta FROM recorded_excluded
          ) AS entries
          GROUP BY {cols}
        )
        SELECT COALESCE(SUM(ABS(net_count)), 0) FROM counts
    """)
    require(raw == admitted + expected and raw == entry["raw_records"] and
            admitted == entry["eligible_records"] and expected == observed ==
            entry["excluded_records"] and mismatch == 0,
            "Raw/eligible/excluded reconciliation failed")
    return {"raw_records": raw, "eligible_records": admitted,
            "excluded_records": observed, "exclusion_identity_mismatches": mismatch,
            "status": "PASS"}


def diagnostic_statistics(con, target):
    obj = single_object(target)["name"]
    output = {}
    for d in custom_properties(target)["diagnosticMetrics"]:
        try:
            v = scalar(con, checked_expression(d["query"], d["name"]).replace("{object}", sql_identifier(obj)))
            require(v is not None and math.isfinite(v), "Unavailable or non-finite statistic")
            output[d["name"]] = {"value": float(v), "unit": d["unit"], "status": "REPORTED"}
            print(f"  {d['name']}: {v} {d['unit']}", flush=True)
        except Exception as exc:
            output[d["name"]] = {"status": "UNAVAILABLE", "reason": str(exc), "unit": d["unit"]}
            print(f"  {d['name']}: UNAVAILABLE ({exc})", flush=True)
    return output


def review_evidence(con, target, path):
    review = {}
    for rule in single_object(target)["quality"]:
        props = custom_properties(rule)
        if props.get("diagnosticOnly") and "reviewRowsPredicate" in props:
            review[rule["id"]] = checked_expression(props["reviewRowsPredicate"], rule["id"])
    if not review:
        return None
    failures = ", ".join(
        f"CASE WHEN COALESCE(({p}), FALSE) THEN {sql_string(k)} ELSE NULL END"
        for k, p in review.items()
    )
    obj = sql_identifier(single_object(target)["name"])
    con.execute(f"""
        COPY (
            SELECT source_record_id, list_filter([{failures}], lambda x: x IS NOT NULL) AS review_rule_ids
            FROM {obj}
            WHERE {" OR ".join(f"COALESCE(({p}), FALSE)" for p in review.values())}
        ) TO {sql_string(path)} (FORMAT PARQUET, COMPRESSION ZSTD)
    """)
    return {"file": str(path.name), "sha256": sha256_file(path)}


def evaluate_partition(root, run, entry, target, target_hash, validator, memory_limit, report_dir, zone_hash, schema_hash):
    label = entry["source"]
    require(label in SOURCES, "Unsupported manifest source")
    print(f"\n{'=' * 60}\nSOURCE: {label}\n{'=' * 60}", flush=True)
    require(entry["raw_file"] == SOURCES[label][0], "Unexpected source data filename")
    require(entry["source_contract"]["file"] == raw_name(label), "Unexpected source contract")
    require(entry["binding"]["file"] == SOURCES[label][1], "Unexpected binding")
    require(entry["target_contract"]["file"] == TARGET_CONTRACT, "Unexpected target contract")
    source, source_hash = raw_contract(root, validator, label)
    require(source_hash == entry["source_contract"]["sha256"] and
            source["version"] == entry["source_contract"]["version"],
            "Source contract changed after preparation")
    require(target_hash == entry["target_contract"]["sha256"] and
            target["version"] == entry["target_contract"]["version"],
            "Target contract changed after preparation")
    binding, binding_hash = read_yaml(root / SOURCES[label][1])
    require(binding_hash == entry["binding"]["sha256"] and
            binding["binding"]["version"] == entry["binding"]["version"],
            "Binding changed after preparation")
    # Verify metadata/versions; reference oracle does not consume the compiled projection.
    binding_projection(label, binding, source, target)
    print("Verifying file fingerprints...", flush=True)
    raw_path = verified_file(root, entry["raw_file"], entry["raw_sha256"])
    staged = verified_file(run, entry["staged_data"]["file"], entry["staged_data"]["sha256"])
    excluded = verified_file(run, entry["excluded_evidence"]["file"], entry["excluded_evidence"]["sha256"])
    predicates = eligibility_rules(single_object(source))
    require(predicates == entry["eligibility_predicates"], "Eligibility predicates changed")
    with duckdb.connect() as con:
        configure(con, root, memory_limit)
        source_result = source_evaluation(con, root, raw_path, source)
        print("Source conformance:", source_result["summary"]["quality_conformance"], flush=True)
        print("Reconstructing independent reference and checking excluded IDs...", flush=True)
        independent_reference(con, label, raw_path, entry["raw_sha256"], predicates)
        reconciliation = check_excluded(con, excluded, predicates, entry)
        print("Raw / eligible / excluded reconciliation: PASS", flush=True)
        expected = physical_types(schema_fields(single_object(target)))
        obj = single_object(target)["name"]
        con.execute(f"CREATE VIEW {sql_identifier(obj)} AS SELECT * FROM read_parquet({sql_string(staged)})")
        require(actual_types(con, f"SELECT * FROM {sql_identifier(obj)}") == expected,
                "Staged physical schema mismatch")
        require(actual_types(con, "SELECT * FROM expected_harmonized_trip_events") == expected,
                "Reference physical schema mismatch")
        require(scalar(con, f"SELECT COUNT(*) FROM {sql_identifier(obj)}") == entry["staged_records"],
                "Staged record count changed")
        print("\nHARMONISATION QUALITY RULES", flush=True)
        h = evaluate(con, target)
        print("\nREPORT-ONLY STATISTICS", flush=True)
        statistics = diagnostic_statistics(con, target)
        review = review_evidence(con, target, report_dir / f"{label}_review_records.parquet")
    require(sha256_file(root / "taxi_zone_lookup.csv") == zone_hash,
            "Zone reference changed during validation")
    for p, digest in [(raw_path, entry["raw_sha256"]), (staged, entry["staged_data"]["sha256"]),
                      (excluded, entry["excluded_evidence"]["sha256"])]:
        require(sha256_file(p) == digest, f"Data changed during validation: {p}")
    require(sha256_file(root / raw_name(label)) == source_hash and
            sha256_file(root / TARGET_CONTRACT) == target_hash and
            sha256_file(root / SOURCES[label][1]) == binding_hash and
            sha256_file(root / SCHEMA_FILE) == schema_hash,
            "Contract or binding changed during validation")
    ss, hs = source_result["summary"], h["summary"]
    print("\nSource quality conformance:", ss["quality_conformance"])
    print("Source mandatory quality rules:", ss["mandatory_quality_rules"])
    print("Harmonisation quality conformance:", hs["quality_conformance"])
    print("Harmonisation mandatory quality rules:", hs["mandatory_quality_rules"])
    print("Operational release: NOT AUTHORISED (research validation only)")
    return {
        "source": label, "evidence_verification": "PASS",
        "raw_sha256": entry["raw_sha256"], "staged_sha256": entry["staged_data"]["sha256"],
        "source_contract": entry["source_contract"], "binding": entry["binding"],
        "target_contract": entry["target_contract"], "reconciliation": reconciliation,
        "source_validation": source_result, "harmonisation_physical_schema": "PASS",
        "harmonisation_validation": h, "diagnostic_statistics": statistics,
        "review_evidence": review, "operational_release": "NOT_AUTHORISED",
    }


def ratios(results):
    data = {r["source"]: r.get("diagnostic_statistics", {}) for r in results}
    out = {}
    for name in ("Median trip distance", "Median trip duration", "Median average speed"):
        a = data.get("hvfhv", {}).get(name, {}).get("value")
        b = data.get("yellow_taxi", {}).get(name, {}).get("value")
        out[name] = {"hvfhv": a, "yellow_taxi": b,
                     "ratio": a / b if a is not None and b is not None and b > 0 else None}
    return out


def write_report(path, report):
    path.write_text(json.dumps(report, indent=2, allow_nan=False) + "\n", encoding="utf-8")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("dataset", choices=["hvfhv", "yellow", "yellow_taxi", "harmonization"])
    parser.add_argument("--run", type=Path, help="Research run directory containing manifest.json")
    parser.add_argument("--project-dir", type=Path, default=Path(__file__).resolve().parent)
    parser.add_argument("--memory-limit", help="Optional DuckDB memory limit, e.g. 4GB")
    args = parser.parse_args()
    root = args.project_dir.resolve()
    validator, schema_hash = contract_validator(root)
    zones = root / "taxi_zone_lookup.csv"
    zone_hash = sha256_file(zones)
    common = {"validated_at_utc": datetime.now(timezone.utc).isoformat(),
              "duckdb_version": duckdb.__version__, "odcs_schema_sha256": schema_hash,
              "zone_lookup_sha256": zone_hash, "operational_release": "NOT_AUTHORISED"}
    if args.dataset != "harmonization":
        require(args.run is None, "--run is for harmonization only")
        label = "yellow_taxi" if args.dataset == "yellow" else args.dataset
        c, digest = raw_contract(root, validator, label)
        raw = root / SOURCES[label][0]
        before = sha256_file(raw)
        with duckdb.connect() as con:
            configure(con, root, args.memory_limit)
            result = source_evaluation(con, root, raw, c)
        require(sha256_file(raw) == before and sha256_file(root / raw_name(label)) == digest and
                sha256_file(zones) == zone_hash and sha256_file(root / SCHEMA_FILE) == schema_hash,
                "Input changed during validation")
        report_dir = root / "validation_reports"
        report_dir.mkdir(exist_ok=True)
        path = report_dir / f"{label}_{stamp()}.json"
        write_report(path, {**common, "source": label, "raw_sha256": before,
                            "contract_sha256": digest, "source_validation": result})
        print(json.dumps(result["summary"], indent=2))
        print("Validation evidence:", path)
        return 1 if result["summary"]["execution_errors"] else 0

    require(args.run is not None, "--run is required for harmonization")
    run = (root / args.run).resolve()
    require(run.is_relative_to((root / "staging" / "research").resolve()),
            "Expected an isolated research run directory")
    manifest_path = run / "manifest.json"
    manifest_bytes = manifest_path.read_bytes()
    import hashlib
    manifest_hash = hashlib.sha256(manifest_bytes).hexdigest()
    manifest = json.loads(manifest_bytes)
    require(manifest["purpose"] == "isolated_research_staging" and
            manifest["operational_release"] == "NOT_AUTHORISED",
            "Invalid research manifest")
    require(manifest["odcs_schema"]["sha256"] == schema_hash, "ODCS schema changed")
    target, target_hash = read_yaml(root / TARGET_CONTRACT)
    check_contract(validator, target, TARGET_CONTRACT)
    entries = manifest["sources"]
    labels = [e["source"] for e in entries]
    require(labels and len(labels) == len(set(labels)), "Missing or duplicate source in manifest")
    report_dir = run / ("validation_" + stamp())
    report_dir.mkdir(exist_ok=False)
    results = []
    for entry in entries:
        try:
            results.append(evaluate_partition(root, run, entry, target, target_hash, validator,
                                              args.memory_limit, report_dir, zone_hash, schema_hash))
        except Exception as exc:
            results.append({"source": entry["source"], "evidence_verification": "FAILED",
                            "error": str(exc), "operational_release": "NOT_AUTHORISED"})
            print(f"VALIDATION ERROR [{entry['source']}]: {exc}", flush=True)
    require(sha256_file(manifest_path) == manifest_hash, "Preparation manifest changed")
    comparison = ratios(results)
    print("\nCROSS-SOURCE MEDIAN RATIOS (HVFHV / Yellow Taxi, report only)")
    for name, d in comparison.items():
        print(f"  {name}: {d['ratio'] if d['ratio'] is not None else 'NOT AVAILABLE'}")
    report = {**common, "run_id": manifest["run_id"], "manifest_sha256": manifest_hash,
              "sources": results, "cross_source_median_comparison": comparison}
    path = report_dir / "validation_report.json"
    write_report(path, report)
    print("\nValidation report:", path)
    print("Operational release: NOT AUTHORISED (no curated storage written)")
    failed_execution = any(
        r["evidence_verification"] != "PASS" or
        any(r[k]["summary"]["execution_errors"] for k in ("source_validation", "harmonisation_validation"))
        for r in results
    )
    return 1 if failed_execution else 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as exc:
        print("VALIDATION FAILED:", exc, file=sys.stderr)
        sys.exit(1)
