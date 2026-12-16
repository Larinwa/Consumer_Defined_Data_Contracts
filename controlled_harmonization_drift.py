"""Research-only negative test: wrong distance units during HVFHV mapping.

Reuses the existing gate and independent validator. Never edits raw data,
contracts, bindings, existing reports or previous runs.
"""
from copy import deepcopy
import argparse
from pathlib import Path
import sys
from unittest.mock import patch

import harmonize_trip_data as harmonizer
import quality_gate as gate

FACTOR = 1.609344
RULE_ID = "harmonization_distance_fidelity"
ORIGINAL_PROJECTION = harmonizer.binding_projection


def faulty_projection(label, binding, source, target):
    if label != "hvfhv":
        raise ValueError("Fault experiment must apply to HVFHV only")
    experimental = deepcopy(binding)
    matches = [m for m in experimental["mappings"]
               if m["canonical_field"] == "trip_distance_miles"]
    if len(matches) != 1:
        raise ValueError("Expected exactly one distance mapping")
    mapping = matches[0]
    if mapping["transformation"]["expression"].strip() != "trip_miles":
        raise ValueError("Expected original identity distance mapping")
    mapping["transformation"]["expression"] = "trip_miles * 1.609344"
    return ORIGINAL_PROJECTION(label, experimental, source, target)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--demo", action="store_true")
    parser.add_argument("--memory-limit", help="Optional DuckDB memory limit")
    args = parser.parse_args()
    if not args.demo:
        parser.error("--demo is required; production release is not authorised")

    original_prepare = gate.prepare_source
    original_partition = gate.gate_partition
    outcomes = []

    def prepare_fault(root, run_folder, label, validator, target,
                      target_hash, memory_limit):
        print("\nCONTROLLED FAULT: HVFHV miles converted to kilometres "
              "but retained in a miles field.", flush=True)
        # Change only candidate generation. The saved binding stays intact.
        # Restore the normal projection before any validation takes place.
        with patch.object(harmonizer, "binding_projection", faulty_projection):
            entry = original_prepare(root, run_folder, label, validator,
                                     target, target_hash, memory_limit)
        entry["controlled_fault_injection"] = {
            "scenario": "hvfhv_kilometres_labelled_as_miles",
            "injection_stage": "canonical_transformation",
            "canonical_field": "trip_distance_miles",
            "original_expression": "trip_miles",
            "executed_expression": "trip_miles * 1.609344",
            "factor": FACTOR,
            "affected_eligible_records": entry["staged_records"],
            "affected_fraction": 1.0,
            "script_sha256": harmonizer.sha256_file(Path(__file__).resolve()),
            "original_binding_preserved": True,
            "purpose": "controlled_negative_test_not_observed_source_drift",
        }
        return entry

    def capture_partition(*a, **kw):
        result = original_partition(*a, **kw)
        outcomes.append(result)
        return result

    argv = [str(Path(gate.__file__)), "--demo", "--source", "hvfhv"]
    if args.memory_limit:
        argv.extend(["--memory-limit", args.memory_limit])
    with patch.object(gate, "prepare_source", prepare_fault), \
         patch.object(gate, "gate_partition", capture_partition), \
         patch.object(sys, "argv", argv):
        code = gate.main()

    # Assert the experiment's outcome only AFTER normal gate enforcement.
    # An execution failure or an unrelated quarantine is not a success.
    record = outcomes[0] if len(outcomes) == 1 else {}
    validation = record.get("validation", {})
    rules = validation.get("harmonisation_validation", {}).get("rules", [])
    fidelity = next((r for r in rules if r["id"] == RULE_ID), {})
    preparation = record.get("preparation", {})
    success = (
        code == 2
        and record.get("source") == "hvfhv"
        and record.get("source_gate") == "proceed"
        and record.get("source_validation", {}).get("summary", {}).get("quality_conformance") == "SATISFIED"
        and validation.get("evidence_verification") == "PASS"
        and validation.get("reconciliation", {}).get("status") == "PASS"
        and validation.get("harmonisation_physical_schema") == "PASS"
        and validation.get("harmonisation_validation", {}).get("summary", {}).get("execution_errors") == 0
        and preparation.get("controlled_fault_injection", {}).get("affected_fraction") == 1.0
        and preparation.get("staged_records", 0) > 0
        and fidelity.get("status") == "FAIL"
        and fidelity.get("value") == preparation.get("staged_records")
        and RULE_ID in record.get("harmonisation_gate_decision", {}).get("failed_mandatory_rules", [])
        and record.get("harmonisation_gate") == "quarantine_partition"
        and record.get("partition_outcome") == "QUARANTINED"
        and record.get("released_records") == 0
    )
    print("\nCONTROLLED NEGATIVE TEST:", "PASS" if success else "FAIL")
    if success:
        print("Confirmed: source passed, semantic rule failed, and release was prevented.")
    else:
        print("Expected semantic rejection not established. Inspect the gate report.")
    return 0 if success else 1


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as exc:
        print("CONTROLLED NEGATIVE TEST ERROR:", exc, file=sys.stderr)
        sys.exit(1)
