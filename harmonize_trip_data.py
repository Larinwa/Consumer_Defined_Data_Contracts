"""Consumer-side research preparation: original Parquet -> staged canonical Parquet.

This step executes versioned bindings and record eligibility predicates in the
source contract. It deliberately does not implement the operational source or
harmonisation gate. Run only in explicit research mode; nothing is published to
curated storage. The complete validator will use the manifest and raw records.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import shutil
import sys
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

import duckdb
import yaml
from jsonschema.validators import validator_for


# Dataset configuration, not data-quality requirements.
SOURCES = {
    "hvfhv": ("fhvhv_tripdata_2024-01.parquet", "hvfhv_binding.yaml"),
    "yellow_taxi": ("yellow_tripdata_2024-01.parquet", "yellow_taxi_binding.yaml"),
}
SCHEMA_FILE = "odcs-json-schema-v3.2.0.json"
TARGET_CONTRACT = "harmonization_contract.yaml"
LINEAGE_FIELD = "source_record_id"
RECORD_ORDINAL = "file_row_number"


def require(condition, message):
    if not condition:
        raise ValueError(message)


def sha256_file(path):
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(8 * 1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def sql_string(value):
    return "'" + str(value).replace("'", "''") + "'"


def sql_identifier(value):
    return '"' + str(value).replace('"', '""') + '"'


def read_yaml(path):
    # Hash the same bytes that were interpreted.
    data = path.read_bytes()
    document = yaml.safe_load(data)
    require(isinstance(document, dict), f"Expected a YAML mapping: {path}")
    return document, hashlib.sha256(data).hexdigest()


def custom_properties(item):
    properties = {}
    for entry in item.get("customProperties", []):
        key = entry["property"]
        require(key not in properties, f"Duplicate custom property: {key}")
        properties[key] = entry["value"]
    return properties


def single_object(contract):
    objects = contract["schema"]
    require(len(objects) == 1, f"Expected one schema object: {contract['name']}")
    return objects[0]


def schema_fields(schema_object):
    fields = {}
    for item in schema_object["properties"]:
        require(item["name"] not in fields, f"Duplicate schema field: {item['name']}")
        fields[item["name"]] = item
    return fields


def declared_unit(item):
    return custom_properties(item).get("measurementUnit")


def physical_types(fields):
    return {name: field["physicalType"].upper() for name, field in fields.items()}


def actual_types(con, query):
    return {row[0]: row[1].upper() for row in con.execute("DESCRIBE " + query).fetchall()}


def scalar(con, query):
    rows = con.execute(query).fetchall()
    require(len(rows) == 1 and len(rows[0]) == 1, "Expected a single scalar")
    return rows[0][0]


def contract_validator(root):
    data = (root / SCHEMA_FILE).read_bytes()
    schema = json.loads(data)
    cls = validator_for(schema)
    cls.check_schema(schema)
    return cls(schema), hashlib.sha256(data).hexdigest()


def check_contract(validator, contract, filename):
    errors = list(validator.iter_errors(contract))
    if errors:
        details = "\n".join(
            f"  {'.'.join(map(str, e.absolute_path))}: {e.message}" for e in errors
        )
        raise ValueError(f"ODCS validation failed for {filename}:\n{details}")


# Binding expressions and eligibility SQL are trusted, versioned local
# configuration, not arbitrary expressions supplied by a dataset.
def checked_expression(expression, purpose):
    require(isinstance(expression, str) and expression.strip(), f"Missing {purpose}")
    require(";" not in expression, f"Multiple statements forbidden: {purpose}")
    return expression.strip()


def eligibility_rules(source_object):
    """Use the explicit record actions and predicates, not hard-coded ranges."""
    selected = {}
    for rule in source_object.get("quality", []):
        properties = custom_properties(rule)
        if properties.get("recordFailureAction") == "quarantine_record":
            key = rule["id"]
            require(key not in selected, f"Duplicate eligibility rule: {key}")
            selected[key] = checked_expression(
                properties.get("eligibilityPredicate"), key
            )
    require(selected, "No declared quarantine_record eligibility predicates")
    return selected


def binding_projection(label, binding, source_contract, target_contract):
    """Check the binding against both contracts and return a SELECT list."""
    meta = binding["binding"]
    source = single_object(source_contract)
    target = single_object(target_contract)
    require(meta["source_label"] == label, "Binding source label mismatch")
    require(meta["sql_dialect"] == "duckdb", "Unsupported SQL dialect")
    require(meta["source"] == source["name"], "Binding source object mismatch")
    require(meta["target"] == target["name"], "Binding target object mismatch")
    require(str(meta["source_contract_version"]) == str(source_contract["version"]),
            "Binding source contract version mismatch")
    require(str(meta["target_contract_version"]) == str(target_contract["version"]),
            "Binding target contract version mismatch")
    require(meta["target_contract"] == TARGET_CONTRACT, "Unexpected target contract")
    generated = binding["generated_inputs"]
    require(set(generated) == {LINEAGE_FIELD}, "Unsupported generated input")
    identity = generated[LINEAGE_FIELD]
    provenance = custom_properties(target_contract)["recordIdentity"]
    require(identity["physical_type"] == "VARCHAR" and
            identity["format"] == provenance["format"] and
            identity["row_number_base"] == provenance["rowNumberBase"] == 0 and
            identity["assign_before_filtering"] is True and
            provenance["assignBeforeFiltering"] is True,
            "Binding identity policy does not match the canonical contract")

    sf = schema_fields(source)
    tf = schema_fields(target)
    mappings = binding["mappings"]
    columns = [m["canonical_field"] for m in mappings]
    require(len(columns) == len(set(columns)), "Duplicate canonical mapping")
    # Order the projection according to the canonical schema, not arbitrary YAML order.
    require(set(columns) == set(tf), "Binding must map every canonical field exactly once")
    by_column = {m["canonical_field"]: m for m in mappings}
    projection = []
    for name, field in tf.items():
        mapping = by_column[name]
        inputs = mapping["source_fields"]
        require(isinstance(inputs, list) and len(set(inputs)) == len(inputs),
                f"Invalid source fields: {name}")
        require(set(inputs) <= set(sf) | {LINEAGE_FIELD}, f"Undeclared source field: {name}")
        require(mapping["target_type"].upper() == field["physicalType"].upper(),
                f"Binding type mismatch: {name}")
        require(mapping.get("target_unit") == declared_unit(field),
                f"Binding target unit mismatch: {name}")
        units = {f: declared_unit(sf[f]) for f in inputs
                 if f in sf and declared_unit(sf[f]) is not None}
        require(mapping.get("source_units", {}) == units,
                f"Binding source unit mismatch: {name}")
        transform = mapping["transformation"]
        require(transform["type"] == "sql", f"Unsupported transformation: {name}")
        expr = checked_expression(transform["expression"], f"mapping {name}")
        projection.append(f"({expr}) AS {sql_identifier(name)}")
    return ",\n    ".join(projection)


def check_source_structure(con, raw_query, source_contract):
    """Check the physical Parquet schema before a transformation can mask it."""
    source_fields = schema_fields(single_object(source_contract))
    actual = actual_types(con, raw_query)
    expected = physical_types(source_fields)
    missing = sorted(set(expected) - set(actual))
    mismatches = sorted(
        f"{col}: expected {expected[col]}, observed {actual[col]}"
        for col in expected.keys() & actual.keys() if expected[col] != actual[col]
    )
    require(not missing and not mismatches,
            f"Source physical schema incompatible. Missing: {missing}; types: {mismatches}")
    policy = custom_properties(source_contract)["schemaPolicy"]
    extras = sorted(set(actual) - set(expected))
    require(policy["allowAdditionalColumns"] or not extras,
            f"Unexpected source columns: {extras}")
    require(not ({LINEAGE_FIELD, RECORD_ORDINAL} & set(actual)),
            "Source has a reserved lineage field name")
    # The current source contracts allow NULL at the schema level. Row
    # eligibility is assessed separately by the declared quality predicates.
    required = [f for f, item in source_fields.items() if item.get("required")]
    if required:
        null_filter = " OR ".join(f"{sql_identifier(f)} IS NULL" for f in required)
        count = scalar(con, f"SELECT COUNT(*) FROM ({raw_query}) s WHERE {null_filter}")
        require(count == 0, f"Required source fields missing in {count} rows")
    return actual


def prepare_source(root, run_folder, label, validator, target, target_hash, memory_limit):
    filename, binding_name = SOURCES[label]
    raw_path = root / filename
    binding_path = root / binding_name
    binding, binding_hash = read_yaml(binding_path)
    source_filename = binding["binding"]["source_contract"]
    # Sources link to the specific contract filenames already in the project.
    expected_name = "hvfhv_data_contract.yaml" if label == "hvfhv" else "yellow_taxi_data_contract.yaml"
    require(source_filename == expected_name, "Unexpected source contract filename")
    source, source_hash = read_yaml(root / source_filename)
    check_contract(validator, source, source_filename)
    projection = binding_projection(label, binding, source, target)
    predicates = eligibility_rules(single_object(source))
    expected_types = physical_types(schema_fields(single_object(target)))

    print(f"\n{'=' * 60}\nSOURCE: {label}\n{'=' * 60}", flush=True)
    print("Source file:", raw_path.name, flush=True)
    print("Eligibility predicates:", ", ".join(predicates), flush=True)
    print("Hashing original Parquet file...", flush=True)
    raw_hash = sha256_file(raw_path)
    out = run_folder / label
    out.mkdir()
    stage_path = out / "harmonized.parquet"
    excluded_path = out / "excluded_records.parquet"

    with duckdb.connect() as con:
        if memory_limit:
            con.execute("SET memory_limit = " + sql_string(memory_limit))
        raw_sql = f"SELECT * FROM read_parquet({sql_string(raw_path)})"
        source_types = check_source_structure(con, raw_sql, source)
        print("Source physical schema: PASS", flush=True)

        # file_row_number is the original physical row ordinal, before filtering.
        # Hash only the immutable raw file bytes, not the trip attributes.
        con.execute(f"""
            CREATE VIEW original_rows AS
            SELECT *,
                concat({sql_string(label + ':' + raw_hash + ':')},
                       file_row_number::VARCHAR) AS source_record_id
            FROM read_parquet({sql_string(raw_path)}, file_row_number=true)
        """)

        # NULL means a predicate has not been satisfied. The same complement
        # is used for inclusion and exclusion so no row disappears in a third
        # SQL three-valued-logic state.
        criteria = " AND ".join(f"COALESCE(({p}), FALSE)" for p in predicates.values())
        failures = ", ".join(
            f"CASE WHEN NOT COALESCE(({p}), FALSE) THEN {sql_string(rule_id)} ELSE NULL END"
            for rule_id, p in predicates.items()
        )
        con.execute(f"""
            CREATE VIEW admitted_rows AS
            SELECT * FROM original_rows WHERE {criteria}
        """)
        con.execute(f"""
            CREATE VIEW excluded_rows AS
            SELECT source_record_id, file_row_number AS original_row_number,
                   list_filter([{failures}], lambda x: x IS NOT NULL) AS failed_rule_ids
            FROM original_rows WHERE NOT ({criteria})
        """)

        raw_count, admitted_count = con.execute(f"""
            SELECT COUNT(*), COUNT(*) FILTER (WHERE {criteria})
            FROM original_rows
        """).fetchall()[0]
        excluded_count = raw_count - admitted_count
        require(raw_count > 0, "Empty raw partition; staging refused")
        print(f"Raw records:      {raw_count:,}", flush=True)
        print(f"Eligible records: {admitted_count:,}", flush=True)
        print(f"Excluded records: {excluded_count:,}", flush=True)

        # No additional cleaning, rounding, deduplication or unit conversion
        # is performed by this engine outside the declared mapping expressions.
        con.execute(f"""
            CREATE VIEW staged_rows AS
            SELECT {projection}
            FROM admitted_rows
        """)
        require(actual_types(con, "SELECT * FROM staged_rows") == expected_types,
                "Actual mapped types or columns do not match the canonical contract")

        print("Writing staged canonical Parquet...", flush=True)
        con.execute(f"COPY (SELECT * FROM staged_rows) TO {sql_string(stage_path)} "
                    "(FORMAT PARQUET, COMPRESSION ZSTD)")
        con.execute(f"COPY (SELECT * FROM excluded_rows) TO {sql_string(excluded_path)} "
                    "(FORMAT PARQUET, COMPRESSION ZSTD)")

        staged_sql = f"SELECT * FROM read_parquet({sql_string(stage_path)})"
        excluded_sql = f"SELECT * FROM read_parquet({sql_string(excluded_path)})"
        require(actual_types(con, staged_sql) == expected_types,
                "Written Parquet schema does not match canonical schema")
        actual_staged = scalar(con, f"SELECT COUNT(*) FROM ({staged_sql}) s")
        actual_excluded = scalar(con, f"SELECT COUNT(*) FROM ({excluded_sql}) s")
        require(raw_count == admitted_count + actual_excluded and
                admitted_count == actual_staged and actual_excluded == excluded_count,
                "Row-count reconciliation failed")
        # Count reconciliation is intentionally NOT asserted to prove row identity.
        # Independent admitted-to-staged identity/fidelity checks belong to the
        # harmonisation contract, executed at the next validation step.

    require(sha256_file(raw_path) == raw_hash,
            "Raw Parquet bytes changed during preparation; discard this run")
    print(f"Staged records:   {actual_staged:,}", flush=True)
    print("Row-count reconciliation: PASS", flush=True)
    print("Harmonisation quality conformance: NOT EVALUATED", flush=True)
    print("Operational release: NOT AUTHORISED (research staging only)", flush=True)

    return {
        "source": label,
        "raw_file": raw_path.name,
        "raw_sha256": raw_hash,
        "source_contract": {"file": source_filename, "version": source["version"], "sha256": source_hash},
        "binding": {"file": binding_name, "version": binding["binding"]["version"], "sha256": binding_hash},
        "target_contract": {"file": TARGET_CONTRACT, "version": target["version"], "sha256": target_hash},
        "source_physical_schema": source_types,
        "canonical_physical_schema": expected_types,
        "source_document_validation": "PASS",
        "source_physical_schema_validation": "PASS",
        "source_quality_conformance": "NOT_EVALUATED_BY_THIS_STEP",
        "eligibility_predicates": predicates,
        "raw_records": raw_count,
        "eligible_records": admitted_count,
        "excluded_records": actual_excluded,
        "staged_records": actual_staged,
        "eligible_pct": 100.0 * admitted_count / raw_count,
        "row_count_reconciliation": "PASS",
        "record_identity_reconciliation": "PENDING_HARMONISATION_VALIDATION",
        "staged_data": {"file": f"{label}/harmonized.parquet", "sha256": sha256_file(stage_path)},
        "excluded_evidence": {"file": f"{label}/excluded_records.parquet", "sha256": sha256_file(excluded_path)},
        "harmonisation_quality_conformance": "NOT_EVALUATED",
        "operational_release": "NOT_AUTHORISED",
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--research", action="store_true",
                        help="Required: prepare isolated experimental data; do not publish")
    parser.add_argument("--source", choices=["both", "hvfhv", "yellow_taxi"], default="both")
    parser.add_argument("--project-dir", type=Path, default=Path(__file__).resolve().parent)
    parser.add_argument("--memory-limit", default=None,
                        help="Optional DuckDB memory limit, e.g. 4GB")
    args = parser.parse_args()
    if not args.research:
        parser.error("--research is required. Operational gates are not yet implemented.")

    root = args.project_dir.resolve()
    validator, schema_hash = contract_validator(root)
    target, target_hash = read_yaml(root / TARGET_CONTRACT)
    check_contract(validator, target, TARGET_CONTRACT)
    research_policy = custom_properties(target)["experimentalPolicy"]
    require(research_policy["operationalReleaseAllowed"] is False and
            research_policy["allowIsolatedPreparationOfSourceFailedRecords"] is True,
            "Harmonisation contract does not permit isolated research preparation")

    chosen = list(SOURCES) if args.source == "both" else [args.source]
    stage_root = root / "staging" / "research"
    stage_root.mkdir(parents=True, exist_ok=True)
    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "_" + uuid4().hex[:8]
    incomplete = stage_root / ("." + run_id + ".incomplete")
    final = stage_root / run_id
    incomplete.mkdir(exist_ok=False)

    try:
        results = [prepare_source(root, incomplete, s, validator, target, target_hash,
                                  args.memory_limit) for s in chosen]
        manifest = {
            "run_id": run_id,
            "prepared_at_utc": datetime.now(timezone.utc).isoformat(),
            "purpose": "isolated_research_staging",
            "operational_release": "NOT_AUTHORISED",
            "odcs_schema": {"file": SCHEMA_FILE, "sha256": schema_hash},
            "duckdb_version": duckdb.__version__,
            "sources": results,
        }
        (incomplete / "manifest.json").write_text(
            json.dumps(manifest, indent=2, allow_nan=False) + "\n", encoding="utf-8"
        )
        # A visible run directory is published only to research staging when
        # all requested sources and evidence have been successfully written.
        incomplete.rename(final)
    except Exception:
        shutil.rmtree(incomplete, ignore_errors=True)
        raise

    print(f"\nResearch run prepared: {final}")
    print(f"Manifest: {final / 'manifest.json'}")
    print("NEXT: harmonisation contract validation (no curated data written).")


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(f"\nSTAGING FAILED: {exc}", file=sys.stderr)
        sys.exit(1)
