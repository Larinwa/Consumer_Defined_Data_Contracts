# Consumer-defined data contracts for independently produced public datasets

## Overview

This research investigates the formulation and enforcement of consumer-defined data contracts for independently produced public datasets where no formal producer-consumer agreement is assumed.

The implementation adopts the Open Data Contract Standard (ODCS) version 3.2.0 and evaluates source-level conformance, harmonisation-level conformance and operational quality gate decisions.

NYC Taxi and Limousine Commission (TLC) High-Volume For-Hire Vehicle (HVFHV) and Yellow Taxi trip records for January 2024 are used as the experimental case study.

## Research objectives

- Formulate standard-aligned consumer-defined data contracts.
- Evaluate the quality of independently published datasets.
- Establish semantic compatibility during cross-source harmonisation.
- Enforce contractual requirements through quality gates.
- Generate auditable evidence of conformance, nonconformance and enforcement decisions.

## Technologies

- Python
- Open Data Contract Standard (ODCS) v3.2.0
- YAML and JSON Schema
- DuckDB
- Apache Parquet

## Data sources

- NYC TLC January 2024 HVFHV trip records
- NYC TLC January 2024 Yellow Taxi trip records
- NYC TLC taxi-zone lookup

Official source: https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page

ODCS specification: https://bitol-io.github.io/open-data-contract-standard/v3.2.0/

## Experimental methodology

1. Source data profiling
2. Source contract formulation and validation
3. Canonical schema and source binding definition
4. Record eligibility assessment and harmonisation
5. Harmonisation contract validation
6. Operational quality gate enforcement
7. Controlled semantic fault injection
8. Independent verification of experimental outputs

## Installation

Install the required Python dependencies:

`python -m pip install -r requirements.txt`

## Scope and limitations

The implementation demonstrates consumer-controlled validation and enforcement without requiring direct participation from the data publisher.

Quality gate enforcement is evaluated using an isolated local curated storage environment. The controlled semantic fault represents an intentionally introduced unit-conversion error rather than naturally observed publisher-side drift.

The contracts express consumer-defined requirements and do not imply producer certification or negotiated service guarantees.