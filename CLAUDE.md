# CLAUDE.md

This file guides Claude Code when working in this repository.

## Project purpose

Build a sample **Java User Defined Function (UDF)** for **Confluent Cloud (CC) Flink**
that reads patient data in **HL7 v2** format from a Kafka topic, transforms it into
**JSON**, and writes the result to another Kafka topic.

Alongside the UDF, build a **deployable demo** that stands up and runs the full
integration on a Confluent Cloud account/environment/cluster hosted on **GCP**.

## Core requirements

### Java UDF
- Parse HL7 v2 messages and extract patient fields (dozens of specific fields), then
  emit a single JSON document per record.
- Use the **HAPI HL7 v2** library: https://hapifhir.github.io/hapi-hl7v2/
  - Use the **latest stable** version of HAPI.
  - Note: HAPI HL7 v2 (`ca.uhn.hapi:hapi-base` + structure jars) is for HL7 v2 pipe
    messages. This is distinct from HAPI FHIR — do not pull in FHIR libraries.
- **Keep it simple.** Use plain Java. Do **not** add unnecessary frameworks or
  dependencies (e.g. no Spring). Minimize the dependency footprint.
- Implement against Confluent Cloud Flink's UDF contract (a `ScalarFunction` with an
  `eval` method). See:
  https://docs.confluent.io/cloud/current/flink/concepts/user-defined-functions.html
- Package as a self-contained artifact (shaded/uber JAR) suitable for upload as a
  Flink UDF artifact in CC.

### Demo deployment
Deliver the demo as a **script driven by the Confluent CLI** (`confluent ...`),
parameterized via inputs such as Confluent API key/secret, environment ID, and
cluster ID. The script must:
1. Create a CC **environment** (with the option to reuse an existing environment ID).
2. Create an **enterprise cluster** (with the option to reuse an existing cluster ID).
3. Create a **source topic** to hold sample HL7 patient data.
4. **Generate fictitious HL7 patient records** (dozens of fields) and produce them
   into the source topic automatically.
5. Build the **Java UDF** that extracts all fields from an HL7 record into JSON.
6. **Install/register the UDF** artifact in CC as part of setup.
7. Create a **Flink statement** that uses the UDF to process every source-topic
   record and write the transformed JSON into a **target topic** on the same cluster.
8. Provide **instructions** for setup, running the demo, and verifying results.

## Conventions & guidance
- Target platform: **Confluent Cloud Flink on GCP**.
- All demo automation should run through the **Confluent CLI**; avoid introducing
  other orchestration tools unless necessary.
- Use **fictitious** patient data only — never real PHI.
- Prefer the latest stable versions of build tooling and the HAPI library.
- Keep the project minimal and readable; favor the simplest implementation that
  satisfies the requirements.

## Reference documentation
- User-defined Functions in CC for Apache Flink:
  https://docs.confluent.io/cloud/current/flink/concepts/user-defined-functions.html
- HAPI HL7 v2 library: https://hapifhir.github.io/hapi-hl7v2/

## Repository layout
- [pom.xml](pom.xml) — Maven build; shades a self-contained UDF JAR. Java 11 target.
- [src/main/java/com/confluent/hca/hl7/Hl7ToJsonFunction.java](src/main/java/com/confluent/hca/hl7/Hl7ToJsonFunction.java)
  — the Flink `ScalarFunction`. Uses HAPI's `Terser` (message-type agnostic), emits
  JSON via Jackson, omits empty fields, and returns a `_parseError` JSON on failure.
- [src/test/java/com/confluent/hca/hl7/Hl7ToJsonFunctionTest.java](src/test/java/com/confluent/hca/hl7/Hl7ToJsonFunctionTest.java)
  — JUnit 5 tests for field extraction and error handling.
- [src/README.md](src/README.md) — UDF design, its limitations (curated field
  whitelist, first-occurrence only, ER7-only, flat output), and how to extend it to a
  generic "ingest anything" UDF (walk the HAPI message tree, preserve repetitions/Z
  segments). Note: the UDF reads by standard HL7 coordinates, so it is NOT tied to the
  synthetic sample data — but it only emits the segments/fields it explicitly reads.
- [scripts/generate-hl7-data.sh](scripts/generate-hl7-data.sh) — emits fictitious
  ADT^A01 messages, one Kafka record per line (CR-separated segments, LF-separated
  records). Edit the `PATIENTS` array to change/extend the sample data.
- [scripts/deploy-demo.sh](scripts/deploy-demo.sh) — end-to-end Confluent CLI deploy
  (env, Kafka cluster, compute pool, topics, produce, build, artifact upload,
  `CREATE FUNCTION`, transform statement). Supports `--teardown`. The cluster type is
  configurable via `CLUSTER_TYPE` (basic|standard|enterprise|dedicated; default
  enterprise; `dedicated` also uses `CLUSTER_CKU`). Idempotent: every `ensure_*` step
  reuses a resource pinned in config, else found by name, else creates it. Auth uses
  `CONFLUENT_CLOUD_API_KEY/SECRET` env vars (never `confluent login`).
- [demo.config.example](demo.config.example) — copy to `demo.config` (gitignored) and
  fill in. Supports reusing existing env/cluster/pool/artifact IDs and a cluster
  API key/secret.
- [README.md](README.md) — GitHub landing page; explains the two install paths
  (Option 1 manual via UI → INSTALL-UI.md; Option 2 scripted demo → DEMO.md).
- [DEMO.md](DEMO.md) — setup, run, verification, teardown semantics, and manual steps.
- [INSTALL-UI.md](INSTALL-UI.md) — manual install into an *existing* CC deployment via
  the Console UI (build JAR → upload artifact → CREATE FUNCTION → transform statement →
  verify), for users who don't want to run the deploy script.

## Build & test
- Build the UDF JAR: `mvn -DskipTests=false package` → `target/hl7-to-json-udf-1.0.0.jar`
- The `flink-table-common` dependency is `provided` (supplied by the CC Flink runtime),
  so it is intentionally not bundled into the shaded JAR.

## Gotchas
- HL7 segments must be carriage-return (`\r`) separated within a single Kafka record;
  the generator and UDF both rely on this. The UDF normalizes `\r\n`/`\n` to `\r`.
- PV1/PID field positions are pipe-position sensitive — when editing sample data,
  verify field offsets (the attending doctor is PV1-7, visit number PV1-19, admit
  datetime PV1-44) rather than eyeballing pipe counts.
- Schema-less topics are modeled by Flink as `(key BYTES, val BYTES)`. The transform
  decodes (`DECODE(val,'UTF-8')`), applies the UDF, and re-encodes (`ENCODE(...,'UTF-8')`)
  to match the two-column sink, passing `key` through. Adjust if topics carry a schema.
- Flink statement names must be lowercase alphanumeric + hyphens (no underscores); the
  script sanitizes labels and appends a timestamp. Statements are created with `--wait`.
- `--teardown` deletes only resources marked `CREATED_*` in `.demo-state`; reused/pinned
  resources are kept. `save_state` shell-quotes values (`%q`) so spaces round-trip.
- Confluent CLI flag names drift between versions; the deploy script parses
  `--output json` with `jq`. Re-check `confluent <cmd> --help` if a flag is rejected.
