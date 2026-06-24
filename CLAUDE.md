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
  — **curated** UDF (`hl7_to_json`). HAPI `Terser`, flat friendly-named JSON for a fixed
  MSH/PID/NK1/PV1 set. Note: relies on HAPI's typed model, so it needs the
  `hapi-structures-v2x` jar for the message's `MSH-12` version; only v2.5 is bundled, so
  e.g. a v2.3 message yields only MSH.
- [src/main/java/com/confluent/hca/hl7/Hl7ToJsonFullFunction.java](src/main/java/com/confluent/hca/hl7/Hl7ToJsonFullFunction.java)
  — **generic "ingest anything"** UDF (`hl7_to_json_full`). Parses the HL7 ER7 wire
  format directly (no HAPI), version-independent; emits every segment/field/repetition,
  arrays for repeats, and flattens OBX (OBX-3 code → OBX-5 value).
- [src/test/java/com/confluent/hca/hl7/](src/test/java/com/confluent/hca/hl7/)
  — JUnit 5 tests for both UDFs.
- [src/README.md](src/README.md) — design/coverage of **both** UDFs (curated vs generic),
  the curated UDF's version-structure caveat, and the generic UDF's output shape + OBX
  flattening.
- [samples/](samples/) — customer-provided artifacts: `adt_sample_messages.rtf` (original;
  contains connector config internals — NOT for commit) and `adt_sample_messages.hl7`
  (extracted, clean, CR-delimited, 3 ADT^A08 v2.3 messages for producing/testing).
- [scripts/generate-hl7-data.sh](scripts/generate-hl7-data.sh) — emits fictitious
  **ADT^A08 v2.3** messages modeled on the customer's samples (PID w/ repeating IDs,
  Z-segments, NK1×2, PV1/PV2, ~35-row OBX key/value block, AL1, DG1, GT1, IN1, etc.),
  one Kafka record per line (CR-separated segments, LF-separated records). 3 patient
  templates (`PATIENTS` array); identity fields (MRN/account/SSN) are derived from the
  record sequence so every record is a **distinct** patient even when `SAMPLE_COUNT`
  exceeds the template count.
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
- The default `hl7_to_json_full` UDF parses the ER7 wire format directly, so it is
  position- and version-independent (no fixed coordinate assumptions). The curated
  `hl7_to_json` UDF instead reads fixed coordinates via HAPI `Terser` AND needs the
  `hapi-structures-v2x` jar for the message's `MSH-12` version — only v2.5 is bundled,
  so it returns only MSH for the v2.3 sample data. Default deploy uses the full UDF.
- Schema-less topics are modeled by Flink as `(key BYTES, val BYTES)`. The transform
  decodes (`DECODE(val,'UTF-8')`), applies the UDF, and re-encodes (`ENCODE(...,'UTF-8')`)
  to match the two-column sink, passing `key` through. Adjust if topics carry a schema.
- Flink statement names must be lowercase alphanumeric + hyphens (no underscores); the
  script sanitizes labels and appends a timestamp. Statements are created with `--wait`.
- `--teardown` deletes only resources marked `CREATED_*` in `.demo-state`; reused/pinned
  resources are kept. `save_state` shell-quotes values (`%q`) so spaces round-trip.
- Confluent CLI flag names drift between versions; the deploy script parses
  `--output json` with `jq`. Re-check `confluent <cmd> --help` if a flag is rejected.
