# HL7 → JSON on Confluent Cloud Flink — Demo Guide

This demo ingests HL7 v2 patient messages on a Kafka topic, transforms them to JSON
with a Java UDF running in Confluent Cloud (CC) Flink, and writes the result to a
second Kafka topic — on a Kafka cluster on GCP (type configurable via `CLUSTER_TYPE`,
default `enterprise`).

```
[hl7-source topic]  --(CC Flink: hl7_to_json_full UDF)-->  [patient-json topic]
   raw HL7 v2 (ADT^A08)                                       full JSON records
```

By default the demo deploys and uses the **generic** UDF (`hl7_to_json_full`), which
emits the entire message (all segments incl. Z-segments, repetitions as arrays, and
flattened OBX) and handles any HL7 v2.x version. The sample data is **fictitious
`ADT^A08` v2.3** records modeled on the customer's samples. To use the curated
MSH/PID/NK1/PV1 UDF instead, set `FUNCTION_NAME`/`UDF_CLASS` in `demo.config` (see the
comments there).

## What gets built

| Artifact | File |
|----------|------|
| Generic UDF (full message → JSON) | [src/main/java/com/confluent/hca/hl7/Hl7ToJsonFullFunction.java](src/main/java/com/confluent/hca/hl7/Hl7ToJsonFullFunction.java) |
| Curated UDF (MSH/PID/NK1/PV1) | [src/main/java/com/confluent/hca/hl7/Hl7ToJsonFunction.java](src/main/java/com/confluent/hca/hl7/Hl7ToJsonFunction.java) |
| Maven build (shaded uber JAR) | [pom.xml](pom.xml) |
| Sample HL7 data generator (ADT^A08 v2.3) | [scripts/generate-hl7-data.sh](scripts/generate-hl7-data.sh) |
| End-to-end deploy script | [scripts/deploy-demo.sh](scripts/deploy-demo.sh) |
| Config template | [demo.config.example](demo.config.example) |

## Prerequisites

- **Confluent CLI** (`confluent`) — authenticated. The script does **not** run
  `confluent login` (that command is interactive). Instead, set a **Cloud API key**
  via `CONFLUENT_CLOUD_API_KEY` / `CONFLUENT_CLOUD_API_SECRET` in `demo.config` (the
  CLI uses them automatically), or have an existing `confluent login` session. This
  demo was written against the `v4`-era CLI; flag names occasionally change between
  versions, so if a command reports an unknown flag, check `confluent <cmd> --help`.
- **Java 11+** and **Maven** (the UDF must compile to Java 11 bytecode for CC Flink).
- **jq** — used to parse `--output json` responses in the deploy script.
- A Confluent Cloud account with rights to create environments, Kafka clusters
  (the `CLUSTER_TYPE` you choose — default `enterprise`), Flink compute pools, and
  Flink artifacts on **GCP**.

## Quick start (automated)

```bash
cp demo.config.example demo.config
# edit demo.config: set CONFLUENT_CLOUD_API_KEY/SECRET, REGION, and optionally
# ENV_ID / CLUSTER_ID / COMPUTE_POOL_ID to reuse existing resources.

./scripts/deploy-demo.sh
```

The script runs these stages and records every resource it creates in `.demo-state`
so they can be cleaned up later:

1. Verify prerequisites and authenticate
2. Create or reuse the **environment**
3. Create or reuse the **Kafka cluster** (GCP; type set by `CLUSTER_TYPE`, default
   `enterprise`), waiting until it is ready
4. Create or reuse the **Flink compute pool**
5. Create the **source** and **target** topics
6. Generate fictitious HL7 records and **produce** them to the source topic
7. **Build** the UDF JAR with Maven
8. **Upload** the JAR as a Flink artifact and run `CREATE FUNCTION`
9. Submit the **transform** Flink statement (source → UDF → target)

## Teardown — what gets deleted (and what is kept)

```bash
./scripts/deploy-demo.sh --teardown
```

Teardown deletes **only the resources this script actually created**, tracked via
`CREATED_*` markers written to `.demo-state` at creation time. Anything **reused or
pinned in `demo.config` is preserved** — so you can run the demo against an existing
environment/cluster without fear of teardown removing them.

Deletion runs in reverse-dependency order:

1. Flink **statements** it created (transform + `CREATE FUNCTION`) — these keep running
   and incur cost, so they're always removed.
2. The Flink **artifact** (UDF JAR), if it was uploaded by this run.
3. **Topics** it created (skipped for topics that already existed).
4. The **cluster API key** it created.
5. The **compute pool**, **cluster**, and **environment** — *only if this run created
   them* (i.e. they carry a `CREATED_*` marker).

For every infrastructure resource it intentionally leaves in place, teardown prints a
`kept ...` line.

### How to keep specific resources
- **Pin their IDs in `demo.config`** (`ENV_ID`, `CLUSTER_ID`, `COMPUTE_POOL_ID`). Pinned
  resources are treated as reused and are never deleted.
- **Reuse-by-name** also protects them: if the script finds an existing env/cluster/pool
  by name instead of creating it, teardown won't delete it.
- Only a fresh, script-*created* resource is eligible for deletion.

### Caveats
- `.demo-state` is rewritten on each deploy run, so `--teardown` acts on the **most
  recent** run's creations.
- Teardown does **not** issue `DROP FUNCTION`. If you keep the cluster, the
  `hl7_to_json_full` function definition lingers after its artifact is deleted — drop it
  manually with `DROP FUNCTION hl7_to_json_full;` in a Flink workspace if you want it gone.

## Verifying the results

Consume the target topic and confirm JSON records appear:

```bash
confluent kafka topic consume patient-json --from-beginning \
  --cluster <CLUSTER_ID> --environment <ENV_ID>
```

Expected — the generic UDF emits the full message: one object per segment (arrays for
repeats), field numbers as keys, and a flattened `OBX` object (abridged):

```json
{"MSH":{"9":{"1":"ADT","2":"A08"},"12":"2.3"},
 "PID":{"3":[{"1":"P0000000001","5":"MRN"},{"1":"P00000000010","6":"MEDIPAC"}],
        "5":{"1":"ANDERSON","2":"JAMES","3":"R"},"8":"M","10":"White"},
 "NK1":[{"...":"..."},{"...":"..."}],
 "DG1":[{"3":"K56.609","4":"Unspecified intestinal obstruction"}, {"...":"..."}],
 "IN1":{"...":"..."},
 "OBX":{"HP_SCH":"MEDICARE A","EDDXSELECT":"NAUSEA OR VOMITING","HASP_HH_INCM":"75000", "...":"..."}}
```

> Using the curated `hl7_to_json` instead yields a flat object with friendly keys
> (`patientId`, `familyName`, …) — but note it only reads MSH/PID/NK1/PV1 and requires
> HL7 v2.5 (it would return only MSH for the v2.3 sample data).

You can also inspect/run statements in the Flink shell:

```bash
confluent flink shell --compute-pool <POOL_ID> --environment <ENV_ID>
```
```sql
SHOW FUNCTIONS;
-- Schema-less topics are modeled as (key BYTES, val BYTES), so decode val first:
SELECT hl7_to_json_full(DECODE(`val`, 'UTF-8')) FROM `hl7-source` LIMIT 3;
```

## Manual / step-by-step (if you prefer not to use the script)

```bash
# 1. Build the UDF
mvn -DskipTests=false package        # -> target/hl7-to-json-udf-1.0.0.jar

# 2. Select environment + cluster
confluent environment use <ENV_ID>
confluent kafka cluster use <CLUSTER_ID>

# 3. Topics
confluent kafka topic create hl7-source
confluent kafka topic create patient-json

# 4. Produce sample HL7 (3 fictitious ADT^A08 v2.3 records)
./scripts/generate-hl7-data.sh | confluent kafka topic produce hl7-source

# 5. Upload the UDF artifact (note the returned artifact id + version)
confluent flink artifact create hl7-to-json-udf \
  --artifact-file target/hl7-to-json-udf-1.0.0.jar \
  --cloud gcp --region <REGION> --environment <ENV_ID>

# 6. In the Flink shell, register and run (generic UDF by default):
#   CREATE FUNCTION hl7_to_json_full
#     AS 'com.confluent.hca.hl7.Hl7ToJsonFullFunction'
#     USING JAR 'confluent-artifact://<ARTIFACT_ID>/<VERSION>';
#
#   INSERT INTO `patient-json`
#     SELECT `key`, ENCODE(hl7_to_json_full(DECODE(`val`, 'UTF-8')), 'UTF-8')
#     FROM `hl7-source`;
```

## Notes & caveats

- **Topic schema / column layout:** the demo topics have no registered schema, so CC
  Flink models them as `(key BYTES, val BYTES)`. The transform therefore decodes the
  source `val` bytes to a string (`DECODE(val,'UTF-8')`), applies the UDF, and encodes
  the JSON back to bytes (`ENCODE(...,'UTF-8')`) to match the sink's two columns,
  passing `key` through. If your topics carry a registered (Avro/JSON/Protobuf) schema,
  the columns differ — run `DESCRIBE \`hl7-source\`;` in the Flink shell and adjust the
  `SELECT` in `start_transform()` (or run it manually).
- **Data is fictitious.** The generator emits `ADT^A08` v2.3 records modeled on the
  customer's sample structure (PID with repeating IDs, NK1×2, PV1/PV2, a ~35-row OBX
  key/value block, AL1, DG1, GT1, IN1, Z-segments). It ships **3 patient templates** and
  produces `SAMPLE_COUNT` records, cycling the templates; identity fields (MRN, account,
  SSN) are derived from the record sequence so **every record is a distinct patient**.
  All names, MRNs, SSNs, and addresses are fake — never load real PHI.
- **UDF (default = generic):** `hl7_to_json_full` parses the HL7 ER7 wire format directly
  (version-independent) and emits the whole message, with OBX flattened to key/value.
  The curated `hl7_to_json` (HAPI/`Terser`, MSH/PID/NK1/PV1, HL7 v2.5) is also in the JAR
  — see [src/README.md](src/README.md). Both use HAPI **HL7 v2** (`ca.uhn.hapi`), not FHIR.
- **Error handling:** the generic UDF returns `{}` for non-HL7 input; the curated UDF
  returns a `{"_parseError": ...}` object — neither fails the Flink statement.
- **Cost:** clusters, Flink compute pools, and running statements incur charges while
  active — use `--teardown` when finished (see the Teardown section for exactly what it
  deletes vs. keeps).
```


---

## Disclaimer

The tools and scripts in this repository are samples based on personal experience. They are provided as-is, without any guarantee or warranty of any kind. Use them at your own risk.

These materials do not reflect the opinions, recommendations, or official positions of my employer, Confluent.
