# Installing the HL7 → JSON UDF manually via the Confluent Cloud UI

This guide is for people who already have a Confluent Cloud environment, Kafka
cluster, and Flink compute pool, and just want to **build the UDF and wire it up by
hand in the CC Console** — no scripts. For the fully automated path, use
[`scripts/deploy-demo.sh`](scripts/deploy-demo.sh) and [DEMO.md](DEMO.md) instead.

End-to-end, you will:
1. Build the UDF JAR
2. Upload it as a Flink artifact (Console)
3. Register it as a Flink `FUNCTION` (Flink workspace)
4. Run a Flink statement that transforms your source topic into JSON on a target topic
5. Verify the output

---

## Prerequisites

- **Java 11+** and **Maven** installed locally (to build the JAR).
- A Confluent Cloud account with permission to manage **Flink artifacts**,
  **functions**, and **statements**.
- An existing **environment**, **Kafka cluster**, and **Flink compute pool** in a
  region where Flink is available (e.g. GCP `us-east4`). Note the cloud + region —
  the artifact must be uploaded to the **same cloud/region** as your compute pool.
- A **source topic** that already contains (or will contain) HL7 v2 messages, one
  HL7 message per Kafka record (segments separated by `\r`).

> 📖 **Confluent docs:**
> [Compute Pools (concepts)](https://docs.confluent.io/cloud/current/flink/concepts/compute-pools.html) ·
> [Manage/create a compute pool](https://docs.confluent.io/cloud/current/flink/operate-and-deploy/create-compute-pool.html) ·
> [User-defined Functions overview](https://docs.confluent.io/cloud/current/flink/concepts/user-defined-functions.html)

---

## Step 1 — Build the UDF JAR

From the repository root:

```bash
mvn -DskipTests=false package
```

This produces a self-contained (shaded) JAR at:

```
target/hl7-to-json-udf-1.0.0.jar
```

Key facts you'll need later:

| Item | Value |
|------|-------|
| JAR file | `target/hl7-to-json-udf-1.0.0.jar` |
| UDF class (default — generic) | `com.confluent.hca.hl7.Hl7ToJsonFullFunction` |
| Suggested function name | `hl7_to_json_full` |
| Curated alternative (MSH/PID/NK1/PV1, v2.5) | `com.confluent.hca.hl7.Hl7ToJsonFunction` → `hl7_to_json` |

This guide uses the **generic** UDF (`hl7_to_json_full`) by default — it emits the whole
message and works for any HL7 v2.x version. See [src/README.md](src/README.md) to choose
between the two.

> The `flink-table-common` dependency is `provided` (the CC Flink runtime supplies it),
> so it is intentionally **not** bundled — this is expected.

> 📖 **Confluent docs:** [Create a User-Defined Function](https://docs.confluent.io/cloud/current/flink/how-to-guides/create-udf.html)
> — covers UDF packaging requirements (shaded JAR, supported Java versions).

---

## Step 2 — Upload the JAR as a Flink artifact (Console)

1. Log in to the **Confluent Cloud Console** → open your **environment**.
2. In the left nav, go to **Flink**, then open the **Artifacts** tab.
   (Alternatively: **Environment → Flink → Artifacts**.)
3. Make sure the **Cloud** and **Region** selector matches the cloud/region of your
   compute pool (e.g. GCP / `us-east4`).
4. Click **Upload artifact** (or **Add artifact**).
5. Fill in:
   - **Artifact name:** `hl7-to-json-udf`
   - **Cloud / Region:** same as your compute pool
   - **Environment:** your environment
   - **JAR file:** select `target/hl7-to-json-udf-1.0.0.jar`
6. Click **Upload**.
7. When it finishes, open the artifact and note its **Artifact ID** (e.g. `cfa-xxxxxx`)
   and **Version** (e.g. `ver-xxxxxx`). You'll reference these in the next step.

> 📖 **Confluent docs:**
> [Create a UDF → Upload artifact (Console)](https://docs.confluent.io/cloud/current/flink/how-to-guides/create-udf.html) ·
> CLI equivalent: [`confluent flink artifact create`](https://docs.confluent.io/confluent-cli/current/command-reference/flink/artifact/confluent_flink_artifact_create.html)

---

## Step 3 — Register the artifact as a Flink FUNCTION

1. In the Console, go to **Flink → Workspaces** (Flink SQL workspace / query editor).
2. At the top of the workspace, set the **catalog** and **database** context so it
   targets the right place:
   - **Catalog** = your **environment** (its name)
   - **Database** = your **Kafka cluster** (its name)
   - **Compute pool** = your compute pool
3. Run the `CREATE FUNCTION` DDL, substituting the artifact ID and version from Step 2:

   ```sql
   CREATE FUNCTION `hl7_to_json_full`
     AS 'com.confluent.hca.hl7.Hl7ToJsonFullFunction'
     USING JAR 'confluent-artifact://<ARTIFACT_ID>/<VERSION>';
   ```

   Example:
   ```sql
   CREATE FUNCTION `hl7_to_json_full`
     AS 'com.confluent.hca.hl7.Hl7ToJsonFullFunction'
     USING JAR 'confluent-artifact://cfa-abc123/ver-xyz789';
   ```

4. Confirm it registered:

   ```sql
   SHOW USER FUNCTIONS;   -- or: SHOW FUNCTIONS;
   ```

   You should see `hl7_to_json_full` in the list.

> **Two UDFs ship in the same JAR.** This guide uses `hl7_to_json_full` (generic: the
> entire message — all segments incl. `Z*`, repetitions as arrays, OBX flattened to
> key/value; any HL7 v2.x version). If you instead want the curated MSH/PID/NK1/PV1
> subset (HL7 v2.5 only), register that one against the **same** artifact:
> ```sql
> CREATE FUNCTION `hl7_to_json`
>   AS 'com.confluent.hca.hl7.Hl7ToJsonFunction'
>   USING JAR 'confluent-artifact://<ARTIFACT_ID>/<VERSION>';
> ```
> See [src/README.md](src/README.md) for the trade-offs.

> 📖 **Confluent docs:**
> [`CREATE FUNCTION` statement](https://docs.confluent.io/cloud/current/flink/reference/statements/create-function.html) ·
> [`SHOW` statements (e.g. `SHOW FUNCTIONS`)](https://docs.confluent.io/cloud/current/flink/reference/statements/show.html)

---

## Step 4 — Understand your topic schema (important)

Flink represents each Kafka topic as a table. **How the value column is shaped depends
on whether the topic has a registered schema:**

- **No schema (raw bytes):** the table looks like `(key BYTES, val BYTES)`. The HL7
  text lives in `val` as UTF-8 bytes.
- **String/JSON/Avro schema:** the value may be a `STRING` column or structured
  columns instead.

Check yours in the workspace:

```sql
DESCRIBE `<your-source-topic>`;
```

The transform SQL below assumes the common **schema-less** case `(key BYTES, val
BYTES)`. If your value is already a `STRING`, drop the `DECODE(...)`/`ENCODE(...)`
wrappers accordingly.

> 📖 **Confluent docs:**
> [Tables and Topics (how topics map to Flink tables)](https://docs.confluent.io/cloud/current/flink/concepts/dynamic-tables.html) ·
> [Serialization formats & data type mappings](https://docs.confluent.io/cloud/current/flink/reference/serialization.html)

---

## Step 5 — Run the transform statement (source → JSON → target)

You need a **target topic** to hold the JSON output. Either create it first
(**Topics → Add topic**, e.g. `patient-json`) or let Flink create it via the
`INSERT INTO` if your environment allows table auto-creation.

### Quick test (no writes) — sanity-check the UDF
Run this to see JSON for a few records before committing to a continuous job:

```sql
SELECT hl7_to_json_full(DECODE(`val`, 'UTF-8')) AS patient_json
FROM `<your-source-topic>`
LIMIT 5;
```

You should see one JSON document per HL7 record.

### Continuous transform — write JSON into the target topic
For a schema-less target topic `(key BYTES, val BYTES)`:

```sql
INSERT INTO `<your-target-topic>`
SELECT
  `key`,
  ENCODE(hl7_to_json_full(DECODE(`val`, 'UTF-8')), 'UTF-8')
FROM `<your-source-topic>`;
```

What each part does:
- `DECODE(val, 'UTF-8')` — source HL7 bytes → string for the UDF
- `hl7_to_json_full(...)` — HL7 string → JSON string (use `hl7_to_json` for the curated subset)
- `ENCODE(..., 'UTF-8')` — JSON string → bytes for the sink `val` column
- `key` — passed through unchanged (so the result matches the sink's two columns)

This statement runs **continuously**, processing new records as they arrive. It will
show as **RUNNING** in **Flink → Statements**.

> If you get *"Column types of query result and sink ... do not match"*, your topic
> column layout differs from `(key, val)` — run `DESCRIBE` on both topics and adjust
> the `SELECT` to match the sink's columns and types.

> 📖 **Confluent docs:**
> [SQL string functions (`DECODE` / `ENCODE`)](https://docs.confluent.io/cloud/current/flink/reference/functions/string-functions.html) ·
> [Deploy a Flink SQL statement](https://docs.confluent.io/cloud/current/flink/operate-and-deploy/deploy-flink-sql-statement.html) ·
> [SQL queries overview](https://docs.confluent.io/cloud/current/flink/reference/queries/overview.html)

---

## Step 6 — Verify end to end

**Option A — in the Flink workspace:** query the target topic
```sql
SELECT DECODE(`val`, 'UTF-8') AS json FROM `<your-target-topic>` LIMIT 10;
```

**Option B — Console topic viewer:** go to **Topics → `<your-target-topic>` →
Messages** and confirm JSON records are arriving.

A transformed record from `hl7_to_json_full` looks like (one object per segment, field
numbers as keys, arrays for repeats, flattened `OBX`; abridged):

```json
{
  "MSH": { "9": { "1": "ADT", "2": "A08" }, "12": "2.3" },
  "PID": {
    "3": [ { "1": "P0000000001", "5": "MRN" }, { "1": "P00000000010", "6": "MEDIPAC" } ],
    "5": { "1": "ANDERSON", "2": "JAMES", "3": "R" }, "8": "M", "10": "White"
  },
  "NK1": [ { "...": "..." }, { "...": "..." } ],
  "DG1": [ { "3": "K56.609", "4": "Unspecified intestinal obstruction" }, { "...": "..." } ],
  "IN1": { "...": "..." },
  "OBX": { "HP_SCH": "MEDICARE A", "EDDXSELECT": "NAUSEA OR VOMITING", "HASP_HH_INCM": "75000" }
}
```

(The curated `hl7_to_json` instead returns a flat object with friendly keys like
`patientId`, `familyName`, … for MSH/PID/NK1/PV1 only.)

> 📖 **Confluent docs:**
> [Monitor & manage Flink SQL statements](https://docs.confluent.io/cloud/current/flink/operate-and-deploy/monitor-statements.html)

---

## Notes & troubleshooting

- **Region mismatch:** the artifact, function, and statement must all be in the same
  cloud/region as the compute pool. If `CREATE FUNCTION` can't find the artifact,
  re-check the region selector.
- **Fields you don't see:** `hl7_to_json` (curated) extracts only a MSH/PID/NK1/PV1
  subset (first occurrence) and assumes HL7 v2.5. If fields are missing, or your data has
  OBX/DG1/AL1/IN1/Z-segments, or isn't v2.5, use **`hl7_to_json_full`** instead — it
  emits the whole message and is version-independent. See [src/README.md](src/README.md).
- **Bad records don't crash the job:** an unparseable HL7 message produces a JSON
  object with a `_parseError` field instead of failing the statement. To emit log
  output from the UDF itself, see
  [Log debug messages in a UDF](https://docs.confluent.io/cloud/current/flink/how-to-guides/enable-udf-logging.html).
- **Updating the UDF code:** artifact names are unique per cloud/region/environment.
  To deploy changed bytecode, upload a **new version** of the artifact (or a new
  artifact name) and re-run `CREATE FUNCTION` (drop the old one first with
  `DROP FUNCTION hl7_to_json_full;` if needed).
- **Input format:** the UDF expects pipe-delimited (ER7) HL7 v2, one message per
  Kafka record, with segments separated by carriage returns (`\r`).


---

## Disclaimer

The tools and scripts in this repository are samples based on personal experience. They are provided as-is, without any guarantee or warranty of any kind. Use them at your own risk.

These materials do not reflect the opinions, recommendations, or official positions of my employer, Confluent.
