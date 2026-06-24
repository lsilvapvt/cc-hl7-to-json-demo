# HL7 → JSON UDFs — design and field coverage

This folder contains **two** Flink scalar UDFs, both packaged in the same shaded JAR.
Pick the one that matches your goal:

| UDF | Class / function name | Output | Use when |
|-----|----------------------|--------|----------|
| **Curated** | [`Hl7ToJsonFunction`](main/java/com/confluent/hca/hl7/Hl7ToJsonFunction.java) → `hl7_to_json` | Flat JSON, friendly keys, a fixed MSH/PID/NK1/PV1 field set | You want a clean, predictable schema for a known message shape |
| **Generic** | [`Hl7ToJsonFullFunction`](main/java/com/confluent/hca/hl7/Hl7ToJsonFullFunction.java) → `hl7_to_json_full` | Full, lossless JSON of every segment/field/repetition + OBX flattening | "Ingest anything" — you need all segments (OBX, DG1, IN1, AL1, GT1, Z-segments, …) and any HL7 v2.x version |

Tests: [curated](test/java/com/confluent/hca/hl7/Hl7ToJsonFunctionTest.java) ·
[generic](test/java/com/confluent/hca/hl7/Hl7ToJsonFullFunctionTest.java).

---

## 1. Curated UDF — `hl7_to_json`

Parses with HAPI's `PipeParser` and reads values by **standard HL7 field coordinates**
via a `Terser` (e.g. `/PID-5-1`, `/MSH-9-1`), emitting a flat JSON object with friendly
keys (`patientId`, `familyName`, `dateOfBirth`, …). Because it reads by coordinates, it
is **not tied to this repo's synthetic data** — but it only emits the fields it
explicitly reads.

**Limitations (intentional, to keep a tidy demo schema):**
1. **Fixed field whitelist** — only **MSH, PID, NK1, PV1**. It ignores `OBX`, `OBR`,
   `DG1`, `AL1`, `ORC`, `IN1`/`IN2`/`GT1`, and `Z*` segments.
2. **First occurrence only** — repeated `PID-3`, multiple `NK1`/`OBX` are not captured.
3. **ER7 (pipe-delimited) only** — XML-encoded HL7 v2 / FHIR fall into `_parseError`.
4. **Flat, all-string output** — no nesting, arrays, or typed values.
5. **Coordinate fragility** — e.g. it reads race from `PID-10-2`; a message that puts
   race in `PID-10-1` yields an empty `race`.

> ⚠️ **Version/structure caveat.** The curated UDF relies on HAPI's typed object model,
> which needs the **structure jar for the message's declared version** (`MSH-12`). This
> JAR bundles only `hapi-structures-v25`. A message declaring a different version (e.g.
> **v2.3**) parses into a `GenericMessage` that retains **only MSH** — so the curated UDF
> would emit just the MSH fields for it. To support other versions, add the matching
> `hapi-structures-v2x` dependency to [pom.xml](../pom.xml) (e.g. `hapi-structures-v23`).
> The **generic UDF below does not have this limitation** — it parses the wire format
> directly and is version-independent.

---

## 2. Generic UDF — `hl7_to_json_full` ("ingest anything")

Serializes the **entire** message: every segment (including `Z*`), field, component,
subcomponent, and repetition — no whitelist.

**Why a hand-written ER7 parser instead of HAPI's object model?** HAPI needs a
version-specific structure jar to model a message; without it, it drops everything but
MSH (see the caveat above). This UDF instead parses the HL7 **ER7 wire format directly**,
using the delimiters declared in `MSH-1`/`MSH-2`, so it works for **any HL7 v2.x
version** without bundling per-version jars.

### Output shape
- **Top level:** one entry per segment name. A segment that occurs once is an object; a
  repeated segment is an **array** of objects.
- **Within a segment:** keys are HL7 **field numbers** (as strings); a repeated field is
  an array.
- **Within a field:** a simple value is a string; components/subcomponents become an
  object keyed by position — except the common "only position 1 set" case **collapses to
  a plain string**.
- **Empty** fields/components/segments are omitted.
- **OBX flattening:** `OBX` rows are collapsed into a single `"OBX"` object keyed by the
  OBX-3 code → OBX-5 value (duplicate codes become an array). This matches the common
  pattern of using OBX as a key/value extension carrier.

### Example (abridged, from a real `ADT^A08` v2.3 message)
```json
{
  "MSH": { "9": { "1": "ADT", "2": "A08" }, "12": "2.3" },
  "PID": {
    "3": [
      { "1": "P0000000001", "4": "FAC001 MRN", "5": "MRN" },
      { "1": "P00000000010", "4": "FAC001 Community MRN", "5": "Community Medical Record Number", "6": "MEDIPAC" }
    ],
    "5": { "1": "REDACTED-LAST-1", "2": "REDACTED-FIRST-1", "3": "R" },
    "8": "M", "10": "White"
  },
  "NK1": [ { "...": "..." }, { "...": "..." } ],
  "DG1": { "3": "K56.609", "4": "Unspecified intestinal obstruction" },
  "IN1": { "...": "..." },
  "OBX": { "HP_SCH": "MEDICARE  A", "MED_NEC_IND": "MN Passed", "HASP_HH_INCM": "75000" }
}
```

Validated against the customer's three `ADT^A08` v2.3 messages in
[../samples/adt_sample_messages.hl7](../samples/adt_sample_messages.hl7): all segments
captured (incl. `ZPI/ZEI/ZAL/ZGI/ZVI`), `PID-3` repetitions as arrays, and ~72 flattened
OBX key/value pairs per message.

### Trade-offs
- **Numeric field keys** are lossless and schema-agnostic, but less readable than the
  curated UDF's named keys. For human-readable keys you'd map per the HL7 data dictionary
  (a large maintenance surface).
- Lenient: non-HL7 text yields `{}` rather than failing the statement.

---

## Registering both in Confluent Cloud Flink

They live in the same artifact JAR; register each with its class:

```sql
CREATE FUNCTION hl7_to_json
  AS 'com.confluent.hca.hl7.Hl7ToJsonFunction'
  USING JAR 'confluent-artifact://<ARTIFACT_ID>/<VERSION>';

CREATE FUNCTION hl7_to_json_full
  AS 'com.confluent.hca.hl7.Hl7ToJsonFullFunction'
  USING JAR 'confluent-artifact://<ARTIFACT_ID>/<VERSION>';
```

Then in a transform, swap the function name (schema-less topics shown):
```sql
INSERT INTO `patient-json`
SELECT `key`, ENCODE(hl7_to_json_full(DECODE(`val`, 'UTF-8')), 'UTF-8')
FROM `hl7-source`;
```

---

## Further extensions (not implemented)
- **XML-encoded HL7 v2 / FHIR:** detect a leading `<` and dispatch to HAPI's `XMLParser`
  (HL7 v2 XML) or HAPI FHIR (a different library) — out of scope for these UDFs.
- **Typed output:** emit a Flink `ROW`/structured type instead of a JSON string if
  downstream consumers want columns (requires declaring the UDF result type).
- **Friendly keys for the generic UDF:** layer an HL7 data-dictionary mapping over the
  numeric field positions.
