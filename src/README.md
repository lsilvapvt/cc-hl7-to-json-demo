# HL7 → JSON UDF — design, limitations, and extending to "ingest anything"

This folder contains the sample Flink UDF
[`Hl7ToJsonFunction`](main/java/com/confluent/hca/hl7/Hl7ToJsonFunction.java) and its
[tests](test/java/com/confluent/hca/hl7/Hl7ToJsonFunctionTest.java). This document
explains what the sample does, the deliberate limitations of its approach, and what
you would change to handle arbitrary HL7 v2 messages.

## What the sample UDF does

It parses an HL7 v2 (pipe-delimited / ER7) message with HAPI's `PipeParser` and reads
values by **standard HL7 field coordinates** using a `Terser` (e.g. `/PID-5-1`,
`/MSH-9-1`). It emits a flat JSON object containing a curated set of
patient/visit fields.

Because it reads by standard coordinates rather than matching literal text, it is
**not tied to this repo's synthetic sample data**. Any conformant HL7 v2 message that
contains the relevant segments will populate the same fields. Key properties:

- Works across message **types** (ADT, ORU, ORM, …) for the segments it reads.
- Lenient parsing (`setValidating(false)`); version auto-detected from `MSH-12`.
- Missing fields/segments are omitted; an unparseable message yields a
  `{"_parseError": "...", "_raw": "..."}` object instead of failing the Flink statement.

## Limitations (by design, to keep the demo simple)

1. **Fixed field whitelist.** Only a curated set of fields from **MSH, PID, NK1, PV1**
   is extracted. Every other segment is silently ignored, including:
   - `OBX` / `OBR` — observations / lab results
   - `DG1` — diagnoses
   - `AL1` — allergies
   - `ORC` — common orders
   - `IN1` / `IN2` / `GT1` — insurance / guarantor
   - `Z*` — site-specific custom segments

   So "extract all the fields" really means "extract a patient/visit subset."

2. **First occurrence only.** `Terser.get("/NK1-...")`, `/PID-3`, etc. return the
   *first* repetition. Multiple next-of-kin, repeated patient identifiers (`PID-3` can
   repeat), or multiple `OBX` rows are not captured.

3. **ER7 (pipe-delimited) encoding only.** XML-encoded HL7 v2 and HL7 FHIR are not
   handled and would fall into `_parseError`.

4. **Flat, all-string output.** No nested objects, no arrays for repetitions, no typed
   values (numbers/dates/booleans stay strings).

5. **Single bundled version structures.** Only `hapi-structures-v25` is on the
   classpath. Coordinate-based extraction still works for other declared versions
   (HAPI falls back to a generic parse), but you don't get version-specific typing.

## Extending to an "ingest anything" scenario

The goal: faithfully serialize *any* HL7 v2 message — every segment, field, component,
and repetition — without a predefined whitelist.

### 1. Walk the parsed structure instead of a fixed coordinate list
Rather than a hard-coded list of `Terser` paths, traverse the message generically:

- Use `message.getNames()` to enumerate the top-level structures (segments and groups),
  recursing into groups.
- For each `Segment`, iterate `segment.numFields()`; for each field iterate its
  repetitions (`segment.getField(i)` returns `Type[]`); for each repetition iterate
  components/subcomponents via `Composite`/`Primitive`.
- Build **nested JSON** where repeating segments/fields become **arrays**.

HAPI APIs that help: `ca.uhn.hl7v2.model.Group`, `Segment`, `Type`, `Composite`,
`Primitive`, and `ca.uhn.hl7v2.util.Terser.getPrimitive(...)`. `EncodingCharacters`
(from `MSH`) tells you the component/subcomponent separators if you parse manually.

A robust pattern is to parse with the `GenericParser`/`PipeParser`, then recurse the
`Message` tree emitting `{ segmentName: [ { "1": ..., "2": [...] }, ... ] }`.

### 2. Preserve repetitions and unknown/Z segments
Generic traversal naturally captures `Z*` segments and repeats. Decide on a shape, e.g.:

```json
{
  "MSH": { "9": { "1": "ORU", "2": "R01" }, "12": "2.5" },
  "PID": [ { "3": [ { "1": "MRN1" }, { "1": "MRN2" } ], "5": { "1": "DOE", "2": "JOHN" } } ],
  "OBX": [ { "3": { "1": "GLU" }, "5": "95" }, { "3": { "1": "NA" }, "5": "140" } ]
}
```

Numeric keys keep it lossless and schema-agnostic. If you prefer human-readable keys,
map them per HL7 data dictionary (a much larger maintenance surface).

### 3. Handle multiple versions / encodings
- Add the relevant `hapi-structures-v2x` dependencies (v2.3, v2.4, v2.6, v2.7, …) if you
  want version-specific structures; otherwise rely on generic parsing.
- For XML-encoded HL7 v2, use HAPI's `XMLParser`; detect encoding (leading `<`) and
  dispatch. For FHIR, that's a different library entirely (HAPI FHIR), not this UDF.

### 4. Keep it production-safe in Flink
- Continue returning a structured `_parseError` (never throw) so one bad record can't
  fail the statement.
- Build HAPI/Jackson objects in `open()` (already done) — they aren't serializable.
- Consider emitting a typed Flink `ROW`/structured type instead of a JSON string if
  downstream consumers want columns; that requires declaring the UDF's result type.

### 5. Packaging
- Keep `flink-table-common` as `provided`; bundle HAPI + structure jars + Jackson via
  the shade plugin (as the sample's [pom.xml](../pom.xml) already does).
- Adding more `hapi-structures-v2x` jars increases the artifact size — only include the
  versions you actually need.

### Suggested rollout
Add the generic implementation as a **second UDF** (e.g. `hl7_to_json_full` /
`Hl7ToJsonFullFunction`) and keep the curated `hl7_to_json` for the clean demo schema.
That lets you choose per Flink statement: a tidy fixed schema vs. lossless "ingest
anything."
