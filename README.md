# HL7 v2 → JSON on Confluent Cloud for Apache Flink

A sample Java **User Defined Function (UDF)** for **Confluent Cloud (CC) Flink** that
reads patient data in **HL7 v2** format from a Kafka topic, transforms it into
**JSON**, and writes the result to another Kafka topic.

```
┌────────────────┐      Confluent Cloud Flink         ┌────────────────┐
│  hl7-source    │   ┌────────────────────────────┐   │  patient-json  │
│  (raw HL7 v2)  ├──▶│  hl7_to_json_full(...) UDF  ├──▶│  (JSON)        │
└────────────────┘   │  HL7 v2 → JSON             │   └────────────────┘
                     └────────────────────────────┘
```

Two UDFs ship in the JAR (plain Java, no heavyweight frameworks). The **default**,
`hl7_to_json_full`, parses the HL7 ER7 wire format directly and emits the **entire**
message — every segment (incl. `Z*`), repetitions as arrays, and `OBX` flattened to
key/value — for any HL7 v2.x version. The curated `hl7_to_json` reads a fixed
MSH/PID/NK1/PV1 subset by HL7 coordinates using [HAPI HL7 v2](https://hapifhir.github.io/hapi-hl7v2/).
Both work on real HL7 messages, not just this repo's sample data. See
[src/README.md](src/README.md) for design, field coverage, and trade-offs.

---

## Choose your path

This repo supports two ways to get the UDF running. Pick the one that matches your goal:

### Option 1 — Manual install into an existing deployment (Console UI)
**Use this if** you already have a Confluent Cloud environment, Kafka cluster, and Flink
compute pool, and you just want to add this UDF to it by hand using the CC Console.

You will build the JAR locally, upload it as a Flink artifact in the UI, register it as
a `FUNCTION`, and create the transform statement — all through the Console.

➡️ **Follow [INSTALL-UI.md](INSTALL-UI.md)**

### Option 2 — Full automated demo (scripted, end-to-end)
**Use this if** you want a complete, reproducible demo provisioned from scratch on GCP.
A single script uses the **Confluent CLI** to create the environment, a Kafka cluster
(type configurable, default Enterprise), a Flink compute pool, the source/target
topics, sample HL7 data, the UDF artifact, the function, and the transform statement —
then tells you how to verify. It can reuse existing resources and **tears down only
what it created** afterward (pinned/reused resources are preserved).

➡️ **Follow [DEMO.md](DEMO.md)**

| | Option 1 — Manual (UI) | Option 2 — Full demo (script) |
|---|---|---|
| Guide | [INSTALL-UI.md](INSTALL-UI.md) | [DEMO.md](DEMO.md) |
| Provisions CC resources for you | No (uses your existing ones) | Yes (env, cluster, pool, topics) |
| Generates sample HL7 data | No (bring your own) | Yes (fictitious patients) |
| Tooling | Maven + CC Console | Maven + Confluent CLI + `jq` |
| Best for | Adding the UDF to an existing pipeline | A clean, repeatable end-to-end demo |
| Teardown | Manual | `deploy-demo.sh --teardown` |

---

## What's in this repo

| Path | Description |
|------|-------------|
| [src/main/java/com/confluent/hca/hl7/Hl7ToJsonFunction.java](src/main/java/com/confluent/hca/hl7/Hl7ToJsonFunction.java) | **Curated** UDF `hl7_to_json` — flat, friendly MSH/PID/NK1/PV1 fields |
| [src/main/java/com/confluent/hca/hl7/Hl7ToJsonFullFunction.java](src/main/java/com/confluent/hca/hl7/Hl7ToJsonFullFunction.java) | **Generic** UDF `hl7_to_json_full` — full message, any version, OBX flattening |
| [src/test/java/com/confluent/hca/hl7/](src/test/java/com/confluent/hca/hl7/) | JUnit 5 tests for both UDFs |
| [src/README.md](src/README.md) | Design & field coverage of both UDFs |
| [pom.xml](pom.xml) | Maven build; produces a shaded uber JAR (Java 11) |
| [scripts/deploy-demo.sh](scripts/deploy-demo.sh) | End-to-end demo deploy via the Confluent CLI |
| [scripts/generate-hl7-data.sh](scripts/generate-hl7-data.sh) | Generates fictitious ADT^A08 v2.3 sample messages (distinct patients) |
| [demo.config.example](demo.config.example) | Config template for the demo script |
| [INSTALL-UI.md](INSTALL-UI.md) | **Option 1** — manual install via the CC Console |
| [DEMO.md](DEMO.md) | **Option 2** — full automated demo |

---

## Build the UDF

Both options start by building the self-contained JAR:

```bash
mvn -DskipTests=false package
# -> target/hl7-to-json-udf-1.0.0.jar
```

The single JAR contains both UDFs:
- Default (generic): class `com.confluent.hca.hl7.Hl7ToJsonFullFunction` → function `hl7_to_json_full`
- Curated: class `com.confluent.hca.hl7.Hl7ToJsonFunction` → function `hl7_to_json`
- `flink-table-common` is `provided` (the CC Flink runtime supplies it), so it is not
  bundled into the JAR — this is expected.

---

## Notes

- **Fictitious data only.** The generator emits synthetic `ADT^A08` v2.3 messages
  (distinct patient per record). All identifiers are fake — never load real PHI.
- **HAPI HL7 v2, not FHIR.** The curated UDF uses the `ca.uhn.hapi` HL7 v2 library (not
  HAPI FHIR); the generic UDF parses the ER7 wire format directly (no HAPI).
- **Two UDFs.** `hl7_to_json` (curated) emits a clean MSH/PID/NK1/PV1 subset;
  `hl7_to_json_full` (generic) emits the entire message — every segment (incl. `Z*`),
  repetitions as arrays, and OBX flattened to key/value. Both are in the same JAR. See
  [src/README.md](src/README.md) for coverage, trade-offs, and a version caveat for the
  curated one.

## Reference documentation

- [User-defined Functions in Confluent Cloud for Apache Flink](https://docs.confluent.io/cloud/current/flink/concepts/user-defined-functions.html)
- [HAPI — Java HL7 v2 library](https://hapifhir.github.io/hapi-hl7v2/)


---

## Disclaimer

The tools and scripts in this repository are samples based on personal experience. They are provided as-is, without any guarantee or warranty of any kind. Use them at your own risk.

These materials do not reflect the opinions, recommendations, or official positions of my employer, Confluent.
