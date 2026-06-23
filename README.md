# HL7 v2 → JSON on Confluent Cloud for Apache Flink

A sample Java **User Defined Function (UDF)** for **Confluent Cloud (CC) Flink** that
reads patient data in **HL7 v2** format from a Kafka topic, transforms it into
**JSON**, and writes the result to another Kafka topic.

```
┌────────────────┐      Confluent Cloud Flink       ┌────────────────┐
│  hl7-source    │   ┌──────────────────────────┐   │  patient-json  │
│  (raw HL7 v2)  ├──▶│  hl7_to_json(...) UDF    ├──▶│  (JSON)        │
└────────────────┘   │  HAPI parse → JSON       │   └────────────────┘
                     └──────────────────────────┘
```

The UDF is built with [HAPI HL7 v2](https://hapifhir.github.io/hapi-hl7v2/) and plain
Java (no heavyweight frameworks). It reads values by standard HL7 field coordinates, so
it works on real HL7 v2 messages — not just this repo's sample data. See
[src/README.md](src/README.md) for the UDF's design, field coverage, and limitations.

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
| [src/main/java/com/confluent/hca/hl7/Hl7ToJsonFunction.java](src/main/java/com/confluent/hca/hl7/Hl7ToJsonFunction.java) | The Flink `ScalarFunction` UDF (HAPI HL7 v2 → JSON) |
| [src/test/java/com/confluent/hca/hl7/Hl7ToJsonFunctionTest.java](src/test/java/com/confluent/hca/hl7/Hl7ToJsonFunctionTest.java) | JUnit 5 tests |
| [src/README.md](src/README.md) | UDF design, limitations, and how to extend to "ingest anything" |
| [pom.xml](pom.xml) | Maven build; produces a shaded uber JAR (Java 11) |
| [scripts/deploy-demo.sh](scripts/deploy-demo.sh) | End-to-end demo deploy via the Confluent CLI |
| [scripts/generate-hl7-data.sh](scripts/generate-hl7-data.sh) | Generates fictitious HL7 v2 sample messages |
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

- UDF class: `com.confluent.hca.hl7.Hl7ToJsonFunction`
- Suggested function name: `hl7_to_json`
- `flink-table-common` is `provided` (the CC Flink runtime supplies it), so it is not
  bundled into the JAR — this is expected.

---

## Notes

- **Fictitious data only.** The sample HL7 messages contain entirely fake patient
  information. Never load real PHI into the demo.
- **HAPI HL7 v2, not FHIR.** This uses the `ca.uhn.hapi` HL7 v2 library, not HAPI FHIR.
- **Field coverage.** The sample UDF extracts a curated MSH/PID/NK1/PV1 field set
  (first occurrence). It silently ignores other segments (OBX, DG1, AL1, IN1, Z-…).
  See [src/README.md](src/README.md) to extend it.

## Reference documentation

- [User-defined Functions in Confluent Cloud for Apache Flink](https://docs.confluent.io/cloud/current/flink/concepts/user-defined-functions.html)
- [HAPI — Java HL7 v2 library](https://hapifhir.github.io/hapi-hl7v2/)


---

## Disclaimer

The tools and scripts in this repository are samples based on personal experience. They are provided as-is, without any guarantee or warranty of any kind. Use them at your own risk.

These materials do not reflect the opinions, recommendations, or official positions of my employer, Confluent.
