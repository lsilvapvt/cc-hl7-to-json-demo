package com.confluent.hca.hl7;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class Hl7ToJsonFullFunctionTest {

    private final ObjectMapper mapper = new ObjectMapper();
    private Hl7ToJsonFullFunction fn;

    // ADT^A08 v2.3 with OBX key/value rows, repeating PID-3, two NK1s, DG1, IN1.
    private static final String ADT_A08 = String.join("\r",
        "MSH|^~\\&|PM_TRAN|FAC001|||20260623100001||ADT^A08|CTRL001|P|2.3",
        "EVN|A08|20260623100001",
        "PID|1||MRN001^^^FAC001^MRN~COMM001^^^FAC001^CMRN||DOE^JOHN^R||19600101|M||White|100 MAIN ST^^NASHVILLE^TN^37000",
        "NK1|1|DOE^JANE^W|Spouse|||||Emergency Contact",
        "NK1|2|DOE^JAKE^W|Child|||||Next of Kin",
        "PV1|1|Inpatient|ED^^^HOSP|Emergency",
        "DG1|1|ICD10-CM|K56.609|Unspecified intestinal obstruction||Admitting",
        "OBX|1|ST|HP_SCH||MEDICARE A",
        "OBX|2|CE|MED_NEC_IND||MN Passed",
        "OBX|14|NM|HASP_HH_INCM||75000",
        "IN1|1|55600001^BC FEP^^^BC FEP|610001|Blue Cross");

    @BeforeEach
    void setUp() {
        fn = new Hl7ToJsonFullFunction();
        fn.open(null);
    }

    @Test
    void nullInputReturnsNull() {
        assertNull(fn.eval(null));
    }

    @Test
    void emitsSegmentsBeyondTheCuratedSet() throws Exception {
        JsonNode json = mapper.readTree(fn.eval(ADT_A08));
        // Segments the curated UDF drops should now be present.
        assertTrue(json.has("DG1"), "DG1 (diagnosis) should be present");
        assertTrue(json.has("IN1"), "IN1 (insurance) should be present");
        assertTrue(json.has("EVN"), "EVN should be present");
    }

    @Test
    void flattensObxKeyValuePairs() throws Exception {
        JsonNode json = mapper.readTree(fn.eval(ADT_A08));
        JsonNode obx = json.get("OBX");
        assertEquals("MEDICARE A", obx.get("HP_SCH").asText());
        assertEquals("MN Passed", obx.get("MED_NEC_IND").asText());
        assertEquals("75000", obx.get("HASP_HH_INCM").asText());
    }

    @Test
    void repeatingSegmentsBecomeArrays() throws Exception {
        JsonNode json = mapper.readTree(fn.eval(ADT_A08));
        assertTrue(json.get("NK1").isArray(), "two NK1 segments -> array");
        assertEquals(2, json.get("NK1").size());
    }

    @Test
    void compositesExposeComponentsAndSimpleValuesCollapse() throws Exception {
        JsonNode json = mapper.readTree(fn.eval(ADT_A08));
        // PID-5 is a composite: family/given/middle exposed by component number.
        JsonNode pid = json.get("PID");
        assertEquals("DOE", pid.get("5").get("1").asText());
        assertEquals("JOHN", pid.get("5").get("2").asText());
        // PID-8 (sex) is a single value and should collapse to a plain string.
        assertEquals("M", pid.get("8").asText());
    }

    @Test
    void repeatingFieldBecomesArray() throws Exception {
        JsonNode json = mapper.readTree(fn.eval(ADT_A08));
        // PID-3 has two repetitions (MRN001 and COMM001) -> array.
        assertTrue(json.get("PID").get("3").isArray(), "repeating PID-3 -> array");
        assertEquals("MRN001", json.get("PID").get("3").get(0).get("1").asText());
        assertEquals("COMM001", json.get("PID").get("3").get(1).get("1").asText());
    }

    @Test
    void garbageInputYieldsEmptyJsonWithoutCrashing() throws Exception {
        // The direct ER7 parser is lenient: non-HL7 text produces an empty object
        // rather than failing the Flink statement.
        JsonNode json = mapper.readTree(fn.eval("not a valid hl7 message"));
        assertTrue(json.isObject());
        assertEquals(0, json.size());
    }
}
