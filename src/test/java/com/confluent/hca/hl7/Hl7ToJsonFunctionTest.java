package com.confluent.hca.hl7;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class Hl7ToJsonFunctionTest {

    private final ObjectMapper mapper = new ObjectMapper();
    private Hl7ToJsonFunction fn;

    private static final String ADT_A01 = String.join("\r",
        "MSH|^~\\&|EPIC|HCA-RIVERSIDE|RECEIVER|HCA-CENTRAL|20260623120000||ADT^A01|MSG00001|P|2.5",
        "PID|1||MRN123456^^^HCA^MR||DOE^JOHN^Q^^MR||19850312|M||2106-3|123 MAIN ST^^NASHVILLE^TN^37203^USA||(615)555-1234|(615)555-9876|EN|M|CHR|ACCT0001|123-45-6789",
        "NK1|1|DOE^JANE|SPO||(615)555-4321",
        "PV1|1|I|ICU^101^A||||1234^SMITH^ROBERT|||SUR|||||||||V0001|||||||||||||||||||||||||20260623120500");

    @BeforeEach
    void setUp() {
        fn = new Hl7ToJsonFunction();
        fn.open(null);
    }

    @Test
    void nullInputReturnsNull() {
        assertNull(fn.eval(null));
    }

    @Test
    void extractsPatientFields() throws Exception {
        JsonNode json = mapper.readTree(fn.eval(ADT_A01));

        assertEquals("EPIC", json.get("sendingApplication").asText());
        assertEquals("ADT", json.get("messageType").asText());
        assertEquals("A01", json.get("triggerEvent").asText());
        assertEquals("MRN123456", json.get("patientId").asText());
        assertEquals("DOE", json.get("familyName").asText());
        assertEquals("JOHN", json.get("givenName").asText());
        assertEquals("19850312", json.get("dateOfBirth").asText());
        assertEquals("M", json.get("administrativeSex").asText());
        assertEquals("NASHVILLE", json.get("addressCity").asText());
        assertEquals("TN", json.get("addressState").asText());
        assertEquals("123-45-6789", json.get("ssn").asText());
        assertEquals("I", json.get("patientClass").asText());
        assertEquals("ICU", json.get("assignedPatientLocation").asText());
        assertEquals("SMITH", json.get("attendingDoctorFamilyName").asText());
        assertEquals("V0001", json.get("visitNumber").asText());
    }

    @Test
    void blankFieldsAreOmitted() throws Exception {
        JsonNode json = mapper.readTree(fn.eval(ADT_A01));
        // PID-30 (death indicator) was not supplied, so it must not appear.
        assertFalse(json.has("deathIndicator"));
    }

    @Test
    void malformedMessageReturnsStructuredError() throws Exception {
        JsonNode json = mapper.readTree(fn.eval("not a valid hl7 message"));
        assertTrue(json.has("_parseError"));
    }
}
