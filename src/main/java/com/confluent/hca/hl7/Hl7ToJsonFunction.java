package com.confluent.hca.hl7;

import ca.uhn.hl7v2.DefaultHapiContext;
import ca.uhn.hl7v2.HapiContext;
import ca.uhn.hl7v2.model.Message;
import ca.uhn.hl7v2.parser.PipeParser;
import ca.uhn.hl7v2.util.Terser;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.flink.table.functions.ScalarFunction;

/**
 * Confluent Cloud Flink scalar UDF that parses an HL7 v2 message (pipe-delimited)
 * and returns a JSON document with the extracted patient fields.
 *
 * <p>Register in Confluent Cloud Flink with:
 * <pre>
 *   CREATE FUNCTION hl7_to_json
 *     AS 'com.confluent.hca.hl7.Hl7ToJsonFunction'
 *     USING JAR 'confluent-artifact://&lt;artifact-id&gt;/&lt;version&gt;';
 * </pre>
 *
 * <p>Uses HAPI's {@link Terser} so it works across HL7 v2 message structures
 * (ADT, ORU, ORM, ...) without binding to one event type. Missing segments and
 * fields are simply omitted from the output rather than causing a failure, so a
 * single malformed record never fails the whole Flink statement.
 */
public class Hl7ToJsonFunction extends ScalarFunction {

    private static final long serialVersionUID = 1L;

    // HAPI and Jackson objects are not serializable, so build them lazily inside
    // the Flink task via open() rather than holding them as serialized state.
    private transient HapiContext hapiContext;
    private transient PipeParser parser;
    private transient ObjectMapper mapper;

    @Override
    public void open(org.apache.flink.table.functions.FunctionContext context) {
        this.hapiContext = new DefaultHapiContext();
        // Be lenient: don't reject messages for minor structural deviations.
        this.hapiContext.getParserConfiguration().setValidating(false);
        this.parser = this.hapiContext.getPipeParser();
        this.mapper = new ObjectMapper();
    }

    /**
     * @param hl7Message raw HL7 v2 message (segments separated by CR, \r\n, or \n)
     * @return a JSON string with extracted fields, or {@code null} when input is null
     */
    public String eval(String hl7Message) {
        if (hl7Message == null) {
            return null;
        }
        if (parser == null) {
            // Defensive: allow direct/unit use without the Flink lifecycle.
            open(null);
        }

        // HAPI requires carriage-return segment delimiters.
        String normalized = hl7Message.replace("\r\n", "\r").replace("\n", "\r");

        ObjectNode root = mapper.createObjectNode();
        try {
            Message message = parser.parse(normalized);
            Terser t = new Terser(message);

            // --- Message header (MSH) ---
            put(root, "sendingApplication", get(t, "/MSH-3"));
            put(root, "sendingFacility", get(t, "/MSH-4"));
            put(root, "receivingApplication", get(t, "/MSH-5"));
            put(root, "receivingFacility", get(t, "/MSH-6"));
            put(root, "messageDateTime", get(t, "/MSH-7"));
            put(root, "messageType", get(t, "/MSH-9-1"));
            put(root, "triggerEvent", get(t, "/MSH-9-2"));
            put(root, "messageControlId", get(t, "/MSH-10"));
            put(root, "processingId", get(t, "/MSH-11"));
            put(root, "versionId", get(t, "/MSH-12"));

            // --- Patient identification (PID) ---
            put(root, "patientId", get(t, "/PID-3-1"));
            put(root, "patientIdAssigningAuthority", get(t, "/PID-3-4"));
            put(root, "patientIdType", get(t, "/PID-3-5"));
            put(root, "alternatePatientId", get(t, "/PID-2-1"));
            put(root, "familyName", get(t, "/PID-5-1"));
            put(root, "givenName", get(t, "/PID-5-2"));
            put(root, "middleName", get(t, "/PID-5-3"));
            put(root, "suffix", get(t, "/PID-5-4"));
            put(root, "prefix", get(t, "/PID-5-5"));
            put(root, "mothersMaidenName", get(t, "/PID-6-1"));
            put(root, "dateOfBirth", get(t, "/PID-7"));
            put(root, "administrativeSex", get(t, "/PID-8"));
            put(root, "race", get(t, "/PID-10-2"));
            put(root, "addressStreet", get(t, "/PID-11-1"));
            put(root, "addressOther", get(t, "/PID-11-2"));
            put(root, "addressCity", get(t, "/PID-11-3"));
            put(root, "addressState", get(t, "/PID-11-4"));
            put(root, "addressZip", get(t, "/PID-11-5"));
            put(root, "addressCountry", get(t, "/PID-11-6"));
            put(root, "county", get(t, "/PID-12"));
            put(root, "homePhone", get(t, "/PID-13-1"));
            put(root, "businessPhone", get(t, "/PID-14-1"));
            put(root, "primaryLanguage", get(t, "/PID-15-1"));
            put(root, "maritalStatus", get(t, "/PID-16-1"));
            put(root, "religion", get(t, "/PID-17-1"));
            put(root, "accountNumber", get(t, "/PID-18-1"));
            put(root, "ssn", get(t, "/PID-19"));
            put(root, "driversLicense", get(t, "/PID-20-1"));
            put(root, "ethnicGroup", get(t, "/PID-22-1"));
            put(root, "birthPlace", get(t, "/PID-23"));
            put(root, "multipleBirthIndicator", get(t, "/PID-24"));
            put(root, "deathDateTime", get(t, "/PID-29"));
            put(root, "deathIndicator", get(t, "/PID-30"));

            // --- Next of kin (NK1) ---
            put(root, "nextOfKinName", join(get(t, "/NK1-2-2"), get(t, "/NK1-2-1")));
            put(root, "nextOfKinRelationship", get(t, "/NK1-3-2"));
            put(root, "nextOfKinPhone", get(t, "/NK1-5-1"));

            // --- Patient visit (PV1) ---
            put(root, "patientClass", get(t, "/PV1-2"));
            put(root, "assignedPatientLocation", get(t, "/PV1-3-1"));
            put(root, "room", get(t, "/PV1-3-2"));
            put(root, "bed", get(t, "/PV1-3-3"));
            put(root, "admissionType", get(t, "/PV1-4"));
            put(root, "attendingDoctorId", get(t, "/PV1-7-1"));
            put(root, "attendingDoctorFamilyName", get(t, "/PV1-7-2"));
            put(root, "attendingDoctorGivenName", get(t, "/PV1-7-3"));
            put(root, "referringDoctorId", get(t, "/PV1-8-1"));
            put(root, "hospitalService", get(t, "/PV1-10"));
            put(root, "admitSource", get(t, "/PV1-14"));
            put(root, "patientType", get(t, "/PV1-18"));
            put(root, "visitNumber", get(t, "/PV1-19-1"));
            put(root, "dischargeDisposition", get(t, "/PV1-36"));
            put(root, "admitDateTime", get(t, "/PV1-44"));
            put(root, "dischargeDateTime", get(t, "/PV1-45"));

            return mapper.writeValueAsString(root);
        } catch (Exception e) {
            // Emit a structured error rather than failing the Flink statement.
            ObjectNode error = mapper.createObjectNode();
            error.put("_parseError", e.getMessage() == null ? e.toString() : e.getMessage());
            error.put("_raw", hl7Message);
            return error.toString();
        }
    }

    /** Reads a Terser path, returning {@code null} for missing/blank values. */
    private static String get(Terser terser, String path) {
        try {
            String value = terser.get(path);
            if (value == null) {
                return null;
            }
            value = value.trim();
            return value.isEmpty() ? null : value;
        } catch (Exception e) {
            return null;
        }
    }

    /** Adds a field only when the value is non-null. */
    private static void put(ObjectNode node, String field, String value) {
        if (value != null) {
            node.put(field, value);
        }
    }

    /** Joins given + family style parts, skipping null pieces. */
    private static String join(String a, String b) {
        if (a == null) {
            return b;
        }
        if (b == null) {
            return a;
        }
        return (a + " " + b).trim();
    }
}
