package com.confluent.hca.hl7;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.flink.table.functions.ScalarFunction;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Generic "ingest anything" Confluent Cloud Flink scalar UDF for HL7 v2.
 *
 * <p>Unlike {@link Hl7ToJsonFunction} (a curated MSH/PID/NK1/PV1 field set), this
 * function emits <em>every</em> populated segment, field, component, subcomponent, and
 * repetition as JSON — diagnoses (DG1), insurance (IN1/IN2/IN3), allergies (AL1),
 * guarantor (GT1), and site-specific Z-segments included.
 *
 * <p><b>Why a hand-written ER7 parser instead of HAPI's object model?</b> HAPI needs a
 * version-specific structure jar (e.g. {@code hapi-structures-v23}) to model a message;
 * when that jar isn't present, it falls back to a {@code GenericMessage} that retains
 * only MSH and silently drops the rest. Parsing the HL7 "ER7" wire format directly
 * (delimiters declared in MSH-1/MSH-2) is version-independent and lossless, so this UDF
 * works for any HL7 v2.x message without bundling per-version jars.
 *
 * <p><b>OBX flattening.</b> Many systems use {@code OBX} as a key/value extension
 * (OBX-3 = local code, OBX-5 = value). Those are flattened into a single {@code "OBX"}
 * object keyed by the OBX-3 code, e.g. {@code "OBX": {"HP_SCH":"MEDICARE A", ...}}.
 * Repeated codes become an array of values.
 *
 * <p><b>Output shape.</b>
 * <ul>
 *   <li>Top level: one entry per segment name; a segment occurring once is an object,
 *       a repeated segment is an array of objects.</li>
 *   <li>Within a segment: keys are HL7 field numbers; a repeated field is an array.</li>
 *   <li>Within a field: a simple value is a string; components/subcomponents become an
 *       object keyed by position, except the common "only position 1 set" case collapses
 *       to a plain string.</li>
 *   <li>Empty fields/components/segments are omitted.</li>
 * </ul>
 *
 * <p>Register in Confluent Cloud Flink with:
 * <pre>
 *   CREATE FUNCTION hl7_to_json_full
 *     AS 'com.confluent.hca.hl7.Hl7ToJsonFullFunction'
 *     USING JAR 'confluent-artifact://&lt;artifact-id&gt;/&lt;version&gt;';
 * </pre>
 */
public class Hl7ToJsonFullFunction extends ScalarFunction {

    private static final long serialVersionUID = 1L;

    private transient ObjectMapper mapper;

    @Override
    public void open(org.apache.flink.table.functions.FunctionContext context) {
        this.mapper = new ObjectMapper();
    }

    /** Per-message delimiter set, read from MSH-1 / MSH-2. */
    private static final class Delims {
        char field = '|';
        char component = '^';
        char repetition = '~';
        char escape = '\\';
        char subcomponent = '&';
    }

    /**
     * @param hl7Message raw HL7 v2 message (segments separated by CR, \r\n, or \n)
     * @return a JSON string with the full message, or {@code null} when input is null
     */
    public String eval(String hl7Message) {
        if (hl7Message == null) {
            return null;
        }
        if (mapper == null) {
            open(null);
        }
        try {
            String normalized = hl7Message.replace("\r\n", "\r").replace("\n", "\r");
            String[] segments = splitChar(normalized, '\r');

            Delims d = readDelims(segments);

            Map<String, List<JsonNode>> grouped = new LinkedHashMap<>();
            ObjectNode obx = mapper.createObjectNode();

            for (String segment : segments) {
                if (segment == null || segment.isEmpty()) {
                    continue;
                }
                String[] tokens = splitChar(segment, d.field);
                String name = tokens[0];
                if (name.isEmpty()) {
                    continue;
                }
                if ("OBX".equals(name)) {
                    flattenObx(tokens, d, obx);
                    continue;
                }
                ObjectNode segJson = segmentToJson(name, tokens, d);
                if (segJson.size() > 0) {
                    grouped.computeIfAbsent(name, k -> new ArrayList<>()).add(segJson);
                }
            }

            ObjectNode root = mapper.createObjectNode();
            for (Map.Entry<String, List<JsonNode>> e : grouped.entrySet()) {
                List<JsonNode> occ = e.getValue();
                if (occ.size() == 1) {
                    root.set(e.getKey(), occ.get(0));
                } else {
                    ArrayNode arr = mapper.createArrayNode();
                    occ.forEach(arr::add);
                    root.set(e.getKey(), arr);
                }
            }
            if (obx.size() > 0) {
                root.set("OBX", obx);
            }

            return mapper.writeValueAsString(root);
        } catch (Exception e) {
            ObjectNode error = mapper.createObjectNode();
            error.put("_parseError", e.getMessage() == null ? e.toString() : e.getMessage());
            error.put("_raw", hl7Message);
            return error.toString();
        }
    }

    /** Read delimiters from the MSH segment; fall back to HL7 defaults. */
    private Delims readDelims(String[] segments) {
        Delims d = new Delims();
        for (String seg : segments) {
            if (seg != null && seg.startsWith("MSH") && seg.length() >= 4) {
                d.field = seg.charAt(3);
                // MSH-2 (encoding characters) is everything up to the next field delimiter.
                int end = seg.indexOf(d.field, 4);
                String enc = (end < 0) ? seg.substring(4) : seg.substring(4, end);
                if (enc.length() >= 1) d.component = enc.charAt(0);
                if (enc.length() >= 2) d.repetition = enc.charAt(1);
                if (enc.length() >= 3) d.escape = enc.charAt(2);
                if (enc.length() >= 4) d.subcomponent = enc.charAt(3);
                break;
            }
        }
        return d;
    }

    /** Build {fieldNumber -> value} for a segment, honoring MSH's special numbering. */
    private ObjectNode segmentToJson(String name, String[] tokens, Delims d) {
        ObjectNode obj = mapper.createObjectNode();
        boolean isMsh = "MSH".equals(name);
        if (isMsh) {
            // MSH-1 = field separator, MSH-2 = encoding chars (both literal), then
            // MSH-k = tokens[k-1] for k >= 2.
            obj.put("1", String.valueOf(d.field));
            for (int k = 2; k <= tokens.length; k++) {
                String raw = tokens[k - 1];
                JsonNode v = (k == 2) ? literal(raw) : fieldToJson(raw, d);
                if (v != null && !v.isNull()) {
                    obj.set(String.valueOf(k), v);
                }
            }
        } else {
            for (int i = 1; i < tokens.length; i++) {
                JsonNode v = fieldToJson(tokens[i], d);
                if (v != null && !v.isNull()) {
                    obj.set(String.valueOf(i), v);
                }
            }
        }
        return obj;
    }

    /** A field is its repetitions: single value, or an array when repeated. */
    private JsonNode fieldToJson(String raw, Delims d) {
        if (raw == null || raw.isEmpty()) {
            return null;
        }
        String[] reps = splitChar(raw, d.repetition);
        ArrayNode arr = mapper.createArrayNode();
        for (String rep : reps) {
            JsonNode v = componentsToJson(rep, d);
            if (v != null && !v.isNull()) {
                arr.add(v);
            }
        }
        if (arr.isEmpty()) {
            return null;
        }
        return arr.size() == 1 ? arr.get(0) : arr;
    }

    /** Components of one repetition: object keyed by component number, or a plain value. */
    private JsonNode componentsToJson(String rep, Delims d) {
        String[] comps = splitChar(rep, d.component);
        if (comps.length == 1) {
            return subcomponentsToJson(comps[0], d);
        }
        return collapseOrObject(comps, d, true);
    }

    /** Subcomponents of one component: object keyed by subcomponent number, or a value. */
    private JsonNode subcomponentsToJson(String comp, Delims d) {
        String[] subs = splitChar(comp, d.subcomponent);
        if (subs.length == 1) {
            return leaf(subs[0], d);
        }
        return collapseOrObject(subs, d, false);
    }

    /**
     * Build an object keyed by 1-based position from parts, omitting empties. Collapses
     * to a bare value when only position 1 is populated.
     *
     * @param components when true, each part is parsed for subcomponents; when false the
     *                   parts are already leaf subcomponents
     */
    private JsonNode collapseOrObject(String[] parts, Delims d, boolean components) {
        ObjectNode obj = mapper.createObjectNode();
        int nonEmpty = 0;
        JsonNode firstValue = null;
        int firstIndex = -1;
        for (int i = 0; i < parts.length; i++) {
            JsonNode v = components ? subcomponentsToJson(parts[i], d) : leaf(parts[i], d);
            if (v != null && !v.isNull()) {
                obj.set(String.valueOf(i + 1), v);
                nonEmpty++;
                if (firstIndex == -1) {
                    firstIndex = i + 1;
                    firstValue = v;
                }
            }
        }
        if (nonEmpty == 0) {
            return null;
        }
        if (nonEmpty == 1 && firstIndex == 1) {
            return firstValue;
        }
        return obj;
    }

    /** A leaf string: unescaped, trimmed; null when empty. */
    private JsonNode leaf(String s, Delims d) {
        if (s == null) {
            return null;
        }
        String u = unescape(s, d).trim();
        return u.isEmpty() ? null : mapper.getNodeFactory().textNode(u);
    }

    /** A literal (un-parsed) value such as MSH-2 encoding characters. */
    private JsonNode literal(String s) {
        if (s == null || s.isEmpty()) {
            return null;
        }
        return mapper.getNodeFactory().textNode(s);
    }

    /** Flatten one OBX: OBX-3 code -> OBX-5 value, merging duplicate codes into arrays. */
    private void flattenObx(String[] tokens, Delims d, ObjectNode obx) {
        // tokens: [OBX, set-id, type, OBX-3(identifier), sub-id, OBX-5(value), ...]
        if (tokens.length <= 3) {
            return;
        }
        String code = firstComponent(tokens[3], d);
        if (code == null) {
            return;
        }
        JsonNode value = tokens.length > 5 ? fieldToJson(tokens[5], d) : null;
        if (value == null || value.isNull()) {
            return;
        }
        if (obx.has(code)) {
            JsonNode existing = obx.get(code);
            if (existing.isArray()) {
                ((ArrayNode) existing).add(value);
            } else {
                ArrayNode arr = mapper.createArrayNode();
                arr.add(existing);
                arr.add(value);
                obx.set(code, arr);
            }
        } else {
            obx.set(code, value);
        }
    }

    /** First component, first subcomponent of a raw field value (used for OBX codes). */
    private String firstComponent(String raw, Delims d) {
        if (raw == null || raw.isEmpty()) {
            return null;
        }
        String firstRep = splitChar(raw, d.repetition)[0];
        String firstComp = splitChar(firstRep, d.component)[0];
        String firstSub = splitChar(firstComp, d.subcomponent)[0];
        String u = unescape(firstSub, d).trim();
        return u.isEmpty() ? null : u;
    }

    /** Decode the five standard HL7 escape sequences (\F\ \S\ \T\ \R\ \E\). */
    private String unescape(String s, Delims d) {
        if (s.indexOf(d.escape) < 0) {
            return s;
        }
        StringBuilder out = new StringBuilder(s.length());
        int i = 0;
        while (i < s.length()) {
            char c = s.charAt(i);
            if (c == d.escape) {
                int end = s.indexOf(d.escape, i + 1);
                if (end > i) {
                    String code = s.substring(i + 1, end);
                    switch (code) {
                        case "F": out.append(d.field); break;
                        case "S": out.append(d.component); break;
                        case "T": out.append(d.subcomponent); break;
                        case "R": out.append(d.repetition); break;
                        case "E": out.append(d.escape); break;
                        default:  break; // drop unsupported escapes (e.g. \H\, \Xnn\)
                    }
                    i = end + 1;
                    continue;
                }
            }
            out.append(c);
            i++;
        }
        return out.toString();
    }

    /** Split on a single literal character (no regex). */
    private static String[] splitChar(String s, char ch) {
        List<String> parts = new ArrayList<>();
        int start = 0;
        for (int i = 0; i < s.length(); i++) {
            if (s.charAt(i) == ch) {
                parts.add(s.substring(start, i));
                start = i + 1;
            }
        }
        parts.add(s.substring(start));
        return parts.toArray(new String[0]);
    }
}
