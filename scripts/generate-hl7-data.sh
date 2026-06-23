#!/usr/bin/env bash
#
# Generates fictitious HL7 v2 (ADT^A01) patient messages.
#
# Each message is emitted on a SINGLE line so it maps to one Kafka record:
#   - HL7 segments are separated by a carriage return (\r), as the standard requires.
#   - Records are separated by a line feed (\n), which `confluent kafka topic produce`
#     uses as its record delimiter when reading from stdin.
#
# Usage:
#   ./generate-hl7-data.sh [COUNT]      # default COUNT = number of built-in samples
#
# All names, identifiers, addresses and SSNs below are entirely fictitious.

set -euo pipefail

# patient records: id|family|given|middle|dob|sex|race|street|city|state|zip|phone|ssn|lang|marital|class|location|room|bed|service|doctorId|docFamily|docGiven|visit|nokName|nokRel|nokPhone
PATIENTS=(
  "MRN100001|DOE|JOHN|Q|19850312|M|2106-3|123 MAIN ST|NASHVILLE|TN|37203|(615)555-1234|123-45-6789|EN|M|I|ICU|101|A|SUR|D1001|SMITH|ROBERT|V100001|DOE^JANE|SPO|(615)555-4321"
  "MRN100002|GARCIA|MARIA|L|19920727|F|2131-1|55 OAK AVE|AUSTIN|TX|78701|(512)555-2244|234-56-7890|ES|S|O|ED|002|B|EM|D1002|JONES|EMILY|V100002|GARCIA^LUIS|SPO|(512)555-2255"
  "MRN100003|NGUYEN|MINH||19780105|M|2028-9|9 PINE RD|SAN JOSE|CA|95112|(408)555-3300|345-67-8901|VI|M|I|MED|320|C|MED|D1003|PATEL|ANITA|V100003|NGUYEN^LAN|SPO|(408)555-3311"
  "MRN100004|JOHNSON|SARAH|B|20010918|F|2054-5|4421 ELM ST|ATLANTA|GA|30303|(404)555-4410|456-78-9012|EN|S|O|CLINIC|110|A|CAR|D1004|BROWN|DAVID|V100004|JOHNSON^MARK|FTH|(404)555-4422"
  "MRN100005|MUELLER|HANS||19601230|M|2106-3|17 BIRCH LN|DENVER|CO|80202|(303)555-5500|567-89-0123|DE|W|I|SURG|205|D|SUR|D1005|LEE|GRACE|V100005|MUELLER^GRETA|DAU|(303)555-5511"
  "MRN100006|OKAFOR|CHIDI|E|19950604|M|2058-6|88 CEDAR CT|HOUSTON|TX|77002|(713)555-6600|678-90-1234|EN|S|E|ED|003|A|EM|D1006|WILSON|JAMES|V100006|OKAFOR^NGOZI|SIB|(713)555-6611"
  "MRN100007|SMITH|EMILY|R|19880221|F|2106-3|6 MAPLE DR|SEATTLE|WA|98101|(206)555-7700|789-01-2345|EN|D|I|MAT|410|B|OBS|D1007|TAYLOR|LINDA|V100007|SMITH^TOM|SPO|(206)555-7711"
  "MRN100008|KIM|JISOO||19990910|F|2028-9|231 SPRUCE WAY|CHICAGO|IL|60601|(312)555-8800|890-12-3456|KO|S|O|CLINIC|120|A|MED|D1008|ANDERSON|PAUL|V100008|KIM^JUNHO|FTH|(312)555-8811"
  "MRN100009|ROSSI|GIULIA|M|19730417|F|2106-3|12 WALNUT ST|BOSTON|MA|02108|(617)555-9900|901-23-4567|IT|M|I|ICU|102|C|CAR|D1009|THOMAS|NANCY|V100009|ROSSI^MARCO|SPO|(617)555-9911"
  "MRN100010|HASSAN|OMAR|A|19820829|M|2106-3|77 ASH BLVD|PHOENIX|AZ|85001|(602)555-1010|012-34-5678|AR|M|E|MED|330|D|MED|D1010|MOORE|KAREN|V100010|HASSAN^AMINA|SPO|(602)555-1020"
)

COUNT="${1:-${#PATIENTS[@]}}"

now="$(date +%Y%m%d%H%M%S)"
seq_num=0

for ((i = 0; i < COUNT; i++)); do
  rec="${PATIENTS[$((i % ${#PATIENTS[@]}))]}"
  IFS='|' read -r id family given middle dob sex race street city state zip phone ssn lang marital class location room bed service docId docFamily docGiven visit nokName nokRel nokPhone <<< "$rec"

  seq_num=$((seq_num + 1))
  ctrl="$(printf 'MSG%05d' "$seq_num")"

  msh="MSH|^~\\&|EPIC|Hospital-RIVERSIDE|RECEIVER|Hospital-CENTRAL|${now}||ADT^A01|${ctrl}|P|2.5"
  pid="PID|1||${id}^^^Hospital^MR||${family}^${given}^${middle}^^||${dob}|${sex}||${race}|${street}^^${city}^${state}^${zip}^USA||${phone}|||${lang}|${marital}|||${ssn}"
  nk1="NK1|1|${nokName}|${nokRel}||${nokPhone}"
  pv1="PV1|1|${class}|${location}^${room}^${bed}||||${docId}^${docFamily}^${docGiven}|||${service}|||||||||${visit}|||||||||||||||||||||||||${now}"

  # Join segments with CR, terminate the record with LF.
  printf '%s\r%s\r%s\r%s\n' "$msh" "$pid" "$nk1" "$pv1"
done
