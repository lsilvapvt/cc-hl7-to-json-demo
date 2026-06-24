#!/usr/bin/env bash
#
# Generates fictitious HL7 v2.3 ADT^A08 (Update Patient Information) messages whose
# structure mirrors the customer's sample records: MSH, EVN, PID (with repeating
# identifiers), PD1, Z-segments (ZPI/ZEI/ZVI/ZAL/ZGI), NK1 (x2), PV1, PV2, a rich
# OBX key/value block, AL1 (x2), DG1 (x2), GT1, IN1, ACC, UB2.
#
# Each message is emitted on a SINGLE line so it maps to one Kafka record:
#   - HL7 segments are separated by a carriage return (\r), as the standard requires.
#   - Records are separated by a line feed (\n), which `confluent kafka topic produce`
#     uses as its record delimiter when reading from stdin.
#
# These messages exercise the GENERIC UDF (hl7_to_json_full); the curated UDF only
# reads MSH/PID/NK1/PV1 and would ignore most of this content (and, being HL7 v2.3,
# would need hapi-structures-v23 to parse at all).
#
# Usage:
#   ./generate-hl7-data.sh [COUNT]      # default COUNT = number of built-in patients (3)
#
# All names, identifiers, addresses, SSNs and phone numbers below are entirely
# fictitious. Do not use real PHI.

set -euo pipefail

# 39 pipe-delimited fields per patient, in this order:
# fac|ptid|acct|last|first|mi|dob|sex|race|street|city|state|zip|phone|lang|marital|
# ssn|ethnic|nkrel|vclass|vloc|attlast|attfirst|svc|icd|icddesc|payerid|payername|
# payertype|hp_sch|eddx|income|hhsz|score|ada|advdir|hie|copay|prevtype
PATIENTS=(
  "FAC001|P0000000001|A00000000001|ANDERSON|JAMES|R|19600101|M|White|100 MAPLE ST|NASHVILLE|TN|37203|000-000-0001|English|Single|000-00-0001|Non-Hispanic or Latino|Spouse|Inpatient|ED|SMITH|ROBERT|Med Surg|K56.609|Unspecified intestinal obstruction|556000001|Medicare|Medicare|MEDICARE A|NAUSEA OR VOMITING|75000|3|310|No Needs Identified|Yes|Accepted|0.00|Inpatient"
  "FAC002|P0000000002|A00000000002|GARCIA|MARIA|K|19720315|F|Black or African American|200 OAK LANE|ATLANTA|GA|30303|000-000-0004|Spanish|Married|000-00-0002|Non-Hispanic or Latino|Parent|Outpatient|CLINIC|JONES|EMILY|Orthopedics|M17.11|Primary osteoarthritis right knee|556000002|Aetna|Commercial|COMMERCIAL|KNEE PAIN|55000|4|250|Interpreter Required|No|Accepted|30.00|Outpatient"
  "FAC003|P0000000003|A00000000003|NGUYEN|MINH|J|19801120|M|Asian|300 PINE PKWY|HOUSTON|TX|77002|000-000-0007|Vietnamese|Divorced|000-00-0003|Hispanic or Latino|Child|Emergency|ED|PATEL|ANITA|Neurology|I21.9|Acute myocardial infarction unspecified|556000003|Texas Medicaid|Medicaid|MEDICAID|CHEST PAIN|32000|5|180|Interpreter Required|Yes|Declined|0.00|Emergency"
)

COUNT="${1:-${#PATIENTS[@]}}"
now="$(date +%Y%m%d%H%M%S)"
seq_num=0

build_message() {
  local profile="$1" seq="$2"
  local fac ptid acct last first mi dob sex race street city state zip phone lang \
        marital ssn ethnic nkrel vclass vloc attlast attfirst svc icd icddesc \
        payerid payername payertype hp_sch eddx income hhsz score ada advdir hie \
        copay prevtype
  IFS='|' read -r fac ptid acct last first mi dob sex race street city state zip \
      phone lang marital ssn ethnic nkrel vclass vloc attlast attfirst svc icd \
      icddesc payerid payername payertype hp_sch eddx income hhsz score ada advdir \
      hie copay prevtype <<< "$profile"

  # Make every record a distinct patient: derive the identity fields from the global
  # record sequence so MRN / account / SSN are unique even when cycling the 3 templates.
  # (The clinical/demographic variety still comes from the templates.) The profile's
  # own ptid/acct/ssn values are placeholders and are intentionally overridden here.
  ptid="P$(printf '%010d' "$seq")"
  acct="A$(printf '%010d' "$seq")"
  ssn="000-00-$(printf '%04d' "$seq")"

  local commid="${ptid}0"
  local ctrl; ctrl="CRN_${fac}_ADT_MSG$(printf '%010d' "$seq")"
  local att="${attlast}^${attfirst}^A^^^^MD"

  local s=()
  s+=("MSH|^~\\&|PM_TRAN|${fac}|||${now}||ADT^A08|${ctrl}|P|2.3||CRN_NCA||||8859/1")
  s+=("EVN|A08|${now}")
  s+=("PID|1||${ptid}^^^${fac} MRN^MRN^CAC_Contrib_Syst~${commid}^^^${fac} Community MRN^Community Medical Record Number^MEDIPAC~^^^Federated Person Principal^Federated Person Principal|${acct}|${last}^${first}^${mi}||${dob}|${sex}||${race}|${street}^^${city}^${state}^${zip}||${phone}||${lang}|${marital}||${acct}|${ssn}|||${ethnic}|||0|||USA")
  s+=("PD1||||PHYS_${fac}^DOCTOR-${last}^CARE^^^^^^${fac} Physician Id^^^^PCP|||None")
  s+=("ZPI|1|||||||||PHYS_${fac}^DOCTOR-${last}^CARE^A|||||Human||||||||||||||||000-000-0000||||0000|${now}")
  s+=("ZEI|1|SYNTHETIC|SYNTHETIC||||||||SYNTHETIC||||||${now}")
  s+=("NK1|1|${last}^KELLY^A|${nkrel}|201 ${city} AVE^Apt. 1^${city}^${state}^${zip}|000-000-0002||Emergency Contact|||||||||||||${lang}")
  s+=("NK1|2|${last}^MORGAN^B|${nkrel}|201 ${city} AVE^Apt. 1^${city}^${state}^${zip}|000-000-0002||Next of Kin|||||||||||||${lang}")
  s+=("PV1|1|${vclass}|${vloc}-${fac}^^^${fac} HOSP^^Ambulatory(s)^MAIN|Emergency|||${att}|||${svc}||||Home/Work|||${att}|${vclass}|Managed Care||||||||||||||||Active|||${fac} HOSP||Active")
  s+=("PV2||${svc}|^${icddesc}||||||||||||||||||Visitors OK||^^${acct}")
  s+=("ZVI||||ADMIT NOTE FOR ${last}||||WI|Walked||Patient||||${now}")

  # OBX key/value block (OBX-3 = local code, OBX-5 = value).
  local obx=(
    "ST|HP_SCH|${hp_sch}"
    "CE|MED_NEC_IND|MN Passed"
    "CE|APPTTYPE1|${prevtype}"
    "CE|PSG_AUTH|Yes"
    "CE|APPTTYPE2|${prevtype} PAT"
    "CE|SUP_LANG|${lang}"
    "CE|PMABN|N/A"
    "CE|ADA_NEEDS|${ada}"
    "CE|EDDXSELECT|${eddx}"
    "NM|HASP_HH_INCM|${income}"
    "NM|HASP_HH_SZ|${hhsz}"
    "CE|HASP_ELIGIBL|No"
    "CE|HASP_MCAID|No"
    "NM|HASP_SCRE|${score}"
    "CE|NO_ADV|Does not wish to execute"
    "ST|MSJ_AMTCLT|0"
    "ST|MSJ_AMTDUE|0"
    "CE|ADV_DIRECT|${advdir}"
    "CE|GHP_COVERAGE|No"
    "DT|ARR_DATTIME|${now}"
    "DT|HSP_BEGIN|${now}"
    "DT|HSP_COMPLETE|${now}"
    "CE|PCP_NOTIFIED|Yes"
    "CE|PREVPATTYPE|${prevtype}"
    "CE|RES_STUDY|No"
    "CE|VA_BEN|No"
    "CE|DOC_FINAL|1"
    "CE|DELAY_REASON|Waiting for Bed Assignment"
    "ST|P_GROUP|105"
    "CE|P_PROVIDER|${payername}"
    "ST|CHAR COPAY 1|${copay}"
    "CE|HIE_CONSENT|${hie}"
    "CE|ELEC_STATEME|Yes"
    "CE|TEXT_MSG|Yes"
    "ST|REG_DT_TM|${now}"
  )
  local i=0 row otype ocode oval
  for row in "${obx[@]}"; do
    i=$((i + 1))
    IFS='|' read -r otype ocode oval <<< "$row"
    s+=("OBX|${i}|${otype}|${ocode}||${oval}")
  done

  s+=("AL1|1|Drug|##NOMEN##,AL1,ceStruct,allergy,1237,SYNTH-ALLERGEN^SYNTH ALLERGEN^Multum Drug||##NOMEN##,AL1,string,reaction,1242,SYNTH-REACTION")
  s+=("ZAL|SNAPSHOT|${now}|40000001|40000001|Allergy|Active|##NOMEN##,ZAL,ceStruct,reaction,1242,SYNTH-REACTION^Rash^SNOMED 2nd ed||||${now}|${att}|0")
  s+=("AL1|2|Drug|##NOMEN##,AL1,ceStruct,allergy,645901,NKA^NKA^Allergy")
  s+=("DG1|1|ICD10-CM|${icd}|${icddesc}||Admitting|||||||||1|")
  s+=("DG1|2|ICD10-CM|${icd}|${icddesc}|${now}|Admitting|||||||||1|")
  s+=("GT1|1||${last}^${first}^||300 ${city} BLVD^Suite 1^${city}^${state}^${zip}|000-000-0003||${sex}|SYNTH|Default Guarantor|SYNTH")
  s+=("ZGI|||SYNTHETIC")
  s+=("IN1|1|${payerid}^${payername}^^^${payername}|GRP001|${payername}|PO BOX 1000^^${city}^${state}^${zip}^US^business||800-000-0000^Business|||||${now}||||${last}^${first}^${mi}|01|${dob}||||1|||||||||||||${payertype}|||||||Active|${sex}||||||")
  s+=("ACC||Not Accident Related")
  s+=("UB2|||||||11 Onset of Symptoms/Illness^${now}")

  # Join segments with CR, terminate the record with LF.
  local out="${s[0]}" j
  for ((j = 1; j < ${#s[@]}; j++)); do
    out+=$'\r'"${s[j]}"
  done
  printf '%s\n' "$out"
}

for ((n = 0; n < COUNT; n++)); do
  seq_num=$((seq_num + 1))
  build_message "${PATIENTS[$((n % ${#PATIENTS[@]}))]}" "$seq_num"
done
