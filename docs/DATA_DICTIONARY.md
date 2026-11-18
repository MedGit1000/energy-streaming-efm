# Data dictionary and rejection policy

The original semicolon-separated file has a header and 9 columns. It is preserved
byte-for-byte outside Git. No original measurement is imputed or converted to zero.

| Original column | Meaning / original unit | Treatment |
|---|---|---|
| Date | `dd/MM/yyyy` | Combined with Time; invalid date rejected |
| Time | `HH:mm:ss` | Original measurement wall-clock time |
| Global_active_power | Minute-averaged active power, kW | Finite nonnegative double, main variable |
| Global_reactive_power | Minute-averaged reactive power, kW (UCI description) | Retained as original string in audit |
| Voltage | Minute-averaged voltage, V | Retained as original string in audit |
| Global_intensity | Minute-averaged current intensity, A | Retained as original string in audit |
| Sub_metering_1 | Active energy, Wh per minute | Retained as original string in audit |
| Sub_metering_2 | Active energy, Wh per minute | Retained as original string in audit |
| Sub_metering_3 | Active energy, Wh per minute | Retained as original string in audit |

Selection of active power does not imply that the other raw measurements were
cleaned or imputed. Extend their rules explicitly if the analysis later uses them.

Added envelope fields: `event_id` (SHA-256 of file hash/sensor/original line),
`sensor_id` (one logical household), `source_sha256`, `source_line` (1-based data
line, header excluded), `emitted_at_ms` (current Unix milliseconds), `injection`
(none / duplicate / delayed / labelled_spike). Raw fields stay in `measurement`.
`event_time`, `event_date`, `power_kw`, `run_id` and `rejection_reason` are Spark
columns. Kafka offsets remain available for audit.

Rejection priority: invalid envelope/ID; missing sensor; missing source provenance;
invalid emission timestamp; invalid original date/time; missing/non-numeric active
power (including `?`); NaN/infinity; negative active power. Zero active power is
valid. Missing auxiliary measurements alone do not reject an otherwise valid
active-power record. Every rejected message remains in the HDFS delivery journal.

Deduplication: same stable event ID and original event timestamp, within the
watermark horizon. Unbounded replay protection is not promised. A changed power
under an existing event ID is not an approved way to create a new experiment;
use a new run/topic and a documented perturbation plan.
