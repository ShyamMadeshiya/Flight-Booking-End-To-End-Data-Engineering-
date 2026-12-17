# Data quality

These are implemented rules, not measured findings from the supplied dataset. Fill actual counts after a DEV run.

| Rule | Treatment |
|---|---|
| Missing booking ID or invalid update timestamp | Reject |
| Nonpositive passengers; negative lead or stay | Reject |
| Invalid numeric types, duration, flight hour | Safe cast; reject invalid values |
| Invalid route format, weekday, sales channel or trip type | Reject; confirm allowed categories against source |
| Nonbinary preference or completion flags | Reject |
| Missing booking origin | Replace with Unknown |
| Multiple valid versions of one booking | Keep latest change_id; older versions counted as superseded |
| Malformed CSV, missing change sequence or missing source revision | Fail batch; do not advance watermark |

Rejected rows retain original payload and first rejection reason. If a new version is invalid, the last valid version remains in Silver. Corrections require a new change ID. Source deletions are not supported. In direct mode, prior source rows must stay immutable; a changed commit without new change IDs fails, but in-place edits mixed with appends are not detected. The original file could not be retrieved in the build environment; run the source preview and record actual findings.

Record actual initial source count, rejected count by reason, superseded count, final Silver count, and the three-run test evidence here. Do not invent findings.
