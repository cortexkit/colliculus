-- A job that its provider has accepted goes on after its permission ran out, and
-- routing still takes the reports about it for some days. `reports_until_ms` says
-- how long such an admission is kept, in place of the time its permission ends.
DROP INDEX routing_admissions_due;
ALTER TABLE routing_admissions DROP COLUMN due_ms;
ALTER TABLE routing_admissions ADD COLUMN due_ms INTEGER GENERATED ALWAYS AS (
    CASE released
    WHEN 1 THEN json_extract(state, '$.finish_due_ms')
    WHEN 0 THEN min(
        ifnull(json_extract(state, '$.reports_until_ms'),
            CASE WHEN json_extract(state, '$.started')
                THEN json_extract(state, '$.answer.pin.lease_valid_until_ms')
                ELSE json_extract(state, '$.answer.pin.admission_valid_until_ms')
            END),
        ifnull(json_extract(state, '$.renew_at_ms'), 9223372036854775807),
        ifnull(json_extract(state, '$.waiting_due_ms'), 9223372036854775807)
    )
    END
) VIRTUAL;
CREATE INDEX routing_admissions_due ON routing_admissions(due_ms);
