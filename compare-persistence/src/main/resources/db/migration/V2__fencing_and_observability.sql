-- Cursor, admission reservation and sequencing of successful claim transactions.
ALTER TABLE sc_dispatch ADD reserved_job VARCHAR(96);
ALTER TABLE sc_batch ADD CONSTRAINT ck_batch_status
 CHECK (status IN ('PENDING','RUNNING','SUCCEEDED','PARTIAL','FAILED'));
ALTER TABLE sc_job
 ADD deadline_at DATETIME(6),
 ADD KEY ix_initial_items(batch_id,kind,item_no),
 ADD KEY ix_job_owner(lease_owner,epoch,state),
 ADD CONSTRAINT ck_plan_seal CHECK ((planned=0 AND plan_hash IS NULL) OR (planned>0 AND plan_hash IS NOT NULL));
ALTER TABLE sc_event
 ADD process_id VARCHAR(96),
 ADD turn_no BIGINT UNSIGNED UNIQUE,
 ADD KEY ix_events(event_name,created_at);
ALTER TABLE sc_attempt
 ADD process_id VARCHAR(96) NOT NULL,
 ADD KEY ix_attempt_audit(state,stage,ended_at),
 ADD CONSTRAINT ck_slot_scope CHECK ((stage='ALIGN' AND slot_no>=0) OR (stage<>'ALIGN' AND slot_no=-1)),
 ADD CONSTRAINT ck_attempt_state CHECK (state IN ('RESERVED','ACCEPTED','RUNNING','OK','FAILED',
     'REJECTED','UNSTARTED','CANCELLED','ABANDONED','STALE')),
 ADD CONSTRAINT ck_attempt_start CHECK (started_at IS NULL OR accepted_at IS NOT NULL),
 ADD CONSTRAINT ck_attempt_end CHECK ((state IN ('RESERVED','ACCEPTED','RUNNING'))=(ended_at IS NULL));
ALTER TABLE sc_snapshot ADD size_bytes BIGINT UNSIGNED NOT NULL;
ALTER TABLE sc_report ADD KEY ix_report_status(status,published_at);
ALTER TABLE sc_request ADD KEY ix_request_target(operation,resource_id);
