-- SimCompare 3.0 / InnoDB, database clock in UTC
CREATE TABLE sc_input (
 file_id VARCHAR(96) PRIMARY KEY, owner_id VARCHAR(64) NOT NULL,
 object_key VARCHAR(240) NOT NULL UNIQUE, sha256 CHAR(64) NOT NULL,
 size_bytes BIGINT UNSIGNED NOT NULL, created_at DATETIME(6) NOT NULL,
 KEY ix_input_owner(owner_id,file_id)
) ENGINE=InnoDB DEFAULT CHARSET=ascii COLLATE=ascii_bin;

CREATE TABLE sc_batch (
 batch_id VARCHAR(96) PRIMARY KEY, owner_id VARCHAR(64) NOT NULL,
 total INT UNSIGNED NOT NULL, ok_count INT UNSIGNED NOT NULL DEFAULT 0,
 fail_count INT UNSIGNED NOT NULL DEFAULT 0, status VARCHAR(20) NOT NULL,
 created_at DATETIME(6) NOT NULL, finished_at DATETIME(6),
 last_turn BIGINT UNSIGNED NOT NULL DEFAULT 0,
 KEY ix_batch_turn(last_turn,created_at,batch_id), KEY ix_batch_owner(owner_id,created_at,batch_id),
 CHECK (total>0 AND ok_count+fail_count<=total)
) ENGINE=InnoDB DEFAULT CHARSET=ascii COLLATE=ascii_bin;

-- 全局轮转序号可使用自增流水代替。若采用该行，领取事务先锁该行，只做短临界段。
CREATE TABLE sc_dispatch (
 lane_id INT PRIMARY KEY, turn_no BIGINT UNSIGNED NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=ascii COLLATE=ascii_bin;
INSERT INTO sc_dispatch(lane_id,turn_no) VALUES (1,0);

-- 只提交已绑定资源的幂等记录，唯一键冲突后新事务复查。测试 token 不进表。
CREATE TABLE sc_request (
 owner_id VARCHAR(64) NOT NULL, operation VARCHAR(16) NOT NULL, idem_key VARCHAR(128) NOT NULL,
 payload_hash CHAR(64) NOT NULL, resource_id VARCHAR(96) NOT NULL,
 created_at DATETIME(6) NOT NULL, PRIMARY KEY(owner_id,operation,idem_key)
) ENGINE=InnoDB DEFAULT CHARSET=ascii COLLATE=ascii_bin;

-- INITIAL 对应一个原试验。RESCORE 属于原批的调度分组，不参与原批终态聚合。
-- INITIAL 的 initial_key 是小写实验名，RESCORE 的 initial_key 为 NULL。
CREATE TABLE sc_job (
 job_id VARCHAR(96) PRIMARY KEY, batch_id VARCHAR(96) NOT NULL, kind VARCHAR(16) NOT NULL,
 experiment_id VARCHAR(64) NOT NULL, initial_key VARCHAR(64), item_no INT UNSIGNED NOT NULL,
 ref_id VARCHAR(96), sim_id VARCHAR(96), source_snapshot VARCHAR(96), pair_bytes BIGINT UNSIGNED NOT NULL,
 tolerance_text VARCHAR(48) NOT NULL, shard_keys INT UNSIGNED NOT NULL,
 algorithm_rev VARCHAR(32) NOT NULL, plan_hash CHAR(64),
 planned INT UNSIGNED NOT NULL DEFAULT 0, merged INT UNSIGNED NOT NULL DEFAULT 0,
 state VARCHAR(24) NOT NULL, stage VARCHAR(16) NOT NULL, code VARCHAR(48),
 epoch BIGINT UNSIGNED NOT NULL DEFAULT 0, lease_owner VARCHAR(96), lease_until DATETIME(6),
 row_rev BIGINT UNSIGNED NOT NULL DEFAULT 0, eligible_at DATETIME(6) NOT NULL,
 recoveries INT UNSIGNED NOT NULL DEFAULT 0, failure_count INT UNSIGNED NOT NULL DEFAULT 0,
 created_at DATETIME(6) NOT NULL, finished_at DATETIME(6),
 UNIQUE KEY uk_job_initial(batch_id,initial_key),
 KEY ix_batch_ready(batch_id,state,eligible_at,item_no,job_id),
 KEY ix_job_due(state,eligible_at,batch_id,job_id), KEY ix_lease(state,lease_until,job_id),
 FOREIGN KEY(batch_id) REFERENCES sc_batch(batch_id),
 FOREIGN KEY(ref_id) REFERENCES sc_input(file_id), FOREIGN KEY(sim_id) REFERENCES sc_input(file_id),
 CHECK (merged<=planned AND shard_keys BETWEEN 1 AND 100000),
 CHECK ((kind='INITIAL' AND initial_key IS NOT NULL AND initial_key=LOWER(experiment_id)
         AND ref_id IS NOT NULL AND sim_id IS NOT NULL AND source_snapshot IS NULL)
     OR (kind='RESCORE' AND initial_key IS NULL AND ref_id IS NULL AND sim_id IS NULL AND source_snapshot IS NOT NULL)),
 CHECK (state IN ('READY','LEASED','RUNNING','RETRY_WAIT','SUCCEEDED','FAILED')),
 CHECK ((state IN ('LEASED','RUNNING') AND lease_owner IS NOT NULL AND lease_until IS NOT NULL)
     OR (state NOT IN ('LEASED','RUNNING') AND lease_owner IS NULL AND lease_until IS NULL))
) ENGINE=InnoDB DEFAULT CHARSET=ascii COLLATE=ascii_bin;

-- 每次 execute 一个标识。attempt_no 在同一 job、stage、slot 内跨 epoch 单增，非 ALIGN 使用 slot_no=-1。
CREATE TABLE sc_attempt (
 ticket_id VARCHAR(96) PRIMARY KEY, job_id VARCHAR(96) NOT NULL,
 epoch BIGINT UNSIGNED NOT NULL, stage VARCHAR(16) NOT NULL, slot_no INT NOT NULL,
 attempt_no INT UNSIGNED NOT NULL, state VARCHAR(32) NOT NULL, kind VARCHAR(24),
 reserved_at DATETIME(6) NOT NULL, accepted_at DATETIME(6), started_at DATETIME(6), ended_at DATETIME(6),
 retry_at DATETIME(6), KEY ix_attempt_epoch(job_id,epoch,state),
 UNIQUE KEY uk_attempt(job_id,stage,slot_no,attempt_no), FOREIGN KEY(job_id) REFERENCES sc_job(job_id)
) ENGINE=InnoDB DEFAULT CHARSET=ascii COLLATE=ascii_bin;

-- 一行标识一个计划槽。持久化 Part 时，位置、字节摘要、胜者必须在同一事务落库。
CREATE TABLE sc_shard (
 job_id VARCHAR(96) NOT NULL, slot_no INT UNSIGNED NOT NULL, channel_name VARCHAR(64) NOT NULL,
 ordinal_no INT UNSIGNED NOT NULL, frames_hash CHAR(64) NOT NULL, winner VARCHAR(96),
 part_key VARCHAR(240), part_sha CHAR(64), PRIMARY KEY(job_id,slot_no),
 UNIQUE KEY uk_shard(job_id,channel_name,ordinal_no), UNIQUE KEY uk_ticket_win(winner),
 UNIQUE KEY uk_part_key(part_key),
 FOREIGN KEY(job_id) REFERENCES sc_job(job_id), FOREIGN KEY(winner) REFERENCES sc_attempt(ticket_id),
 CHECK ((winner IS NULL AND part_key IS NULL AND part_sha IS NULL)
     OR (winner IS NOT NULL AND part_key IS NOT NULL AND part_sha IS NOT NULL))
) ENGINE=InnoDB DEFAULT CHARSET=ascii COLLATE=ascii_bin;

CREATE TABLE sc_snapshot (
 snapshot_id VARCHAR(96) PRIMARY KEY, job_id VARCHAR(96) NOT NULL UNIQUE,
 winner VARCHAR(96) NOT NULL UNIQUE, object_key VARCHAR(240) NOT NULL UNIQUE,
 manifest_hash CHAR(64) NOT NULL, created_at DATETIME(6) NOT NULL,
 FOREIGN KEY(job_id) REFERENCES sc_job(job_id), FOREIGN KEY(winner) REFERENCES sc_attempt(ticket_id)
) ENGINE=InnoDB DEFAULT CHARSET=ascii COLLATE=ascii_bin;

ALTER TABLE sc_job ADD CONSTRAINT fk_rescore_source FOREIGN KEY(source_snapshot) REFERENCES sc_snapshot(snapshot_id);

-- 预分配 report_id 便于异步重评。只有 SUCCEEDED 对应可见产物。
CREATE TABLE sc_report (
 report_id VARCHAR(96) PRIMARY KEY, snapshot_id VARCHAR(96) NOT NULL, job_id VARCHAR(96) NOT NULL UNIQUE,
 rule_hash CHAR(64) NOT NULL, status VARCHAR(20) NOT NULL,
 winner VARCHAR(96) UNIQUE, object_key VARCHAR(240) UNIQUE, manifest_hash CHAR(64), published_at DATETIME(6),
 UNIQUE KEY uk_rule(snapshot_id,rule_hash),
 FOREIGN KEY(snapshot_id) REFERENCES sc_snapshot(snapshot_id), FOREIGN KEY(job_id) REFERENCES sc_job(job_id),
 FOREIGN KEY(winner) REFERENCES sc_attempt(ticket_id),
 CHECK ((status='SUCCEEDED' AND winner IS NOT NULL AND object_key IS NOT NULL AND manifest_hash IS NOT NULL AND published_at IS NOT NULL)
     OR (status IN ('PENDING','RUNNING','RETRY_WAIT','FAILED') AND winner IS NULL AND object_key IS NULL AND manifest_hash IS NULL AND published_at IS NULL))
) ENGINE=InnoDB DEFAULT CHARSET=ascii COLLATE=ascii_bin;

-- 仅记录已提交的逻辑事件。进程级失败和 CAS 未命中另外保留尝试日志。
CREATE TABLE sc_event (
 seq BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY, job_id VARCHAR(96) NOT NULL, epoch BIGINT UNSIGNED NOT NULL,
 ticket_id VARCHAR(96), event_name VARCHAR(40) NOT NULL, created_at DATETIME(6) NOT NULL,
 terminal_key VARCHAR(96) UNIQUE,
 KEY ix_job_event(job_id,seq), FOREIGN KEY(job_id) REFERENCES sc_job(job_id),
 CHECK ((event_name='JOB_TERMINAL' AND terminal_key IS NOT NULL AND terminal_key=job_id)
     OR (event_name<>'JOB_TERMINAL' AND terminal_key IS NULL))
) ENGINE=InnoDB DEFAULT CHARSET=ascii COLLATE=ascii_bin;
