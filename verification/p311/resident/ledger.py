"""In-memory projection only. This helper models the single-process query branch, not MySQL transaction or lock semantics."""
import sys,json,sqlite3,re
from time import monotonic_ns
db=sqlite3.connect(':memory:',isolation_level=None)
db.row_factory=sqlite3.Row
db.create_function('UTC_TIMESTAMP',1,lambda n:monotonic_ns()//1000)
db.create_function('IF',3,lambda c,x,y:x if c else y)
db.create_function('TIMESTAMPADD',3,lambda unit,n,stamp:stamp+n*(1 if unit=='MICROSECOND' else 1000000))
db.create_function('TIMESTAMPDIFF',3,lambda unit,x,y:None if y is None else y-x)
db.executescript("""
CREATE TABLE sc_dispatch(lane_id,turn_no,reserved_job);
INSERT INTO sc_dispatch VALUES(1,1,NULL);
CREATE TABLE sc_batch(batch_id,total,ok_count,fail_count,status,last_turn,created_at,finished_at);
INSERT INTO sc_batch VALUES('batch',1,0,0,'PENDING',1,1,NULL);
CREATE TABLE sc_job(job_id,batch_id,pair_bytes,state,eligible_at,lease_until,item_no,created_at,
 row_rev,epoch,deadline_at,recoveries,lease_owner,ref_id,sim_id,source_snapshot,experiment_id,kind,
 tolerance_text,shard_keys,failure_count,algorithm_rev,plan_hash,planned,stage,code,finished_at);
INSERT INTO sc_job VALUES('job','batch',100,'READY',1,NULL,0,1,0,0,NULL,0,NULL,'i','i',NULL,'X',
 'INITIAL','0.10',3,0,'align-1',NULL,0,'READ',NULL,NULL);
CREATE TABLE sc_input(file_id,object_key,sha256,size_bytes);
INSERT INTO sc_input VALUES('i','input.csv','dummy',50);
CREATE TABLE sc_report(job_id,report_id,snapshot_id,status,winner);
CREATE TABLE sc_snapshot(snapshot_id,object_key,manifest_hash,size_bytes);
CREATE TABLE sc_event(seq INTEGER PRIMARY KEY,job_id,epoch,ticket_id,event_name,terminal_key,created_at,process_id,turn_no);
CREATE TABLE sc_attempt(ticket_id,job_id,epoch,stage,slot_no,attempt_no,state,reserved_at,process_id,
kind,retry_at,accepted_at,started_at,ended_at,
 UNIQUE(job_id,stage,slot_no,attempt_no), UNIQUE(ticket_id));
CREATE TABLE sc_shard(job_id,slot_no,winner);
INSERT INTO sc_shard VALUES ('job',0,NULL),('job',1,NULL),('job',2,NULL);
""")
db.execute("INSERT INTO sc_event(job_id,event_name,epoch) VALUES('job','ENQUEUED',0)")
for line in sys.stdin:
    try:
        query,args=json.loads(line)
        query=query.replace(' FOR UPDATE','').replace('UPDATE sc_job q','UPDATE sc_job AS q').replace('LEAST(','MIN(')
        query=re.sub(r'(TIMESTAMPADD|TIMESTAMPDIFF)\((MICROSECOND|SECOND),',r"\1('\2',",query)
        query=query.replace(" SKIP LOCKED","").replace(" FORCE INDEX (ix_job_event)","").replace(" FORCE INDEX (uk_attempt)","").replace("<=>","IS")
        cur=db.execute(query,args)
        result=[dict(zip([col[0] for col in cur.description],row)) for row in cur] if cur.description else cur.rowcount
        print(json.dumps(result),flush=True)
    except Exception as e:
        print(json.dumps({'error':str(e),'statement':query}),flush=True)
