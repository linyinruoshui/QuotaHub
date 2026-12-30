package dev.simcompare.persistence;

import java.util.function.Supplier;
import org.springframework.jdbc.core.JdbcTemplate;

import static dev.simcompare.persistence.Database.*;
import static dev.simcompare.persistence.Work.*;

/** All mutable work passes through one locked job row. No client clock, file or executor calls here. */
abstract class Fenced {
    final Access db;
    final JdbcTemplate sql;
    final Policy policy;
    final Checkpoints hooks;
    Fenced(Access db,Policy policy,Checkpoints hooks) {
        this.db=db; this.sql=db.sql; this.policy=policy; this.hooks=hooks;
    }

    static void match(int n,String reason) {
        if (n!=1) throw new Stale(reason);
    }

    static final String VALID="""
        WHERE job_id=? AND epoch=? AND lease_owner=? AND state IN ('LEASED','RUNNING')
          AND lease_until>UTC_TIMESTAMP(6) AND deadline_at>UTC_TIMESTAMP(6)
        """;

    static long locked(JdbcTemplate sql,String id) {
        var row=sql.queryForList("SELECT row_rev FROM sc_job WHERE job_id=? FOR UPDATE",Long.class,id);
        if (row.size()!=1) throw new Stale("absent job");
        return row.getFirst();
    }

    /** UTC_TIMESTAMP is statement scoped. It must be sampled again AFTER the blocking lock. */
    <T> T valid(Lease lease,Supplier<T> action) {
        return db.call(() -> {
            long rev=locked(sql,lease.id());
            match(sql.update("UPDATE sc_job SET row_rev=row_rev+1 "+VALID+" AND row_rev=?",
                    lease.id(),lease.epoch(),lease.owner(),rev),"lease");
            T value=action.get();
            // Validate again after e.g. a bulk plan insert. A transition relinquishing the lease
            // instead has its own final CAS and already holds the job lock.
            var state=sql.queryForObject("SELECT state FROM sc_job WHERE job_id=?",String.class,lease.id());
            if ("LEASED".equals(state) || "RUNNING".equals(state)) {
                match(sql.queryForObject("SELECT COUNT(*) FROM sc_job "+VALID,Integer.class,
                        lease.id(),lease.epoch(),lease.owner()),"expired during commit");
            }
            return value;
        });
    }

    void event(Lease l,String name,String ticket,Long turn) {
        exactly(sql.update("""
            INSERT INTO sc_event(job_id,epoch,ticket_id,event_name,terminal_key,created_at,process_id,turn_no)
            VALUES(?,?,?,?,?,UTC_TIMESTAMP(6),?,?)""",l.id(),l.epoch(),ticket,name,
                "JOB_TERMINAL".equals(name)?l.id():null,l.owner(),turn));
    }

    void abandonOthers(Lease l,String state,String cause) {
        sql.update("""
            UPDATE sc_attempt SET state=?,kind=?,ended_at=UTC_TIMESTAMP(6)
            WHERE job_id=? AND epoch=? AND state IN ('RESERVED','ACCEPTED','RUNNING')""",
                state,cause,l.id(),l.epoch());
    }

    /** Called under the winning job lock. INITIAL is the sole contributor to the parent aggregate. */
    void terminal(Lease l,String code,String ticket,boolean expiredAtClaim) {
        boolean ok="OK".equals(code);
        if (!ok) {
            abandonOthers(l,"CANCELLED","JOB_STOPPED");
            int affected=sql.update("""
                UPDATE sc_report SET status='FAILED'
                WHERE job_id=? AND status IN ('PENDING','RUNNING','RETRY_WAIT') AND winner IS NULL""",l.id());
            if (l.report()!=null) match(affected,"report failure");
            else if (affected>1) throw new Integrity("unexpected reports");
        }
        if (l.kind().equals("INITIAL")) {
            // The lock serializes independent siblings finishing concurrently. This also prevents
            // dependence on MySQL left-to-right single-table UPDATE assignment evaluation.
            record Counts(int total,int passed,int failed) {}
            var b=one(sql.query("SELECT total,ok_count,fail_count FROM sc_batch WHERE batch_id=? FOR UPDATE",
                    (r,n) -> new Counts(r.getInt(1),r.getInt(2),r.getInt(3)),l.batch()));
            int passed=b.passed+(ok?1:0), failed=b.failed+(ok?0:1);
            boolean done=passed+failed==b.total;
            String status=!done?"RUNNING":failed==0?"SUCCEEDED":passed==0?"FAILED":"PARTIAL";
            match(sql.update("""
                UPDATE sc_batch SET ok_count=?,fail_count=?,status=?,
                       finished_at=IF(?,UTC_TIMESTAMP(6),NULL)
                WHERE batch_id=? AND ok_count=? AND fail_count=? AND finished_at IS NULL""",
                    passed,failed,status,done,l.batch(),b.passed,b.failed),"aggregate");
        }
        event(l,"JOB_TERMINAL",ticket,null);
        String fence=expiredAtClaim ?
                " WHERE job_id=? AND epoch=? AND lease_owner=? AND state='LEASED' AND lease_until>UTC_TIMESTAMP(6)" : VALID;
        match(sql.update("""
            UPDATE sc_job SET state=?,code=?,finished_at=UTC_TIMESTAMP(6),lease_owner=NULL,lease_until=NULL,
                row_rev=row_rev+1
            """+fence,ok?"SUCCEEDED":"FAILED",code,l.id(),l.epoch(),l.owner()),"terminal");
    }

    void change(Ticket t,String from,String to,String kind) {
        String when=switch (to) {
            case "ACCEPTED" -> "accepted_at";
            case "RUNNING" -> "started_at";
            default -> "ended_at";
        };
        match(sql.update("UPDATE sc_attempt SET state=?,kind=?,"+when+"=UTC_TIMESTAMP(6) "+
                "WHERE ticket_id=? AND job_id=? AND epoch=? AND stage=? AND slot_no=? AND attempt_no=? AND state=?",
                to,kind,t.id(),t.lease().id(),t.lease().epoch(),t.stage(),t.slot(),t.attempt(),from),"ticket "+from);
    }
}
