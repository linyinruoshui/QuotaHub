package dev.simcompare.persistence;

import java.util.Collection;

import static dev.simcompare.persistence.Database.*;
import static dev.simcompare.persistence.Work.*;

/** One persistent attempt per execute. Admission retry and infrastructure retry use separate clocks. */
public final class Attempts extends Fenced {
    public Attempts(Database database,Policy policy,Checkpoints hooks) {
        super(database.scheduler,policy,hooks);
    }

    // Exactly one writing group per job. Publications.flush commits its FLUSH OK,
    // all ALIGN OKs and all winners atomically. A failed/unknown transaction or a
    // change of owner cannot advance this boundary on its own.
    private static final String LAST_FLUSH="""
        SELECT attempt_no FROM sc_attempt FORCE INDEX (uk_attempt)
        WHERE job_id=? AND stage='FLUSH' AND slot_no=-1 AND state='OK'
        ORDER BY attempt_no DESC LIMIT 1""";
    private static final String HISTORY="""
        SELECT COALESCE(MAX(attempt_no),?),COALESCE(SUM(state='REJECTED' AND kind='SATURATED'),0),
            COALESCE(TIMESTAMPDIFF(MICROSECOND,UTC_TIMESTAMP(6),MAX(retry_at)),0)
        FROM sc_attempt WHERE job_id=? AND stage=? AND slot_no=? AND attempt_no>?""";

    public Reservation reserve(Lease l,String stage,int slot,boolean expanded) {
        return valid(l,() -> {
            record History(int max,int rejections,long waitMicros) {}
            int boundary=0;
            if ("FLUSH".equals(stage)) {
                if (slot!=-1) throw new Integrity("FLUSH slot");
                var last=sql.queryForList(LAST_FLUSH,Integer.class,l.id());
                if (!last.isEmpty()) boundary=one(last);
            }
            // All attempt numbers in the suffix exceed the boundary. Its maximum
            // (or the boundary for an empty suffix) is the full-history maximum.
            var prior=one(sql.query(HISTORY,(r,n)->new History(r.getInt(1),r.getInt(2),r.getLong(3)),
                    boundary,l.id(),stage,slot,boundary));
            if (!expanded && prior.waitMicros>0) return new Reservation(null,prior.waitMicros);
            var t=new Ticket(l,stage,slot,Model.id("t"),Math.incrementExact(prior.max),prior.rejections);
            if ("ALIGN".equals(stage)) {
                var open=sql.queryForObject("""
                    SELECT COUNT(*) FROM sc_shard WHERE job_id=? AND slot_no=? AND winner IS NULL""",
                        Integer.class,l.id(),slot);
                if (open==null || open!=1) throw new Stale("slot is not open");
            }
            exactly(sql.update("""
                INSERT INTO sc_attempt(ticket_id,job_id,epoch,stage,slot_no,attempt_no,state,reserved_at,process_id)
                VALUES(?,?,?,?,?,?,'RESERVED',UTC_TIMESTAMP(6),?)""",
                    t.id(),l.id(),l.epoch(),stage,slot,t.attempt(),l.owner()));
            return new Reservation(t,0);
        });
    }

    /** Revalidate an unsubmitted ticket after releasing speculative local credits. */
    public void resume(Ticket t) {
        valid(t.lease(),() -> {
            match(sql.queryForObject("""
                SELECT COUNT(*) FROM sc_attempt
                WHERE ticket_id=? AND job_id=? AND epoch=? AND stage=? AND slot_no=? AND attempt_no=?
                  AND state='RESERVED' AND accepted_at IS NULL AND started_at IS NULL""",
                    Integer.class,t.id(),t.lease().id(),t.lease().epoch(),t.stage(),t.slot(),t.attempt()),
                    "resume reserved ticket");
            return null;
        });
    }

    public void accepted(Ticket t) {
        valid(t.lease(),() -> { change(t,"RESERVED","ACCEPTED",null); return null; });
    }

    public void start(Ticket t) {
        Lease l=t.lease();
        valid(l,() -> {
            change(t,"ACCEPTED","RUNNING",null);
            match(sql.update("UPDATE sc_job SET state='RUNNING',stage=? "+VALID,
                    t.stage(),l.id(),l.epoch(),l.owner()),"start");
            return null;
        });
    }

    public boolean rejected(Ticket t,boolean closed,int allowance,long delayMicros) {
        Lease l=t.lease();
        return valid(l,() -> {
            boolean retry=!closed && t.rejected()+1<allowance;
            String cause=closed?"POOL_CLOSED":"SATURATED";
            match(sql.update("""
                UPDATE sc_attempt SET state='REJECTED',kind=?,ended_at=UTC_TIMESTAMP(6),
                    retry_at=IF(?,TIMESTAMPADD(MICROSECOND,?,UTC_TIMESTAMP(6)),NULL)
                WHERE ticket_id=? AND job_id=? AND epoch=? AND state='RESERVED'
                    AND accepted_at IS NULL AND started_at IS NULL""",
                    cause,retry,delayMicros,t.id(),l.id(),l.epoch()),"reject");
            if (!retry) terminal(l,closed?cause:"OVERLOADED",t.id(),false);
            return retry;
        });
    }

    public void unstarted(Ticket t) {
        valid(t.lease(),() -> { change(t,"ACCEPTED","UNSTARTED","QUEUE_DRAIN"); return null; });
    }

    public void ok(Ticket t) {
        if (!t.stage().equals("READ") && !t.stage().equals("SCORE") && !t.stage().equals("RESTORE") && !t.stage().equals("RESTORE_PARTS"))
            throw new IllegalArgumentException("Use a coupled publication transaction");
        valid(t.lease(),() -> { change(t,"RUNNING","OK",null); return null; });
    }

    /** No execution after a whole-job retry or terminal transition can use the old fence. */
    public String failure(Lease l,Ticket t,String cause,boolean transientFailure) {
        return valid(l,() -> {
            if (t!=null) {
                if (!l.equals(t.lease())) throw new Stale("foreign failure");
                change(t,"RUNNING","FAILED",cause);
            }
            if (transientFailure && l.failures()<policy.maxFailures()) {
                abandonOthers(l,"CANCELLED","EPOCH_RETRY");
                event(l,"RETRY",t==null?null:t.id(),null);
                long delay=Math.min(2000,100L<<l.failures())*1000;
                match(sql.update("""
                    UPDATE sc_job SET state='RETRY_WAIT',eligible_at=TIMESTAMPADD(MICROSECOND,?,UTC_TIMESTAMP(6)),
                        lease_owner=NULL,lease_until=NULL,row_rev=row_rev+1,failure_count=failure_count+1
                    """+VALID+" AND failure_count=?",delay,l.id(),l.epoch(),l.owner(),l.failures()),"retry");
                return "RETRY_WAIT";
            }
            String code=transientFailure?"INFRA_EXHAUSTED":cause;
            terminal(l,code,t==null?null:t.id(),false);
            return code;
        });
    }

    public void timeout(Lease l,Collection<Ticket> removed) {
        valid(l,() -> {
            for (var t:removed) {
                if (!t.lease().equals(l)) throw new Stale("foreign cancellation");
                change(t,"ACCEPTED","UNSTARTED","QUEUE_DRAIN");
            }
            terminal(l,"TIMEOUT",null,false);
            return null;
        });
    }

    /** Diagnostic read after connection failure. No writes from a stale epoch are necessary. */
    public String status(Ticket t) {
        return db.call(() -> {
            var rows=sql.queryForList("""
                SELECT state FROM sc_attempt WHERE job_id=? AND epoch=? AND ticket_id=?""",
                    String.class,t.lease().id(),t.lease().epoch(),t.id());
            return rows.isEmpty()?"ABSENT":rows.getFirst();
        });
    }
}
