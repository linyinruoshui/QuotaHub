package dev.simcompare.persistence;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.*;

import static dev.simcompare.persistence.Database.*;
import static dev.simcompare.persistence.Model.*;
import static dev.simcompare.persistence.Work.*;

/** Fair, one-job claims. The cursor serializes only admission and is never held over execute(). */
public final class LeaseQueue extends Fenced {
    private final Access heartbeat;
    private final String process;
    private static final String DUE="""
        ((q.state IN ('READY','RETRY_WAIT') AND q.eligible_at<=UTC_TIMESTAMP(6)) OR
         (q.state IN ('LEASED','RUNNING') AND q.lease_until<=UTC_TIMESTAMP(6)))
        """;
    private record Head(String id,String batch,long size) {}

    public LeaseQueue(Database database,Policy policy,Checkpoints hooks,String process) {
        super(database.scheduler,policy,hooks);
        this.heartbeat=database.pulse;
        this.process=process;
    }

    // First filter due work and local owners. The original ENQUEUED.seq remains
    // stable across retries and takeovers. Legacy rows without an event sort before
    // every new arrival, with deterministic input/timestamp/rule tie breakers.
    // Probe events by job. A lookup by event_name for each eligible job can rescan
    // all same-batch arrivals for every candidate while the cursor is held.
    private static String selection(int locals,boolean reserved,boolean constrained) {
        String filter=locals==0?"":" AND q.job_id NOT IN ("+
                String.join(",",Collections.nCopies(locals,"?"))+") ";
        String tail=reserved?" WHERE j.job_id=? ":constrained?" WHERE j.pair_bytes<=? ":"";
        return """
            SELECT j.job_id,j.batch_id,j.pair_bytes
            FROM sc_batch b JOIN sc_job j ON j.job_id=(
                SELECT q.job_id FROM sc_job q
                LEFT JOIN sc_event arrival FORCE INDEX (ix_job_event) ON arrival.job_id=q.job_id AND arrival.event_name='ENQUEUED'
                WHERE q.batch_id=b.batch_id AND
            """+DUE+filter+"""
                ORDER BY arrival.seq,
                    CASE WHEN q.kind='INITIAL' THEN q.item_no ELSE 2147483647 END,
                    q.created_at,q.item_no,q.tolerance_text LIMIT 1)
            """+tail+" ORDER BY b.last_turn,b.created_at,b.batch_id LIMIT 1";
    }

    private Head choose(String reserved,Long capacity,Set<String> local) {
        List<Object> params=new ArrayList<>(local);
        if (reserved!=null) params.add(reserved);
        else if (capacity!=null) params.add(capacity);
        var heads=sql.query(selection(local.size(),reserved!=null,capacity!=null),
                (r,n) -> new Head(r.getString(1),r.getString(2),r.getLong(3)),params.toArray());
        return heads.isEmpty()?null:heads.getFirst();
    }

    public Picked claim(long available,long ceiling,Set<String> local) {
        return db.call(() -> {
            long turn=cursor(db);
            String reserved=sql.queryForObject("SELECT reserved_job FROM sc_dispatch WHERE lane_id=1",String.class);
            Head candidate=reserved==null?null:choose(reserved,null,local);
            boolean hasPriority=candidate!=null;
            if (!hasPriority) candidate=choose(null,null,local);
            if (candidate==null) return null;
            String next=null;
            if (candidate.size>available && candidate.size<=ceiling) {
                if (hasPriority) return null;
                next=candidate.id;
                candidate=choose(null,available,local);
                if (candidate==null) return null;
            }
            String id=candidate.id;
            long rev=locked(sql,id);
            var rows=sql.query("""
                SELECT q.epoch,q.state IN ('LEASED','RUNNING'),q.deadline_at<=UTC_TIMESTAMP(6),q.recoveries
                FROM sc_job q WHERE q.job_id=? AND
                """+DUE,(r,n) -> new Previous(r.getLong(1),r.getBoolean(2),r.getBoolean(3),r.getInt(4)),id);
            if (rows.isEmpty()) return null; // heartbeat or a sibling transition won the lock
            return transition(candidate,rev,one(rows),turn,next,ceiling,DUE);
        });
    }

    private record Previous(long epoch,boolean expired,boolean timedOut,int recoveries) {}
    private record Deadline(Head head,long epoch,long revision,String owner,String state) {}
    private static final String EXPIRED="""
        q.deadline_at IS NOT NULL AND q.deadline_at<=UTC_TIMESTAMP(6) AND
        ((q.state IN ('LEASED','RUNNING') AND q.lease_until<=UTC_TIMESTAMP(6))
           OR q.state='RETRY_WAIT')
        """;
    private static final String EXPIRY_SCAN="""
        SELECT q.job_id,q.batch_id,q.pair_bytes,q.epoch,q.row_rev,q.lease_owner,q.state
        FROM sc_job q WHERE
        """+EXPIRED+" ORDER BY q.deadline_at,q.job_id LIMIT 4";
    private static final String EXPIRY_CHECK="""
        SELECT q.epoch,q.state IN ('LEASED','RUNNING'),q.recoveries
        FROM sc_job q WHERE q.job_id=? AND q.epoch=? AND q.row_rev=?
          AND q.lease_owner <=> ? AND q.state=? AND
        """+EXPIRED;

    /**
     * A read-only shortlist outside the cursor lock. Retest ownership and DB time in
     * a new statement after locking. At most one committed failure, never a Run.
     * A delayed retry may expire before its next eligible_at, but cannot run early.
     */
    public Picked expire() {
        var due=sql.query(EXPIRY_SCAN,(r,n)->new Deadline(
                new Head(r.getString(1),r.getString(2),r.getLong(3)),r.getLong(4),
                r.getLong(5),r.getString(6),r.getString(7)));
        if (due.isEmpty()) return null;
        return db.call(() -> {
            record Cursor(long turn,String reserved) {}
            var cursor=sql.query("SELECT turn_no,reserved_job FROM sc_dispatch WHERE lane_id=1 FOR UPDATE SKIP LOCKED",
                    (r,n)->new Cursor(r.getLong(1),r.getString(2)));
            if (cursor.isEmpty()) return null;
            Cursor current=one(cursor);
            for (var d:due) {
                var h=d.head;
                var rev=sql.queryForList("SELECT row_rev FROM sc_job WHERE job_id=? FOR UPDATE SKIP LOCKED",Long.class,h.id);
                if (rev.isEmpty() || one(rev)!=d.revision) continue;
                if (sql.queryForList("SELECT batch_id FROM sc_batch WHERE batch_id=? FOR UPDATE SKIP LOCKED",
                        String.class,h.batch).isEmpty()) continue;
                var rows=sql.query(EXPIRY_CHECK,(r,n)->new Previous(r.getLong(1),r.getBoolean(2),true,r.getInt(3)),
                        h.id,d.epoch,d.revision,d.owner,d.state);
                if (rows.isEmpty()) continue;
                String keep=h.id.equals(current.reserved) ? null : current.reserved;
                return transition(h,d.revision,one(rows),current.turn,keep,Long.MAX_VALUE,EXPIRED);
            }
            return null;
        });
    }

    /** The dispatch cursor and job row are held until fencing, events and aggregate commit. */
    private Picked transition(Head candidate,long rev,Previous previous,long turn,String next,
                              long ceiling,String eligibility) {
        String id=candidate.id;
        String failure=previous.timedOut?"JOB_DEADLINE":
                previous.expired && previous.recoveries>=policy.maxRecoveries()?"RECOVERY_EXHAUSTED":
                candidate.size>ceiling?"BUDGET_EXCEEDED":null;
        if (previous.expired) {
            sql.update("""
                UPDATE sc_attempt SET state='ABANDONED',kind='OWNER_UNKNOWN',ended_at=UTC_TIMESTAMP(6)
                WHERE job_id=? AND epoch=? AND state IN ('RESERVED','ACCEPTED','RUNNING')""",id,previous.epoch);
        }
        // Ordinary claims share the original deadline, even if no heartbeat will run
        // before it. A deadline-only settlement still needs a live fence until its
        // terminal CAS. Both initial deadline expressions use the same statement clock.
        long leaseMicros=policy.leaseMillis()*1000L;
        match(sql.update("""
            UPDATE sc_job q SET epoch=epoch+1,lease_owner=?,state='LEASED',recoveries=recoveries+?,
                lease_until=IF(?,TIMESTAMPADD(MICROSECOND,?,UTC_TIMESTAMP(6)),
                    LEAST(TIMESTAMPADD(MICROSECOND,?,UTC_TIMESTAMP(6)),
                          COALESCE(deadline_at,TIMESTAMPADD(SECOND,?,UTC_TIMESTAMP(6))))),
                row_rev=row_rev+1,
                deadline_at=COALESCE(deadline_at,TIMESTAMPADD(SECOND,?,UTC_TIMESTAMP(6)))
            WHERE q.job_id=? AND q.epoch=? AND q.row_rev=? AND
            """+eligibility,process,previous.expired && failure==null?1:0,
                previous.timedOut,leaseMicros,leaseMicros,policy.jobSeconds(),policy.jobSeconds(),
                id,previous.epoch,rev),"claim");
        long sequence=advance(db,turn);
        exactly(sql.update("UPDATE sc_dispatch SET reserved_job=? WHERE lane_id=1",next));
        exactly(sql.update("""
            UPDATE sc_batch SET last_turn=?,status=IF(status='PENDING','RUNNING',status)
            WHERE batch_id=?""",sequence,candidate.batch));
        var l=load(id,sequence);
        event(l,"CLAIMED",null,sequence);
        if (previous.expired) event(l,"RECOVERED",null,null);
        if (failure!=null) terminal(l,failure,null,previous.timedOut);
        return new Picked(l,failure);
    }

    private static FileRef file(ResultSet rs,String alias) throws SQLException {
        String name=rs.getString(alias+"_id");
        return name==null?null:new FileRef(name,rs.getString(alias+"_key"),rs.getString(alias+"_hash"),
                rs.getLong(alias+"_size"));
    }

    private Lease load(String id,long sequence) {
        return one(sql.query("""
            SELECT j.*,a.object_key ref_key,a.sha256 ref_hash,a.size_bytes ref_size,
                   b.object_key sim_key,b.sha256 sim_hash,b.size_bytes sim_size,
                   z.snapshot_id,z.object_key snap_key,z.manifest_hash snap_hash,z.size_bytes snap_size,r.report_id
            FROM sc_job j
            LEFT JOIN sc_input a ON j.ref_id=a.file_id LEFT JOIN sc_input b ON j.sim_id=b.file_id
            LEFT JOIN sc_report r ON j.job_id=r.job_id
            LEFT JOIN sc_snapshot z ON z.snapshot_id=COALESCE(j.source_snapshot,r.snapshot_id)
            WHERE j.job_id=?""",(rs,n) -> {
            var snap=rs.getString("snapshot_id");
            var source=snap==null?null:new Pointer(snap,rs.getString("snap_key"),rs.getString("snap_hash"),
                    rs.getLong("snap_size"));
            return new Lease(id,rs.getString("batch_id"),rs.getString("experiment_id"),rs.getString("kind"),
                    rs.getLong("epoch"),process,sequence,rs.getLong("pair_bytes"),rs.getString("tolerance_text"),
                    rs.getInt("shard_keys"),rs.getInt("failure_count"),rs.getString("algorithm_rev"),
                    rs.getString("plan_hash"),rs.getInt("planned"),file(rs,"ref"),file(rs,"sim"),source,
                    rs.getString("report_id"));
        },id));
    }

    /** Independent, bounded control connection. Even before another claimant, expiry is irrevocable. */
    public boolean renew(Lease lease) {
        if (!process.equals(lease.owner())) return false;
        return heartbeat.call(() -> {
            long revision=locked(heartbeat.sql,lease.id());
            return heartbeat.sql.update("""
                UPDATE sc_job SET lease_until=LEAST(deadline_at,TIMESTAMPADD(MICROSECOND,?,UTC_TIMESTAMP(6))),
                    row_rev=row_rev+1
                """+VALID+" AND row_rev=?",policy.leaseMillis()*1000L,lease.id(),lease.epoch(),lease.owner(),revision)==1;
        });
    }
}
