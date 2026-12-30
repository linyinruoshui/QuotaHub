package dev.simcompare.persistence;

import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static dev.simcompare.persistence.Database.*;
import static dev.simcompare.persistence.Model.*;
import static dev.simcompare.persistence.Work.*;

/** Winners, attempts, events and job transitions are coupled. Physical writes have already finished. */
public final class Publications extends Fenced {
    public Publications(Database database,Policy policy,Checkpoints hooks) {
        super(database.scheduler,policy,hooks);
    }

    /** Bounded complete plan; no lazy cursor over file I/O. */
    public List<Slot> slots(Lease l) {
        var slots=sql.query("""
            SELECT slot_no,channel_name,ordinal_no,frames_hash,winner,part_key,part_sha FROM sc_shard
            WHERE job_id=? ORDER BY slot_no LIMIT 8193""",
                (r,n) -> new Slot(r.getInt(1),r.getString(2),r.getInt(3),r.getString(4),
                        r.getString(5),r.getString(6),r.getString(7)),l.id());
        if (slots.size()!=l.planned() || slots.size()>8192) throw new Integrity("plan size");
        return List.copyOf(slots);
    }

    public void seal(Ticket t,Plan plan) {
        Lease l=t.lease();
        if (plan.slots().isEmpty() || plan.slots().size()>8192) throw new Integrity("invalid plan");
        valid(l,() -> {
            if (l.hash()!=null) {
                if (!l.hash().equals(plan.hash()) || l.planned()!=plan.slots().size()
                        || !slots(l).equals(plan.slots())) throw new Integrity("persisted plan mismatch");
            } else {
                var rows=new ArrayList<Object[]>();
                for (Slot slot:plan.slots()) {
                    if (slot.index()!=rows.size() || slot.winner()!=null) throw new Integrity("plan key");
                    rows.add(new Object[]{l.id(),slot.index(),slot.channel(),slot.ordinal(),slot.framesHash()});
                }
                int[] count=sql.batchUpdate("""
                    INSERT INTO sc_shard(job_id,slot_no,channel_name,ordinal_no,frames_hash) VALUES(?,?,?,?,?)""",rows);
                if (count.length!=rows.size() || Arrays.stream(count).anyMatch(n -> n!=1 && n!=Statement.SUCCESS_NO_INFO))
                    throw new Integrity("incomplete seal");
                match(sql.update("UPDATE sc_job SET plan_hash=?,planned=? "+VALID+" AND plan_hash IS NULL AND planned=0",
                        plan.hash(),rows.size(),l.id(),l.epoch(),l.owner()),"plan");
            }
            change(t,"RUNNING","OK",null);
            event(l,"PLAN_READY",t.id(),null);
            return null;
        });
    }

    public void flush(Ticket io,String planHash,List<Slice> slices) {
        Lease l=io.lease();
        if (!"FLUSH".equals(io.stage()) || slices.isEmpty()) throw new Integrity("empty write batch");
        valid(l,() -> {
            change(io,"RUNNING","OK",null);
            for (var slice:slices) {
                var t=slice.source();
                var part=slice.object();
                if (!l.equals(t.lease()) || !"ALIGN".equals(t.stage())) throw new Integrity("foreign slice");
                change(t,"RUNNING","OK",null);
                match(sql.update("""
                    UPDATE sc_shard s JOIN sc_job j ON s.job_id=j.job_id
                    SET s.winner=?,s.part_key=?,s.part_sha=?
                    WHERE s.job_id=? AND s.slot_no=? AND s.frames_hash=? AND j.plan_hash=? AND s.winner IS NULL""",
                        t.id(),part.key(),part.hash(),l.id(),t.slot(),slice.framesHash(),planHash),"slot");
                hooks.hit("PART_TX",l.id(),t.id(),t.slot());
            }
            return null;
        });
    }

    public void merged(Ticket t,Plan plan) {
        Lease l=t.lease();
        valid(l,() -> {
            match(sql.update("UPDATE sc_job SET merged=planned "+VALID+"""
                AND planned=? AND plan_hash=? AND planned=(SELECT COUNT(*) FROM sc_shard
                    WHERE job_id=? AND winner IS NOT NULL)""",
                    l.id(),l.epoch(),l.owner(),plan.slots().size(),plan.hash(),l.id()),"merge");
            change(t,"RUNNING","OK",null);
            return null;
        });
    }

    public void snapshot(Ticket t,String snapshot,String report,ObjectRef object) {
        Lease l=t.lease();
        valid(l,() -> {
            change(t,"RUNNING","OK",null);
            match(sql.update("""
                INSERT INTO sc_snapshot(snapshot_id,job_id,winner,object_key,manifest_hash,created_at,size_bytes)
                SELECT ?,job_id,?,?,?,UTC_TIMESTAMP(6),? FROM sc_job WHERE job_id=? AND kind='INITIAL'
                    AND planned>0 AND merged=planned AND plan_hash IS NOT NULL""",
                    snapshot,t.id(),object.key(),object.hash(),object.bytes(),l.id()),"snapshot");
            Requests.insertReport(sql,report,snapshot,l.id(),rule(l.tolerance()));
            event(l,"SNAPSHOT",t.id(),null);
            hooks.hit("SNAPSHOT_TX",l.id(),t.id(),-1);
            return null;
        });
    }

    public void report(Ticket t,String report,String snapshot,ObjectRef object) {
        Lease l=t.lease();
        valid(l,() -> {
            change(t,"RUNNING","OK",null);
            match(sql.update("""
                UPDATE sc_report SET winner=?,object_key=?,manifest_hash=?,published_at=UTC_TIMESTAMP(6),status='SUCCEEDED'
                WHERE report_id=? AND job_id=? AND snapshot_id=? AND rule_hash=? AND winner IS NULL AND status='PENDING'""",
                    t.id(),object.key(),object.hash(),report,l.id(),snapshot,rule(l.tolerance())),"report");
            terminal(l,"OK",t.id(),false);
            hooks.hit("REPORT_TX",l.id(),t.id(),-1);
            return null;
        });
    }

    /** Read-only authority in a NEW transaction, including after a committed response was lost. */
    public boolean confirmed(Ticket t,ObjectRef object) {
        return db.call(() -> {
            var rows=sql.query("""
                SELECT t.state,
                  CASE t.stage WHEN 'ALIGN' THEN h.winner WHEN 'SNAPSHOT' THEN s.winner WHEN 'REPORT' THEN r.winner END,
                  CASE t.stage WHEN 'ALIGN' THEN h.part_sha WHEN 'SNAPSHOT' THEN s.manifest_hash WHEN 'REPORT' THEN r.manifest_hash END,
                  CASE t.stage WHEN 'ALIGN' THEN h.part_key WHEN 'SNAPSHOT' THEN s.object_key WHEN 'REPORT' THEN r.object_key END
                FROM sc_attempt t LEFT JOIN sc_shard h ON h.winner=t.ticket_id
                LEFT JOIN sc_snapshot s ON s.winner=t.ticket_id LEFT JOIN sc_report r ON r.winner=t.ticket_id
                WHERE t.ticket_id=? AND t.job_id=? AND t.epoch=? AND t.stage=? AND t.slot_no=?""",
                    (rs,n) -> "OK".equals(rs.getString(1)) && (object==null
                            || (t.id().equals(rs.getString(2)) && object.hash().equals(rs.getString(3))
                                && object.key().equals(rs.getString(4)))),
                    t.id(),t.lease().id(),t.lease().epoch(),t.stage(),t.slot());
            return rows.size()==1 && rows.getFirst();
        });
    }
}
