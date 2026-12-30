package dev.simcompare.persistence;

import dev.simcompare.persistence.Work.*;
import java.util.Set;

public class FenceBoundaryProbe {
    static void check(boolean value,String hint) { if (!value) throw new AssertionError(hint); }
    static Picked pick(LeaseQueue q) { return q.claim(4096,4096,Set.of()); }
    public static void main(String[] args) throws Exception {
        for (String mode:new String[]{"active","expired","deferred","recovered"}) {
            try (var db=new Database(args[0],args[1])) {
                var policy=new Policy(15000,4000,5,3,3);
                var a=new LeaseQueue(db,policy,Checkpoints.NONE,"a");
                var b=new LeaseQueue(db,policy,Checkpoints.NONE,"b");
                var first=pick(a).lease();
                var m=db.metadata;
                var snap=m.run("SELECT lease_until<=deadline_at AS capped, deadline_at AS d FROM sc_job").get(0);
                check(snap.get("capped").asInt()==1,"unbounded initial claim");
                check(a.renew(first),"lease must be live for original worker");
                if("deferred".equals(mode)) {
                    var attempts=new Attempts(db,policy,Checkpoints.NONE);
                    check(attempts.failure(first,null,"INFRA",true).equals("RETRY_WAIT"),"not deferred");
                    m.run("UPDATE sc_job SET eligible_at=UTC_TIMESTAMP(6)+10000000,deadline_at=UTC_TIMESTAMP(6)-1");
                    check(pick(b)==null,"deferred ran early");
                } else if("recovered".equals(mode)) {
                    m.run("UPDATE sc_job SET lease_until=UTC_TIMESTAMP(6)-1");
                    var second=pick(b).lease();
                    check(second.epoch()==first.epoch()+1,"no takeover");
                    var now=m.run("SELECT lease_until=deadline_at AS capped,deadline_at AS d FROM sc_job").get(0);
                    check(now.get("capped").asInt()==1 && snap.get("d").equals(now.get("d")),"unexpected extension");
                    check(!a.renew(first),"recovered worker renewed by old claimant");
                    m.run("UPDATE sc_job SET lease_until=UTC_TIMESTAMP(6)-1,deadline_at=UTC_TIMESTAMP(6)-1");
                } else {
                    m.run("UPDATE sc_job SET deadline_at=UTC_TIMESTAMP(6)-1");
                    check(!a.renew(first),"heartbeat extended legacy lease");
                    check(b.expire()==null && pick(b)==null,"preempted active lease");
                    m.run("UPDATE sc_job SET lease_until=UTC_TIMESTAMP(6)-1");
                }
                var settled="active".equals(mode)?pick(b):b.expire();
                check(settled!=null && "JOB_DEADLINE".equals(settled.immediateFailure()),"missed deadline settlement");
                check(b.expire()==null && pick(b)==null,"duplicate settlement");
                var result=m.run("SELECT (SELECT COUNT(*) FROM sc_event WHERE event_name='JOB_TERMINAL') AS terminals,"+
                    " (SELECT fail_count FROM sc_batch) AS failures,lease_until IS NULL AND lease_owner IS NULL AS cleared FROM sc_job").get(0);
                check(result.get("terminals").asInt()==1 && result.get("failures").asInt()==1 && result.get("cleared").asInt()==1,"wrong final state");
                System.out.println(mode+" PASS "+result);
            }
        }
    }
}
