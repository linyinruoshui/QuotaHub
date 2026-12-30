package dev.simcompare.service;

import dev.simcompare.persistence.Work.Lease;
import dev.simcompare.persistence.Work.Ticket;
import io.simcompare.pool.ManagedExecutor;

import java.util.*;
import java.util.concurrent.atomic.AtomicLong;

/** Single reader. The producer-side growth watermark coalesces bursts without losing ordering. */
final class DispatchLane {
    static final class Run {
        final Lease lease;
        final Pipeline flow;
        int held;
        volatile boolean stopped;
        Run(Lease lease,Pipeline flow) { this.lease=lease; this.flow=flow; }
    }
    static final class Step {
        final Run run;
        final String stage;
        final int slot;
        // A changed growth generation may invalidate admission after the DB
        // commit. Reuse the unsubmitted ticket, never the old lease authority.
        Ticket pending;
        long eligibleAt;
        long rejectedAt=-1,registeredAt=-1,consumedAt=-1,refusalSequence=-1;
        boolean expanded() { return consumedAt>=0; }
        String provenance(String reason) {
            return " reason="+reason+" refusalSequence="+refusalSequence+" refusalGeneration="+rejectedAt+
                    " registeredGeneration="+registeredAt+" consumedGeneration="+consumedAt;
        }
        Step(Run run,String stage,int slot) { this.run=run; this.stage=stage; this.slot=slot; }
        String batch() { return run.lease.batch(); }
    }

    final ManagedExecutor pool;
    final String name;
    final Credits credits;
    private final LinkedHashMap<String,ArrayDeque<Step>> ring=new LinkedHashMap<>();
    private final AtomicLong growth=new AtomicLong();
    long submitted,accepted,rejected,started,removed,exited,revoked;
    int peak;
    DispatchLane(ManagedExecutor pool,int total,int batch) {
        this.pool=pool;
        name=pool.spec().poolId();
        credits=new Credits(total,batch);
    }
    void growth(long version) {
        if (version>0 && version<=pool.generation()) growth.accumulateAndGet(version,Math::max);
    }

    void offer(Step step) {
        ring.computeIfAbsent(step.batch(),ignored -> new ArrayDeque<>()).addLast(step);
    }
    void cancel(Run run) {
        var tasks=ring.get(run.lease.batch());
        if (tasks!=null) {
            tasks.removeIf(s -> s.run==run);
            if (tasks.isEmpty()) ring.remove(run.lease.batch());
        }
    }
    Step eligible(long now) {
        long version=growth.get();
        for (var q:ring.values()) {
            Step s=q.getFirst();
            if (s.run.stopped || !credits.available(s.batch())) continue;
            s.consumedAt=-1;
            if (s.eligibleAt==0 || s.eligibleAt-now<=0) return s;
            // Keep the original timer armed while a new worker is still waiting to dequeue.
            // Restored business work and unmarked exceptions cannot use local growth.
            if (s.rejectedAt>=0) {
                s.consumedAt=pool.replayGeneration(s.rejectedAt,version);
                if (s.expanded()) return s;
            }
        }
        return null;
    }
    long waitNanos(long now,long cap) {
        for (var q:ring.values()) {
            Step s=q.getFirst();
            if (credits.available(s.batch()) && s.eligibleAt!=0)
                cap=Math.min(cap,Math.max(0,s.eligibleAt-now));
        }
        return cap;
    }
    void reserve(Step s) {
        peak=Math.max(peak,credits.claim(s.batch()));
        s.run.held++;
    }
    void accepted(Step s) {
        var q=ring.remove(s.batch());
        if (q.removeFirst()!=s) throw new IllegalStateException("FIFO");
        if (!q.isEmpty()) ring.put(s.batch(),q);
        accepted++;
    }
    void release(Step s) {
        credits.release(s.batch());
        if (--s.run.held<0) throw new IllegalStateException("Negative held credits");
    }
    String totals() {
        return "pool="+name+" submitted="+submitted+" accepted="+accepted+" rejected="+rejected+
                " started="+started+" removed="+removed+" exited="+exited+" revoked="+revoked+
                " reserved="+credits.reserved()+" released="+credits.released()+" held="+credits.used()+
                " peak="+peak+" poolRefusals="+pool.rejectionCount();
    }
    void verify() {
        if (!ring.isEmpty() || !credits.empty() || submitted!=accepted+rejected || accepted!=started+removed
                || started!=exited || credits.reserved()!=submitted+revoked || pool.rejectionCount()!=rejected)
            throw new IllegalStateException("Unbalanced lane "+totals());
    }
}
