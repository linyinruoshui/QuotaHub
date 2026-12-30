package dev.simcompare.service;

import dev.simcompare.persistence.*;
import dev.simcompare.persistence.Work.*;
import dev.simcompare.service.DispatchLane.Run;
import dev.simcompare.service.DispatchLane.Step;
import io.simcompare.pool.ManagedExecutor;
import io.simcompare.pool.PoolRegistry;
import org.springframework.dao.DataAccessException;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.LockSupport;

import static java.util.concurrent.TimeUnit.*;

/**
 * One process, one coordinator, two fixed queues. Workers may start before execute returns, but
 * cannot start business work until the ACCEPTED commit is known. Only this thread mutates rings,
 * job membership and credits. The heartbeat thread owns no local admission state.
 */
final class Resident implements AutoCloseable, ManagedExecutor.CloseOwner {
    private final PoolRegistry registry;
    private final String owner=UUID.randomUUID().toString();
    private final GateAuth auth;
    private final LeaseQueue queue;
    private final Attempts attempts;
    private final Pipeline.Factory factory;
    private final Checkpoints hooks;
    private final Limits limits;
    private final EventJournal log;
    private final Heartbeats heartbeats;
    private final Thread coordinator;
    private final DispatchLane io,compute;
    private final List<DispatchLane> lanes;
    private final Map<String,Run> active=new LinkedHashMap<>();
    private final Set<Execution> accepted=Collections.newSetFromMap(new IdentityHashMap<>());
    // At most one outcome per execution and one lease-loss signal per active run.
    private final Queue<Message> mail=new ConcurrentLinkedQueue<>();
    private final AtomicBoolean closed=new AtomicBoolean(), urgent=new AtomicBoolean();
    private volatile long end=Long.MAX_VALUE;
    private volatile Throwable problem;
    private long bytes,peakBytes,nextClaim,nextExpiry;
    private int peakJobs;
    private boolean forced;

    private sealed interface Message {}
    private record Lost(Lease lease) implements Message {}
    private record Returned(Execution execution,boolean removed,boolean began,Object result,Throwable error)
            implements Message {}

    Resident(PoolRegistry registry,GateAuth auth,Database database,Pipeline.Factory factory,
             Checkpoints hooks,Limits limits,Policy policy,Path journal) throws IOException {
        this.registry=registry; this.auth=auth; this.hooks=hooks;
        this.factory=factory; this.limits=limits;
        queue=new LeaseQueue(database,policy,hooks,owner);
        attempts=new Attempts(database,policy,hooks);
        io=new DispatchLane(registry.require("io"),limits.ioGlobal(),limits.ioPerBatch());
        compute=new DispatchLane(registry.require("compute"),limits.computeGlobal(),limits.computePerBatch());
        lanes=List.of(io,compute);
        log=new EventJournal(journal,owner);
        coordinator=Thread.ofPlatform().name("sc-owner").unstarted(this::run);
        heartbeats=new Heartbeats(queue,hooks,log,coordinator,policy,l -> send(new Lost(l)));
        boolean bound=false;
        try {
            registry.bindOwner(this,io.pool,compute.pool);
            bound=true;
            for (var lane:lanes) snapshot("POOL_OPEN",lane);
            coordinator.start();
        } catch (RuntimeException | Error failure) {
            if (bound) {
                io.pool.shutdownNow(); compute.pool.shutdownNow();
                registry.afterExit(this,log::close,io.pool,compute.pool);
            } else log.close();
            throw failure;
        }
    }

    private void send(Message event) { mail.add(event); LockSupport.unpark(coordinator); }
    void drain() {
        auth.stopAdmission();
        if (closed.compareAndSet(false,true)) {
            end=System.nanoTime()+limits.drainTimeout().toNanos();
            log.system("DRAIN","admission=closed");
        }
        LockSupport.unpark(coordinator);
    }
    @Override public void requestStop() {
        auth.stopAdmission(); closed.set(true); urgent.set(true);
        LockSupport.unpark(coordinator);
    }
    @Override public void neverStarted(Runnable work) {
        if (work instanceof Execution e && e.resident()==this) {
            e.release(false);
            send(new Returned(e,true,false,null,null));
        }
    }
    @Override public void capacityIncreased(ManagedExecutor source,long generation) {
        for (var lane:lanes) if (lane.pool==source) {
            lane.growth(generation);
            LockSupport.unpark(coordinator);
        }
    }
    private void snapshot(String event,DispatchLane lane) {
        log.system(event,lane.pool.view()+" executor="+System.identityHashCode(lane.pool)
                +" queue="+System.identityHashCode(lane.pool.getQueue())+" generation="+lane.pool.generation());
    }

    private final class Execution implements Runnable {
        final Ticket t;
        final Step step;
        final DispatchLane lane;
        final CountDownLatch gate=new CountDownLatch(1);
        private final AtomicBoolean handedOff=new AtomicBoolean();
        private volatile boolean grant;

        Execution(Ticket t,Step step,DispatchLane lane) { this.t=t; this.step=step; this.lane=lane; }
        Resident resident() { return Resident.this; }

        // Only this ticket's worker can race its execute record. The pool gate
        // has already been released when the journal is written. In particular
        // no JDBC call or latch wait occurs under this private handoff monitor.
        synchronized boolean submitGrowth() {
            if (!lane.pool.tryGrowthReplay(this,step.rejectedAt,step.consumedAt)) return false;
            log.ticket("EXECUTE",t,"growth="+step.consumedAt);
            return true;
        }

        private synchronized void recordStart() {
            log.ticket("START_LOCAL",t,"owned="+lane.pool.owns(Thread.currentThread()));
        }

        void release(boolean allowed) {
            if (handedOff.compareAndSet(false,true)) { grant=allowed; gate.countDown(); }
        }
        @Override public void run() {
            Object value=null;
            Throwable failure=null;
            boolean began=false;
            // A take has now happened (or a worker was added). Coalesced permit only,
            // with no user callback, lock or storage operation on the wake-up path.
            LockSupport.unpark(coordinator);
            recordStart();
            try {
                if (!gate.await(5,SECONDS) || !grant || step.run.stopped || urgent.get())
                    throw new CancellationException("start not authorized");
                attempts.start(t);
                began=true;
                log.ticket("START",t,"");
                hooks.hit("START_"+t.stage(),t.lease().id(),t.id(),t.slot());
                if (step.run.stopped || urgent.get() || Thread.currentThread().isInterrupted())
                    throw new CancellationException("job cancelled");
                value=step.run.flow.execute(t);
                hooks.hit("WRITTEN_"+t.stage(),t.lease().id(),t.id(),t.slot());
            } catch (Throwable error) {
                failure=error;
                if (error instanceof InterruptedException) Thread.currentThread().interrupt();
            } finally {
                log.ticket("RETURN",t,failure==null?"ok":failure.getClass().getSimpleName());
                send(new Returned(this,false,began,value,failure));
            }
        }
    }

    private void run() {
        try {
            heartbeats.start();
            while (true) {
                heartbeats.pulse();
                if (urgent.get() || (closed.get() && System.nanoTime()-end>=0)) { force(); break; }
                for (int i=0;i<64 && !urgent.get();i++) {
                    Message event=mail.poll();
                    if (event==null) break;
                    if (event instanceof Lost l) lost(l.lease());
                    else returned((Returned)event);
                }
                if (closed.get() && active.isEmpty()) break;
                if (urgent.get()) continue;
                expire();
                boolean progress=admit();
                if (!urgent.get()) progress |= dispatch(io);
                if (!urgent.get()) progress |= dispatch(compute);
                if (!progress && mail.isEmpty()) {
                    long now=System.nanoTime();
                    long cap=io.waitNanos(now,compute.waitNanos(now,MILLISECONDS.toNanos(25)));
                    if (cap>0) LockSupport.parkNanos(cap);
                }
            }
        } catch (Throwable failure) {
            problem=failure;
            log.system("OWNER_ERROR",failure.getClass().getName());
            System.getLogger(getClass().getName()).log(System.Logger.Level.ERROR,"Owner stopped",failure);
            requestStop();
            force();
        } finally {
            heartbeats.close();
            for (var lane:lanes) lane.pool.shutdown();
            long deadline=System.nanoTime()+SECONDS.toNanos(2);
            for (var lane:lanes) {
                try { lane.pool.awaitTermination(Math.max(0,deadline-System.nanoTime()),NANOSECONDS); }
                catch (InterruptedException interrupted) { Thread.currentThread().interrupt(); }
            }
            registry.afterExit(this,this::settleAfterExit,io.pool,compute.pool);
        }
    }

    // Independent of local admission, byte budgets and worker returns. Only the
    // scheduling connection is used. The heartbeat loop never performs this scan.
    private void expire() {
        if (closed.get() || !hooks.permitted("CLAIM") || System.nanoTime()-nextExpiry<0) return;
        Picked ended;
        try {
            ended=queue.expire();
        } catch (RuntimeException unavailable) {
            nextExpiry=System.nanoTime()+MILLISECONDS.toNanos(300);
            log.system("EXPIRY_DB_ERROR",unavailable.getClass().getSimpleName());
            return;
        }
        nextExpiry=System.nanoTime()+MILLISECONDS.toNanos(100);
        if (ended==null) return;
        Lease terminal=ended.lease();
        log.job("CLAIM_FAILED",terminal,"turn="+terminal.turn()+" code="+ended.immediateFailure()+" expiry=true");
        Run old=active.get(terminal.id());
        if (old!=null && old.lease.epoch()<terminal.epoch()) retire(old,"JOB_DEADLINE");
    }

    private boolean admit() {
        if (closed.get() || active.size()>=limits.activeJobs() || System.nanoTime()-nextClaim<0
                || !hooks.permitted("CLAIM")) return false;
        Picked picked;
        try {
            picked=queue.claim(limits.activeBytes()-bytes,limits.activeBytes(),active.keySet());
        } catch (RuntimeException failed) {
            nextClaim=System.nanoTime()+MILLISECONDS.toNanos(300);
            log.system("CLAIM_DB_ERROR",failed.getClass().getSimpleName());
            return false;
        }
        if (picked==null) {
            nextClaim=System.nanoTime()+MILLISECONDS.toNanos(40);
            return false;
        }
        var l=picked.lease();
        if (picked.immediateFailure()!=null) {
            log.job("CLAIM_FAILED",l,"turn="+l.turn()+" code="+picked.immediateFailure());
            return true;
        }
        Run run=new Run(l,factory.begin(l));
        if (active.putIfAbsent(l.id(),run)!=null) throw new IllegalStateException("duplicate local admission");
        bytes=Math.addExact(bytes,l.bytes());
        if (bytes>limits.activeBytes()) throw new IllegalStateException("byte budget");
        peakJobs=Math.max(peakJobs,active.size());
        peakBytes=Math.max(peakBytes,bytes);
        log.job("CLAIM",l,"turn="+l.turn()+" active="+active.size()+" bytes="+bytes+" cost="+l.bytes());
        heartbeats.add(l);
        hooks.claimed(l);
        hooks.hit("CLAIMED",l.id());
        offer(run,run.flow.first(),-1);
        return true;
    }

    private void offer(Run run,String stage,int slot) {
        if (run.stopped) throw new IllegalStateException("post-terminal enqueue");
        DispatchLane lane=Pipeline.pool(stage).equals("io")?io:compute;
        lane.offer(new Step(run,stage,slot));
        log.write("READY",run.lease,null,stage,slot,lane.name,"");
    }

    private boolean dispatch(DispatchLane lane) {
        Step step=lane.eligible(System.nanoTime());
        if (step==null || urgent.get()) return false;
        Run run=step.run;
        Lease l=run.lease;
        boolean resumed=step.pending!=null;
        if (!resumed && step.expanded()) hooks.hit("GROWTH_SELECTED_"+step.stage,l.id(),"",step.slot);
        Ticket t;
        try {
            if (resumed) {
                t=step.pending;
                attempts.resume(t);
            } else {
                Reservation reservation=attempts.reserve(l,step.stage,step.slot,step.expanded());
                if (reservation.ticket()==null) {
                    step.eligibleAt=System.nanoTime()+MICROSECONDS.toNanos(reservation.waitMicros());
                    log.write("PERSISTED_WAIT",l,null,step.stage,step.slot,lane.name,"us="+reservation.waitMicros());
                    return false;
                }
                t=reservation.ticket();
            }
        } catch (RuntimeException failure) {
            fenceError(run,resumed?"resume":"reserve",failure);
            return true;
        }
        if (!resumed) hooks.submitted(t);
        step.pending=null;
        var execution=new Execution(t,step,lane);
        lane.reserve(step);
        log.ticket(resumed?"RESUME_RESERVED":"RESERVE",t,"held="+lane.credits.used()+" batchHeld="+lane.credits.held(l.batch())+
                " expanded="+step.expanded()+" refusals="+t.rejected()+" bytes="+bytes+
                step.provenance(step.expanded()?"GROWTH":step.eligibleAt!=0?"TIMER":"READY"));
        if (!resumed) hooks.hit("PRE_EXECUTE_"+t.stage(),l.id(),t.id(),t.slot());
        boolean growth=step.expanded();
        try {
            if (growth) {
                if (!execution.submitGrowth()) {
                    // Still RESERVED in the DB. No execute, refusal, rotation, or
                    // new retry timer. A stop/lease loss fences this ticket too.
                    step.pending=t;
                    lane.revoked++;
                    lane.release(step);
                    log.ticket("GROWTH_DEFERRED",t,"held="+lane.credits.used()+
                            " batchHeld="+lane.credits.held(l.batch())+
                            " selected="+step.consumedAt+" current="+lane.pool.generation());
                    step.consumedAt=-1;
                    return true;
                }
            } else {
                log.ticket("EXECUTE",t,"");
                lane.pool.execute(execution);
            }
            lane.submitted++;
            step.consumedAt=-1;
        } catch (RejectedExecutionException saturation) {
            lane.submitted++;
            if (growth) log.ticket("EXECUTE",t,"growth="+step.consumedAt);
            step.consumedAt=-1;
            var stamp=lane.pool.refusal(saturation,execution);
            step.registeredAt=lane.pool.generation();
            step.rejectedAt=stamp==null ? -1 : stamp.generation();
            step.refusalSequence=stamp==null ? -1 : stamp.sequence();
            boolean closed=stamp==null ? lane.pool.isShutdown() : stamp.closed();
            lane.rejected++;
            release(execution,"REJECTED");
            long delay=limits.delay(t.rejected()+1);
            log.ticket("REJECTED",t,"closed="+closed+" generation="+step.rejectedAt+" delayNs="+delay+
                    step.provenance(stamp==null?"UNSTAMPED":closed?"POOL_CLOSED":"SATURATED"));
            snapshot("POOL_REJECT",lane);
            try {
                boolean retry=attempts.rejected(t,closed,limits.attempts(),Math.max(1,NANOSECONDS.toMicros(delay)));
                log.ticket("DB_REJECTED",t,"retry="+retry);
                if (retry) {
                    step.eligibleAt=System.nanoTime()+delay;
                    hooks.hit("REJECTED_"+t.stage(),l.id(),t.id(),t.slot());
                } else retire(run,closed?"POOL_CLOSED":"OVERLOADED");
            } catch (RuntimeException failure) { fenceError(run,"refusal",failure); }
            return true;
        } catch (RuntimeException fault) {
            lane.revoked++;
            release(execution,"REVOKED");
            fail(run,null,"SUBMISSION_ERROR",true);
            return true;
        }
        lane.accepted(step);
        accepted.add(execution);
        log.ticket("ACCEPTED",t,"queued="+lane.pool.getQueue().size());
        boolean release=false;
        try {
            hooks.hit("EXECUTED_"+t.stage(),l.id(),t.id(),t.slot());
            attempts.accepted(t);
            log.ticket("DB_ACCEPTED",t,"");
            release=true;
        } catch (RuntimeException fault) {
            try {
                String observed=attempts.status(t);
                log.ticket("ACCEPT_LOOKUP",t,observed);
                if ("ACCEPTED".equals(observed)) release=true;
                else fenceError(run,"accept",fault);
            } catch (RuntimeException unavailable) { fenceError(run,"accept_unknown",unavailable); }
        } finally { execution.release(release); }
        return true;
    }

    private void returned(Returned done) {
        Execution e=done.execution;
        if (!accepted.remove(e)) {
            log.ticket("DUPLICATE_RETURN",e.t,"ignored");
            return;
        }
        Run run=e.step.run;
        if (done.removed) e.lane.removed++;
        else { e.lane.started++; e.lane.exited++; }
        release(e,done.removed?"UNSTARTED":"EXIT");
        if (run.stopped || forced || urgent.get()) {
            log.ticket("LATE",e.t,"no_publication");
            collect(run);
            return;
        }
        if (done.removed) {
            try { attempts.unstarted(e.t); }
            catch (RuntimeException stale) { fenceError(run,"remove",stale); return; }
            fail(run,null,"POOL_CLOSED",false);
            return;
        }
        var t=e.t;
        if (done.error!=null) {
            if (done.error instanceof Stale) { fenceError(run,"start",done.error); return; }
            String code=code(t,done.error);
            log.ticket("TASK_ERROR",t,"code="+code+" error="+done.error.getClass().getSimpleName());
            fail(run,done.began?t:null,code,"INFRA".equals(code));
            return;
        }
        if (t.stage().equals("ALIGN")) {
            log.ticket("CPU_RESULT",t,"awaiting_io");
            run.flow.advance(t,done.result,(stage,slot)->offer(run,stage,slot));
            return;
        }
        try {
            run.flow.commit(t,done.result);
            hooks.hit("ACK_"+t.stage(),t.lease().id(),t.id(),t.slot());
        } catch (Stale stale) {
            log.ticket("CAS_MISS",t,"commit");
            hooks.hit("STALE_"+t.stage(),t.lease().id(),t.id(),t.slot());
            retire(run,"STALE");
            return;
        } catch (RuntimeException uncertain) {
            // Only a fresh transaction may resolve the publication. Never infer commit from a file.
            boolean won;
            try { won=run.flow.confirmed(t,done.result); }
            catch (RuntimeException unavailable) { fenceError(run,"unknown_commit",unavailable); return; }
            log.ticket("CONFIRMED",t,"winner="+won+" cause="+uncertain.getClass().getSimpleName());
            if (!won) {
                boolean corrupt=uncertain instanceof Integrity;
                fail(run,t,corrupt?"INTEGRITY_ERROR":"INFRA",!corrupt);
                return;
            }
        }
        if (done.result instanceof DurableFlow.Flushed f)
            for (var slice:f.slices()) log.ticket("DB_OK",slice.source(),"flush="+t.id());
        log.ticket("DB_OK",t,"");
        if (t.stage().equals("REPORT")) { retire(run,"SUCCEEDED"); return; }
        try {
            run.flow.advance(t,done.result,(stage,slot)->offer(run,stage,slot));
        } catch (RuntimeException invalid) {
            fail(run,null,"INTEGRITY_ERROR",false);
        }
    }

    private String code(Ticket ticket,Throwable failure) {
        if (failure instanceof ObjectStore.Corrupt || failure instanceof Integrity) return "INTEGRITY_ERROR";
        if (failure instanceof IOException || failure instanceof DataAccessException
                || failure instanceof CancellationException || failure instanceof InterruptedException) return "INFRA";
        if (failure instanceof IllegalArgumentException) {
            if (ticket.stage().equals("READ") || ticket.stage().equals("PLAN")) return "ALIGN_ERROR";
            if (ticket.stage().equals("SCORE")) return "SCORE_ERROR";
        }
        return "SYSTEM_ERROR";
    }
    private void release(Execution e,String reason) {
        e.lane.release(e.step);
        log.ticket("RELEASE",e.t,"why="+reason+" held="+e.lane.credits.used()+
                " batchHeld="+e.lane.credits.held(e.t.lease().batch()));
    }

    private void fail(Run run,Ticket t,String code,boolean retry) {
        if (run.stopped) return;
        try { retire(run,attempts.failure(run.lease,t,code,retry)); }
        catch (RuntimeException failure) { fenceError(run,"fail",failure); }
    }
    private void lost(Lease lease) {
        Run run=active.get(lease.id());
        if (run!=null && run.lease==lease && !run.stopped) retire(run,"LEASE_LOST");
    }
    private void fenceError(Run run,String phase,Throwable fault) {
        boolean stale=fault instanceof Stale;
        log.job(stale?"CAS_MISS":"DB_UNAVAILABLE",run.lease,"phase="+phase+" type="+fault.getClass().getName());
        if (!stale) nextClaim=System.nanoTime()+MILLISECONDS.toNanos(300);
        // Relinquish renewal and execution. A committed attempt with unknown outcome is recovered by lease expiry.
        retire(run,stale?"STALE":"AWAIT_RECOVERY");
    }
    private void retire(Run run,String reason) {
        if (!run.stopped) {
            run.stopped=true;
            heartbeats.remove(run.lease);
            for (var lane:lanes) lane.cancel(run);
            log.job("RETIRE",run.lease,"reason="+reason+" outstanding="+run.held);
        }
        collect(run);
    }
    private void collect(Run run) {
        if (run.stopped && run.held==0 && active.remove(run.lease.id(),run)) {
            bytes=Math.subtractExact(bytes,run.lease.bytes());
            if (bytes<0) throw new IllegalStateException("negative bytes");
            log.job("RECLAIM",run.lease,"bytes="+bytes+" active="+active.size());
            if (!closed.get()) nextClaim=0;
        }
    }

    private void force() {
        if (forced) return;
        forced=true;
        requestStop();
        log.system("DEADLINE","active="+active.size()+" bytes="+bytes+" accepted="+accepted.size()+
                " io="+io.credits.used()+" compute="+compute.credits.used());
        for (var lane:lanes) {
            snapshot("POOL_CUTOFF",lane);
            lane.pool.shutdownNow();
        }
        List<Returned> known=new ArrayList<>();
        Map<Run,Collection<Ticket>> removed=new IdentityHashMap<>();
        for (Message e;(e=mail.poll())!=null;) {
            if (e instanceof Returned r) {
                known.add(r);
                if (r.removed && accepted.contains(r.execution))
                    removed.computeIfAbsent(r.execution.step.run,k->new ArrayList<>()).add(r.execution.t);
            }
        }
        for (var run:List.copyOf(active.values())) {
            if (run.stopped) continue;
            try {
                attempts.timeout(run.lease,removed.getOrDefault(run,List.of()));
                log.job("DB_TIMEOUT",run.lease,"drained="+removed.getOrDefault(run,List.of()).size());
                retire(run,"TIMEOUT");
            } catch (RuntimeException failure) { fenceError(run,"timeout",failure); }
        }
        known.forEach(this::returned);
    }

    private void settleAfterExit() {
        try {
            for (Message m;(m=mail.poll())!=null;) if (m instanceof Returned r) returned(r);
            for (var lane:lanes) {
                log.system("TOTAL",lane.totals());
                snapshot("POOL_EXIT",lane);
                lane.verify();
            }
            if (!active.isEmpty() || !accepted.isEmpty() || bytes!=0)
                throw new IllegalStateException("unsettled resources");
            log.system("CLEANUP","active="+active.size()+" bytes="+bytes+" outstanding="+accepted.size()+
                    " peakJobs="+peakJobs+" peakBytes="+peakBytes+" forced="+forced);
            hooks.hit("BEFORE_RETIRE",owner);
        } catch (Throwable failure) {
            problem=failure;
            log.system("LEDGER_ERROR",failure.getClass().getSimpleName());
            throw failure;
        } finally { log.close(); }
    }

    @Override public void close() {
        if (coordinator.isAlive()) drain();
        if (Thread.currentThread()==coordinator) return;
        boolean interrupted=false;
        long deadline=System.nanoTime()+limits.drainTimeout().plusSeconds(20).toNanos();
        while (coordinator.isAlive()) {
            long left=deadline-System.nanoTime();
            if (left<=0) { requestStop(); throw new IllegalStateException("owner failed to retire"); }
            try { coordinator.join(Duration.ofNanos(left)); }
            catch (InterruptedException stop) { interrupted=true; requestStop(); }
        }
        if (interrupted) Thread.currentThread().interrupt();
        if (problem!=null) throw new IllegalStateException("owner stopped with an error",problem);
    }
}
