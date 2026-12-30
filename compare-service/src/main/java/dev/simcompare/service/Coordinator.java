package dev.simcompare.service;

import io.simcompare.pool.PoolRegistry;
import io.simcompare.pool.ManagedExecutor;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;

import static java.util.concurrent.TimeUnit.NANOSECONDS;

/**
 * Single owner of admissions, lane credits, retry ordering, completion tokens and stage transitions.
 * Workers never wait on a successor and never change the ready rings. A ticket is the identity of
 * exactly one call to execute; a rejected ticket is never inserted into the accepted set.
 */
final class Coordinator implements AutoCloseable, ManagedExecutor.CloseOwner {
    private static final long INTERRUPT_GRACE = Duration.ofSeconds(2).toNanos();
    private sealed interface Signal {}
    private record Growth(Lane source) implements Signal {}
    private record Arrival(List<BatchPlan.Job> jobs) implements Signal {}
    private record Seal(long deadline) implements Signal {}
    private record Began(Ticket ticket, String thread, long start) implements Signal {}
    private record Published(Ticket ticket) implements Signal {}
    private record Unstarted(Ticket ticket) implements Signal {}
    private record Done(Ticket ticket, String thread, long start, long end, Object value, Throwable error)
            implements Signal {}

    record Summary(int exitCode, int jobs, int succeeded, int failed, int peakJobs, long peakBytes,
                   int remainingJobs, long remainingBytes, int ioHeld, int computeHeld, boolean forced,
                   int residualPools, int registrations) {}

    private final PoolRegistry registry;
    private final Limits limits;
    private final int shardSize;
    private final Lane io, cpu;
    private final List<Lane> lanes;
    private final Trace trace;
    private final Observer observer;
    private final Path results;
    private final BatchPlan.Ids ids = new BatchPlan.Ids();
    // Each accepted task generates at most three signals. Admissions and in-flight limits bound producers.
    private final BlockingQueue<Signal> inbox = new LinkedBlockingQueue<>();
    private final AdmissionRing pending = new AdmissionRing();
    private final AtomicBoolean retiring = new AtomicBoolean();
    private final Set<Experiment> active = new LinkedHashSet<>();
    private final Set<Ticket> accepted = Collections.newSetFromMap(new IdentityHashMap<>());
    private final Set<BatchPlan.Key> terminal = new HashSet<>();
    private final Object ingress = new Object();
    private final Thread coordinator;
    private final AtomicBoolean urgent = new AtomicBoolean();
    private boolean accepting = true;
    private volatile Summary summary;
    private volatile Throwable problem;
    private boolean sealed, forced, cpuFirst;
    private long drainDeadline=Long.MAX_VALUE, interruptDeadline=Long.MAX_VALUE;
    private int total, succeeded, failed, exit, peakJobs;
    private long bytes, peakBytes;

    Coordinator(PoolRegistry registry, Limits limits, int shardSize, Path out, Observer observer) throws IOException {
        this.registry=registry;
        this.limits=limits;
        this.shardSize=Limits.shardSize(shardSize);
        this.observer=observer;
        io=new Lane(registry.require("io"),limits.ioGlobal(),limits.ioPerBatch());
        cpu=new Lane(registry.require("compute"),limits.computeGlobal(),limits.computePerBatch());
        lanes=List.of(io,cpu);
        results=Files.createDirectory(out.resolve("results"));
        trace=new Trace(out,observer);
        coordinator=Thread.ofPlatform().daemon(false).name("sc-coordinator").unstarted(this::run);
        boolean bound=false;
        try {
            registry.bindOwner(this,io.executor,cpu.executor);
            bound=true;
            coordinator.start();
        } catch (RuntimeException | Error failure) {
            if (bound) closeAfterFault(failure);
            try { trace.close(); } catch (IOException close) { failure.addSuppressed(close); }
            throw failure;
        }
    }

    void submit(List<BatchPlan.Job> arrivals) {
        var jobs=List.copyOf(arrivals);
        synchronized (ingress) {
            if (!accepting || problem!=null) throw new IllegalStateException("External admission closed");
            ids.reserve(jobs,limits.maxRows());
            inbox.add(new Arrival(jobs));
        }
    }

    /** No blocking close callback. A caller may be holding a test barrier or be a worker itself. */
    @Override public void requestStop() {
        synchronized (ingress) {
            accepting=false;
            if (!urgent.get()) {
                inbox.add(new Seal(trace.now()));
                urgent.set(true);
            }
        }
    }

    @Override public void neverStarted(Runnable task) {
        if (task instanceof Ticket t && (t.lane==io || t.lane==cpu)) inbox.add(new Unstarted(t));
    }

    @Override public void capacityIncreased(ManagedExecutor source, long generation) {
        for (var lane : lanes) {
            if (lane.executor==source && !urgent.get() && generation>0 && generation<=source.generation()
                    && lane.signal(generation)) inbox.add(new Growth(lane));
        }
    }

    void seal(Duration grace) {
        if (grace.isNegative() || grace.compareTo(Duration.ofHours(2))>0) {
            throw new IllegalArgumentException("Drain deadline outside [0,2h]");
        }
        if (grace.isZero()) { requestStop(); return; }
        synchronized (ingress) {
            if (!accepting) return;
            accepting=false;
            inbox.add(new Seal(trace.now()+grace.toNanos()));
        }
    }

    Summary finish(Duration grace) {
        seal(grace);
        boolean interrupted=false;
        long deadline=System.nanoTime()+grace.toNanos()+INTERRUPT_GRACE+Duration.ofSeconds(5).toNanos();
        try {
            while (coordinator.isAlive()) {
                long remaining=deadline-System.nanoTime();
                if (remaining<=0) {
                    requestStop();
                    coordinator.interrupt();
                    throw new IllegalStateException("Coordinator did not stop before deadline");
                }
                try { coordinator.join(Duration.ofNanos(remaining)); }
                catch (InterruptedException e) {
                    interrupted=true;
                    requestStop();
                }
            }
            if (problem!=null) throw new IllegalStateException("Coordinator failed",problem);
            return Objects.requireNonNull(summary);
        } finally {
            if (interrupted) Thread.currentThread().interrupt();
        }
    }

    @Override public void close() {
        if (coordinator.isAlive()) finish(limits.drainTimeout());
    }

    private Lane lane(Stage stage) { return stage.pool.equals("io") ? io : cpu; }

    private final class Ticket implements Runnable {
        final Task task;
        final Work work;
        final Lane lane;
        final long submitted;

        Ticket(Task task, Work work, Lane lane) {
            this.task=task;
            this.work=work;
            this.lane=lane;
            submitted=trace.now();
        }

        @Override public void run() {
            long start=trace.now();
            String thread=Thread.currentThread().getName();
            Object value=null;
            Throwable error=null;
            boolean grant=false;
            try {
                inbox.add(new Began(this,thread,start));
                if (task.job.stopped) throw new CancellationException("Job stopped before start");
                observer.starting(work,lane.executor);
                if (urgent.get() || task.job.stopped || Thread.currentThread().isInterrupted()) {
                    throw new CancellationException("Job stopped before execution");
                }
                if (task.stage.publishes()) {
                    synchronized (ingress) {
                        grant=!urgent.get() && task.job.authorizeWrite();
                    }
                    if (!grant) throw new CancellationException("Write was not authorized");
                    inbox.add(new Published(this));
                }
                value=task.job.execute(task);
                if (grant) {
                    observer.prepared(work,lane.executor);
                    if (urgent.get() || task.job.stopped || Thread.currentThread().isInterrupted())
                        throw new CancellationException("Prepared files lost their grant");
                }
            } catch (Throwable failure) {
                error=failure;
                if (failure instanceof InterruptedException) Thread.currentThread().interrupt();
            } finally {
                if (grant) task.job.endWrite();
                inbox.add(new Done(this,thread,start,trace.now(),value,error));
            }
        }
    }

    private void run() {
        try (trace) {
            for (var lane : lanes) trace.snapshot("OPEN",lane.executor.view());
            loop();
            stopPools();
            for (var lane : lanes) {
                trace.counters(lane);
                trace.snapshot("CLOSED",lane.executor.view());
                lane.verify();
            }
            if (total!=terminal.size() || total!=succeeded+failed || !active.isEmpty()
                    || !accepted.isEmpty() || !pending.isEmpty() || bytes!=0) {
                throw new IllegalStateException("Unaccounted experiments, attempts or memory");
            }
            int residual=(int)lanes.stream().filter(l -> !l.executor.isTerminated()).count();
            if (residual>0) exit=4;
            summary=new Summary(exit,total,succeeded,failed,peakJobs,peakBytes,active.size(),bytes,io.inFlight,
                    cpu.inFlight,forced,residual,registry.views().size());
            trace.shutdown(summary.toString());
        } catch (Throwable failure) {
            problem=failure;
            closeAfterFault(failure);
        }
    }

    // Also used if starting the owner thread fails after both lanes have been claimed.
    private void closeAfterFault(Throwable failure) {
        synchronized (ingress) { accepting=false; }
        boolean interrupted=Thread.interrupted();
        for (var lane : lanes) {
            try { lane.executor.shutdownNow(); }
            catch (RuntimeException ex) { failure.addSuppressed(ex); }
        }
        for (var lane : lanes) {
            try {
                lane.executor.awaitTermination(INTERRUPT_GRACE,NANOSECONDS);
            } catch (InterruptedException e) { interrupted=true; failure.addSuppressed(e); }
        }
        handOff();
        if (interrupted) Thread.currentThread().interrupt();
    }

    private void handOff() {
        if (retiring.compareAndSet(false,true)) {
            registry.afterExit(this,this::settleLate,io.executor,cpu.executor);
        }
    }

    // Called once, after real worker exits and removal callbacks. The closed Trace, frozen
    // counters and job outcomes are never re-opened. An abandoned return value is discarded.
    private void settleLate() {
        int late = 0, drained = 0;
        for (Signal signal; (signal=inbox.poll())!=null;) {
            if (signal instanceof Began begin && accepted.contains(begin.ticket)) {
                var ticket=begin.ticket;
                if (ticket.task.state==Task.State.ACCEPTED) {
                    ticket.task.state=Task.State.RUNNING;
                    ticket.lane.started++;
                }
            } else if (signal instanceof Done done && accepted.remove(done.ticket)) {
                var t=done.ticket;
                t.lane.cancelled++;
                t.lane.late++;
                t.task.state=Task.State.CANCELLED;
                t.lane.release(t.task);
                late++;
            } else if (signal instanceof Unstarted u && accepted.remove(u.ticket)) {
                var t=u.ticket;
                t.lane.neverStarted++;
                t.task.state=Task.State.CANCELLED;
                t.lane.release(t.task);
                drained++;
            }
        }
        for (var job : List.copyOf(active)) {
            if (job.outstanding!=0) continue;
            bytes-=job.spec.bytes();
            active.remove(job);
            job.releaseData();
        }
        try {
            Files.writeString(results.resolveSibling("late-cleanup.csv"),
                    "late_exits,unstarted,unsettled,active,bytes,io_held,compute_held,io_releases,compute_releases\n"
                    +late+","+drained+","+accepted.size()+","+active.size()+","+bytes+","+io.inFlight+","
                    +cpu.inFlight+","+io.releases+","+cpu.releases+"\n",java.nio.file.StandardOpenOption.CREATE_NEW);
        } catch (IOException fileFailure) {
            System.getLogger(getClass().getName()).log(System.Logger.Level.ERROR,"Late cleanup receipt",fileFailure);
            if (problem!=null) problem.addSuppressed(fileFailure);
        }
        if (!accepted.isEmpty() || !active.isEmpty() || bytes!=0 || io.inFlight!=0 || cpu.inFlight!=0)
            throw new IllegalStateException("Unbalanced retirement");
        observer.retired();
    }

    private void loop() throws InterruptedException {
        while (true) {
            Signal message;
            for (int i=0; i<64 && (message=inbox.poll())!=null; i++) consume(message);
            long now=trace.now();
            if (!forced && sealed && (now>=drainDeadline || urgent.get()) && (!pending.isEmpty() || !active.isEmpty())) {
                forceStop();
            }
            if (forced && trace.now()>=interruptDeadline && !accepted.isEmpty()) {
                for (Ticket t : accepted) {
                    trace.shutdown("TIMEOUT outstanding state="+t.task.state+" work="+t.work);
                }
                trace.shutdown("DEADLINE active="+active.size()+" bytes="+bytes+" io="+io.inFlight+" compute="+cpu.inFlight);
                // Keep the actual nonzero credits in diagnostics. No synthetic end time or success.
                for (var job:active) {
                    job.diagnostic+=" | worker timeout, unsettled="+job.outstanding;
                    recordTerminal(job);
                }
                for (var lane : lanes) {
                    trace.counters(lane);
                    trace.snapshot("UNRESPONSIVE",lane.executor.view());
                }
                throw new IllegalStateException("Tasks did not respond to interruption: "+accepted.size());
            }
            if (!forced) admit();
            if (sealed && pending.isEmpty() && active.isEmpty() && inbox.isEmpty()) return;
            if (!forced) {
                // A turn contains at most one attempt per lane. Drain the mailbox again before another turn.
                boolean progress=dispatch(cpuFirst?cpu:io);
                progress |= dispatch(cpuFirst?io:cpu);
                cpuFirst=!cpuFirst;
                if (progress) continue;
            }
            long wake=forced ? interruptDeadline : Math.min(drainDeadline,Math.min(io.nextWake(),cpu.nextWake()));
            if (wake==Long.MAX_VALUE) consume(inbox.take());
            else {
                long wait=wake-trace.now();
                if (wait>0 && (message=inbox.poll(wait,NANOSECONDS))!=null) consume(message);
            }
        }
    }

    private void consume(Signal message) {
        switch (message) {
            case Growth g -> g.source.wakeWaiting();
            case Arrival a -> {
                total+=a.jobs.size();
                for (var spec : a.jobs) {
                    if (spec.bytes()>limits.pairBytes() || spec.bytes()>limits.activeBytes()) {
                        rejectBeforeRead(spec,"BUDGET_EXCEEDED","Input pair exceeds admission budget, bytes="+spec.bytes());
                    } else pending.add(spec);
                }
            }
            case Seal close -> {
                sealed=true;
                drainDeadline=Math.min(drainDeadline,close.deadline);
                // An external shutdownNow sends this signal before interrupting any worker.
                if (!forced && drainDeadline<=trace.now() && (!pending.isEmpty() || !active.isEmpty())) forceStop();
            }
            case Unstarted item -> reclaim(item.ticket);
            case Began started -> {
                var ticket=started.ticket;
                if (!accepted.contains(ticket) || ticket.task.state!=Task.State.ACCEPTED) {
                    trace.event("IGNORED_START",ticket.work,ticket.lane);
                    return;
                }
                ticket.lane.started++;
                ticket.task.state=Task.State.RUNNING;
                trace.event("START",ticket.work,ticket.lane);
            }
            case Published p -> trace.event("WRITE_AUTHORIZED",p.ticket.work,p.ticket.lane);
            case Done completion -> complete(completion);
        }
    }

    private void admit() {
        while (!pending.isEmpty() && active.size()<limits.activeJobs()) {
            var spec=pending.poll(limits.activeBytes()-bytes);
            if (spec==null) return;
            Experiment job=new Experiment(spec,results,shardSize);
            active.add(job);
            bytes+=spec.bytes();
            peakJobs=Math.max(peakJobs,active.size());
            peakBytes=Math.max(peakBytes,bytes);
            ready(job,Stage.READ,null);
        }
    }

    private void rejectBeforeRead(BatchPlan.Job spec, String code, String reason) {
        var job=new Experiment(spec,results,shardSize);
        job.stop(code,reason);
        recordTerminal(job);
    }

    private void ready(Experiment job, Stage stage, Sharding.Shard shard) {
        job.current=stage;
        Task task=new Task(job,stage,shard,trace.now());
        Lane lane=lane(stage);
        lane.offer(task);
        trace.event("READY",task.describe(1),lane);
    }

    private boolean dispatch(Lane lane) {
        if (urgent.get()) return false;
        var task=lane.eligible(trace.now());
        if (task==null || urgent.get()) return false;
        lane.claim(task);
        var work=task.describe(task.attempts+1);
        if (task.attempts>0) trace.event(task.retryPending?"REPLAY_RESUMED":"RETRY",work,lane);
        boolean growth=task.consumedAt>=0;
        if (!growth) recordSubmission(lane,task,work);
        var ticket=new Ticket(task,work,lane);
        try {
            if (growth) {
                if (!lane.executor.tryGrowthReplay(ticket,task.refusedAt,task.consumedAt)) {
                    trace.replay(task,work,"DEFERRED");
                    lane.defer(task);
                    trace.event("REPLAY_DEFERRED",work,lane);
                    return true;
                }
            } else {
                lane.executor.execute(ticket);
            }
        } catch (RejectedExecutionException rejected) {
            if (growth) recordSubmission(lane,task,work);
            var stamp=lane.executor.refusal(rejected,ticket);
            task.registeredAt=lane.executor.generation();
            task.refusedAt=stamp==null ? -1 : stamp.generation();
            task.refusalSequence=stamp==null ? -1 : stamp.sequence();
            task.consumedAt=-1;
            lane.release(task);
            lane.rejected++;
            trace.attempt(work,task.eligible,ticket.submitted,"",null,null,"REJECTED");
            task.state=Task.State.RETRY_WAIT;
            task.notBefore=trace.now()+limits.delay(task.attempts);
            trace.replay(task,work,stamp==null?"UNSTAMPED":stamp.closed()?"POOL_CLOSED":"SATURATED");
            trace.snapshot("REJECTED",lane.executor.view());
            trace.event("REJECTED",work,lane);
            if (urgent.get()) return true;
            if (lane.executor.isShutdown() || task.attempts>=limits.attempts()) {
                fail(task.job,lane.executor.isShutdown()?"POOL_CLOSED":"OVERLOADED","Submission refused: "+work);
            } else trace.event("RETRY_WAIT",work,lane);
            return true;
        }
        if (growth) recordSubmission(lane,task,work);
        lane.accepted(task);
        accepted.add(ticket);
        trace.event("ACCEPTED",work,lane);
        return true;
    }

    // Only actual attempts enter the ledger. Worker signals are consumed later
    // on this owner thread, so RESERVED still precedes ACCEPTED and START.
    private void recordSubmission(Lane lane, Task task, Work work) {
        lane.submitted(task);
        if (task.attempts>1) trace.replay(task,work,task.consumedAt>=0?"GROWTH":"TIMER");
        trace.event("RESERVED",work,lane);
    }

    private void complete(Done done) {
        var t=done.ticket;
        var lane=t.lane;
        if (!accepted.remove(t)) {
            trace.event("IGNORED_DUPLICATE",t.work,lane);
            return;
        }
        var task=t.task;
        var job=task.job;
        if (task.state!=Task.State.RUNNING) throw new IllegalStateException("Completion without start "+t.work);
        lane.release(task);
        if (done.error==null) {
            task.state=Task.State.OK;
            lane.succeeded++;
        } else if (job.stopped && (done.error instanceof InterruptedException || done.error instanceof CancellationException)) {
            task.state=Task.State.CANCELLED;
            lane.cancelled++;
        } else {
            task.state=Task.State.FAILED;
            lane.failed++;
        }
        trace.attempt(t.work,task.eligible,t.submitted,done.thread,done.start,done.end,task.state.name());
        trace.event(task.state.name(),t.work,lane);
        if (!job.stopped && task.stage.publishes() && (urgent.get() || trace.now()>=drainDeadline))
            job.stop("TIMEOUT","Publication missed drain deadline");
        if (job.stopped) {
            lane.late++;
            trace.event("IGNORED_LATE",t.work,lane);
        } else if (done.error!=null) {
            fail(job,Experiment.failure(task.stage,done.error),task.stage+" "+done.error);
            return;
        } else {
            try { job.advance(task,done.value,(stage,shard) -> ready(job,stage,shard)); }
            catch (RuntimeException invalid) {
                fail(job,"SYSTEM_ERROR",task.stage+" invalid transition: "+invalid);
                return;
            }
        }
        retireIfComplete(job);
    }

    private void fail(Experiment job, String reason, String detail) {
        job.stop(reason,detail);
        for (var lane : lanes) lane.cancel(job,task ->
                trace.event(task.retryPending?"CANCEL_REPLAY":"CANCEL_PENDING",
                        task.describe(task.retryPending?task.attempts+1:Math.max(1,task.attempts)),lane));
        retireIfComplete(job);
    }

    private void retireIfComplete(Experiment job) {
        if ((!job.success && !job.stopped) || job.outstanding!=0) return;
        if (!active.remove(job)) throw new IllegalStateException("Duplicate retirement");
        bytes-=job.spec.bytes();
        if (bytes<0) throw new IllegalStateException("Negative memory credit");
        job.releaseData();
        recordTerminal(job);
    }

    private void recordTerminal(Experiment job) {
        if (!terminal.add(job.spec.key())) throw new IllegalStateException("Duplicate terminal state");
        if (job.success) succeeded++;
        else {
            failed++;
            boolean data=job.failure.equals("ALIGN_ERROR") || job.failure.equals("SCORE_ERROR");
            exit=Math.max(exit,data?2:4);
        }
        trace.terminal(job);
        trace.event(job.success?"JOB_OK":"JOB_"+job.failure,
                new Work(job.spec.key(),job.current,"job",-1,0),lane(job.current));
    }

    private void forceStop() {
        forced=true;
        urgent.set(true);
        interruptDeadline=trace.now()+INTERRUPT_GRACE;
        trace.shutdown("Drain deadline expired, closing both lanes");
        while (!pending.isEmpty()) rejectBeforeRead(pending.removeFirst(),"CANCELLED","Not admitted by deadline");
        for (var job : List.copyOf(active)) fail(job,"TIMEOUT","Drain deadline expired");
        // Every caller of shutdownNow, including a concurrent external one, reports through Unstarted.
        for (var lane : lanes) lane.executor.shutdownNow();
    }

    private void reclaim(Ticket t) {
        if (t.task.state!=Task.State.ACCEPTED || !accepted.remove(t)) {
            trace.event("IGNORED_DUPLICATE",t.work,t.lane);
            return;
        }
        if (!t.task.job.stopped) throw new IllegalStateException("Missing stop before queue drain");
        t.lane.neverStarted++;
        t.lane.release(t.task);
        t.task.state=Task.State.CANCELLED;
        trace.attempt(t.work,t.task.eligible,t.submitted,"",null,null,"CANCELLED");
        trace.event("CANCEL_UNSTARTED",t.work,t.lane);
        retireIfComplete(t.task.job);
    }

    private void stopPools() throws InterruptedException {
        for (var lane : lanes) lane.executor.shutdown();
        long end=forced?interruptDeadline:drainDeadline;
        for (var lane : lanes) {
            if (!lane.executor.awaitTermination(Math.max(0,end-trace.now()),NANOSECONDS)) {
                if (!lane.executor.shutdownNow().isEmpty()) throw new IllegalStateException("Untracked work at close");
                if (!forced) lane.executor.awaitTermination(INTERRUPT_GRACE,NANOSECONDS);
            }
            if (lane.executor.isTerminated()) registry.unregister(lane.executor,this);
            else trace.shutdown("TIMEOUT remaining pool "+lane.name());
        }
        if (lanes.stream().anyMatch(l -> !l.executor.isTerminated() || registry.views().containsKey(l.name()))) {
            handOff();
        }
    }
}
