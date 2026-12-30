package dev.simcompare.service;

import io.simcompare.pool.ManagedExecutor;
import java.util.*;
import java.util.function.Consumer;

/** One coordinator owns each lane. LinkedHashMap key order is the round-robin ring. */
final class Lane {
    final ManagedExecutor executor;
    final int globalLimit, batchLimit;
    private final LinkedHashMap<String, ArrayDeque<Task>> ring = new LinkedHashMap<>();
    private final Credits credits;
    final Map<String, Integer> peaks = new TreeMap<>();
    int inFlight, peak;
    private final java.util.concurrent.atomic.AtomicLong signalled = new java.util.concurrent.atomic.AtomicLong();
    private long seen;

    boolean signal(long generation) {
        return signalled.getAndAccumulate(generation, Math::max) == 0;
    }

    void wakeWaiting() {
        // Do not clear a timer just because the configuration changed. A worker
        // that dequeues later posts Began, which wakes the same loop again.
        seen=Math.max(seen,signalled.getAndSet(0));
    }
    long submissions, accepted, rejected, retried, started, succeeded, failed, cancelled, neverStarted, late, releases;

    Lane(ManagedExecutor executor, int globalLimit, int batchLimit) {
        this.executor=executor;
        this.globalLimit=globalLimit;
        this.batchLimit=batchLimit;
        this.credits=new Credits(globalLimit,batchLimit);
    }

    String name() { return executor.spec().poolId(); }
    String order() { return String.join("|",ring.keySet()); }
    boolean idle() { return ring.isEmpty() && inFlight==0; }
    int held(String batch) { return credits.held(batch); }
    int position(String batch) {
        int n=0;
        for (String b : ring.keySet()) {
            if (b.equals(batch)) return n;
            n++;
        }
        return -1;
    }

    void offer(Task task) {
        ring.computeIfAbsent(task.batch(),k -> new ArrayDeque<>()).addLast(task);
    }

    /** An ineligible head never forces a rotation or loses its place after a refusal. */
    Task eligible(long now) {
        if (inFlight>=globalLimit) return null;
        for (var entry : ring.entrySet()) {
            if (held(entry.getKey())>=batchLimit) continue;
            var front = entry.getValue().getFirst();
            if (front.job.stopped) continue;
            front.consumedAt=-1;
            if (front.notBefore<=now) return front;
            if (front.state==Task.State.RETRY_WAIT) {
                long growth=executor.replayGeneration(front.refusedAt,seen);
                if (growth>=0) {
                    front.consumedAt=growth;
                    return front;
                }
            }
        }
        return null;
    }

    long nextWake() {
        long earliest=Long.MAX_VALUE;
        if (inFlight<globalLimit) {
            for (var entry : ring.entrySet()) {
                if (held(entry.getKey())<batchLimit) earliest=Math.min(earliest,entry.getValue().getFirst().notBefore);
            }
        }
        return earliest;
    }

    void claim(Task task) {
        inFlight=credits.claim(task.batch());
        task.job.outstanding++;
        task.state=Task.State.RESERVED;
    }

    void submitted(Task task) {
        if (task.attempts++>0) retried++;
        submissions++;
        task.retryPending=false;
    }

    // A speculative claim never entered the executor. Keep the FIFO head, the
    // refusal stamp and the timer. Credits go back before the owner yields.
    void defer(Task task) {
        unclaim(task);
        task.state=Task.State.RETRY_WAIT;
        task.retryPending=true;
        task.consumedAt=-1;
    }

    /** Move this batch to the tail only after execute has returned normally. */
    void accepted(Task task) {
        var queue = ring.remove(task.batch());
        if (queue.removeFirst()!=task) throw new IllegalStateException("Lost batch head");
        if (!queue.isEmpty()) ring.put(task.batch(),queue);
        task.state=Task.State.ACCEPTED;
        accepted++;
        peak=Math.max(peak,inFlight);
        peaks.merge(task.batch(),held(task.batch()),Math::max);
    }

    void release(Task task) {
        unclaim(task);
        releases++;
    }

    private void unclaim(Task task) {
        if (task.job.outstanding<=0) throw new IllegalStateException("Double release");
        inFlight=credits.release(task.batch());
        task.job.outstanding--;
    }

    void cancel(Experiment job, Consumer<Task> sink) {
        var name = job.spec.key().batch();
        var tasks = ring.get(name);
        if (tasks==null) return;
        var it = tasks.iterator();
        while (it.hasNext()) {
            var task=it.next();
            if (task.job==job) {
                it.remove();
                task.state=Task.State.CANCELLED;
                sink.accept(task);
            }
        }
        if (tasks.isEmpty()) ring.remove(name);
    }

    void verify() {
        if (!idle() || !credits.empty() || submissions!=accepted+rejected || releases!=submissions
                || accepted!=started+neverStarted || started!=succeeded+failed+cancelled
                || rejected!=executor.rejectionCount()) {
            throw new IllegalStateException("Unbalanced counts in " + name());
        }
    }
}
