package io.simcompare.pool;

import java.util.List;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static io.simcompare.pool.PoolChange.*;

/**
 * A fixed queue, an instance-specific worker set and one counted AbortPolicy.
 * Configuration writers and shutdown synchronize on this particular executor.
 */
public class ManagedExecutor extends ThreadPoolExecutor {
    // Only registered size changes and the final nonblocking growth handoff
    // share this gate. No DB operation, listener, or owner callback runs inside.
    final Object replayGate = new Object();
    private final PoolSpec spec;
    private final Workers workers;
    private final CountingAbort abort;

    /** Signals only. The owner must not wait for workers or for its event loop in these callbacks. */
    public interface CloseOwner {
        void requestStop();
        void neverStarted(Runnable task);
        default void capacityIncreased(ManagedExecutor source, long generation) {}
    }

    private volatile CloseOwner owner;
    private volatile boolean closing;
    private volatile long generation;
    private volatile boolean terminating;
    private final AtomicInteger drains = new AtomicInteger();
    private final AtomicReference<Runnable> cleanup = new AtomicReference<>();
    private static final Runnable TAKEN = () -> {};

    public final long generation() { return generation; }
    // Publication and the abort counter have one per-instance order. Never take the
    // configuration monitor from the abort handler, or call execute under it.
    final long grew() {
        synchronized (abort) { return ++generation; }
    }
    private long invalidThrough;
    final synchronized void invalidateGrowth() { invalidThrough=generation; }

    /**
     * A hint to the single lane owner. The notification may be delayed or coalesced.
     * No credit or slot is taken here. A competing submitter may still win execute.
     */
    public final synchronized long replayGeneration(long refusedAt, long delivered) {
        long latest=Math.max(delivered,generation);
        if (refusedAt<0 || latest<=refusedAt || latest<=invalidThrough || closing || isShutdown()) return -1;
        return getQueue().remainingCapacity()>0 || getPoolSize()<getMaximumPoolSize() ? latest : -1;
    }

    /**
     * The eligibility check can precede a DB reservation or an observer callback.
     * Check the exact generation again and protect the JDK offer from a second
     * resize. False means no execute and no refusal: leave the old timer armed.
     * A real rejection still escapes, with its original sequence and generation.
     */
    public final boolean tryGrowthReplay(Runnable task, long refusedAt, long selected) {
        if (selected <= 0) throw new IllegalArgumentException("Missing growth generation");
        synchronized (replayGate) {
            if (selected != generation || replayGeneration(refusedAt, selected) != selected) return false;
            super.execute(task);
            return true;
        }
    }

    /** Only the exception belonging to this exact execute call can authorize an early replay. */
    public final Refusal refusal(RejectedExecutionException failure, Runnable submission) {
        return failure instanceof Refusal r && r.source==this && r.task==submission ? r : null;
    }

    public static final class Refusal extends RejectedExecutionException {
        private static final long serialVersionUID=1L;
        private final transient ManagedExecutor source;
        private final transient Runnable task;
        private final long generation,sequence;
        private final boolean closed;
        private Refusal(ManagedExecutor source,Runnable task,long generation,long sequence,boolean closed) {
            super((closed?"POOL_CLOSED":"SATURATED")+" pool="+source.spec.poolId()+" refusal="+sequence);
            this.source=source; this.task=task; this.generation=generation; this.sequence=sequence; this.closed=closed;
        }
        public long generation() { return generation; }
        public long sequence() { return sequence; }
        public boolean closed() { return closed; }
    }

    /**
     * One retirement notification per lane. shutdownNow may still be reporting queue removals
     * when the JDK transitions to TERMINATED. Keep the mailbox open until both paths finish.
     */
    final void onStopped(Runnable action) {
        if (!cleanup.compareAndSet(null, action)) throw new IllegalStateException("Retirement already armed");
        signalStopped();
    }

    final boolean drained() { return isTerminated() && drains.get() == 0 && workers.owned.isEmpty(); }

    @Override protected final void terminated() {
        terminating = true;
        signalStopped(); // under JDK mainLock: no registry/owner call or wait here
    }

    private void signalStopped() {
        if (!terminating || drains.get() != 0) return;
        var action = cleanup.get();
        if (action == null || action == TAKEN || !cleanup.compareAndSet(action, TAKEN)) return;
        Thread.ofPlatform().daemon(false).inheritInheritableThreadLocals(false)
                .name("sc-retire-" + spec.poolId()).start(() -> {
                    boolean interrupted = false;
                    for (;;) {
                        try { if (awaitTermination(1, TimeUnit.SECONDS)) break; }
                        catch (InterruptedException again) { interrupted = true; }
                    }
                    try { action.run(); }
                    finally { if (interrupted) Thread.currentThread().interrupt(); }
                });
    }

    final synchronized void bind(CloseOwner target) {
        if (owner != null || closing || isShutdown()) {
            throw new IllegalStateException("Pool already owned or closing: " + spec.poolId());
        }
        owner = java.util.Objects.requireNonNull(target);
    }

    final synchronized void unbind(CloseOwner target) {
        if (owner == target) owner = null;
    }

    final CloseOwner owner() { return owner; }

    public ManagedExecutor(PoolSpec spec) {
        this(spec, QueueFactory.ARRAY);
    }

    public ManagedExecutor(PoolSpec spec, QueueFactory queues) {
        this(spec, checkedQueue(spec, queues), new Workers(spec.threadNamePrefix()), new CountingAbort());
    }

    private ManagedExecutor(PoolSpec spec, BlockingQueue<Runnable> queue, Workers workers, CountingAbort abort) {
        super(spec.core(), spec.max(), spec.keepAlive().toNanos(), TimeUnit.NANOSECONDS, queue, workers, abort);
        this.spec = spec;
        this.workers = workers;
        this.abort = abort;
    }

    private static BlockingQueue<Runnable> checkedQueue(PoolSpec spec, QueueFactory factory) {
        var queue = factory.create(spec.queueCapacity());
        if (!queue.isEmpty() || queue.remainingCapacity() != spec.queueCapacity()) {
            throw new IllegalArgumentException("Queue must be empty with the declared capacity");
        }
        return queue;
    }

    public final PoolSpec spec() { return spec; }
    public final boolean owns(Thread thread) { return workers.owned.contains(thread) && thread.isAlive(); }
    public final long rejectionCount() { return abort.refusals.get(); }

    public final synchronized PoolView view() {
        return new PoolView(spec.poolId(), getCorePoolSize(), getMaximumPoolSize(), getPoolSize(),
                getActiveCount(), getQueue().size(), spec.queueCapacity(), getQueue().remainingCapacity(),
                rejectionCount(), isShutdown(), isTerminated());
    }

    public final boolean matchesInitialSpec() {
        return getCorePoolSize() == spec.core() && getMaximumPoolSize() == spec.max()
                && getKeepAliveTime(TimeUnit.NANOSECONDS) == spec.keepAlive().toNanos()
                && getRejectedExecutionHandler() == abort && getThreadFactory() == workers && !closing && !isShutdown();
    }

    @Override
    public final void setRejectedExecutionHandler(java.util.concurrent.RejectedExecutionHandler handler) {
        throw new UnsupportedOperationException("Managed pools use a single counted AbortPolicy");
    }

    private Sizes sizes() {
        return new Sizes(getCorePoolSize(), getMaximumPoolSize());
    }

    private void resize(Sizes wanted) {
        if (wanted.core() > getMaximumPoolSize()) {
            setMaximumPoolSize(wanted.max());
            setCorePoolSize(wanted.core());
        } else {
            if (getCorePoolSize() != wanted.core()) setCorePoolSize(wanted.core());
            if (getMaximumPoolSize() != wanted.max()) setMaximumPoolSize(wanted.max());
        }
        if (!sizes().equals(wanted)) throw new IllegalStateException("Readback mismatch");
    }

    final synchronized Result apply(PoolChange request) {
        var old = sizes();
        if (closing || isShutdown()) return new Result(request, old, old, Status.CLOSED, "Pool is closing");
        if (request.queueCapacity() != null || request.queueType() != null) {
            return new Result(request, old, old, Status.INVALID, "Queue changes are unsupported");
        }
        try {
            PoolSpec.validateSizes(request.core(), request.max());
        } catch (IllegalArgumentException e) {
            return new Result(request, old, old, Status.INVALID, e.getMessage());
        }
        var next = new Sizes(request.core(), request.max());
        if (old.equals(next)) return new Result(request, old, old, Status.NO_CHANGE, "Unchanged");
        try {
            resize(next);
            return new Result(request, old, sizes(), Status.APPLIED, "Verified");
        } catch (RuntimeException failure) {
            try {
                resize(old);
                return new Result(request, old, sizes(), Status.ROLLED_BACK, failure.toString());
            } catch (RuntimeException rollback) {
                return new Result(request, old, sizes(), Status.ROLLBACK_FAILED,
                        failure + " | restore: " + rollback);
            }
        }
    }

    @Override public final synchronized void shutdown() { super.shutdown(); }
    /**
     * Every immediate shutdown (including a raw JDK call) passes through here. Return the JDK list
     * as usual, but give every removed item its own terminal signal outside the configuration lock.
     */
    @Override public final List<Runnable> shutdownNow() {
        CloseOwner target;
        synchronized (this) { closing = true; target = owner; }
        if (target != null) target.requestStop();
        drains.incrementAndGet();
        try { return drain(target); }
        finally { drains.decrementAndGet(); signalStopped(); }
    }

    private List<Runnable> drain(CloseOwner target) {
        List<Runnable> removed;
        synchronized (this) { removed = super.shutdownNow(); }
        RuntimeException problem = null;
        for (Runnable work : removed) {
            try {
                try {
                    if (target != null) target.neverStarted(work);
                } finally {
                    if (work instanceof java.util.concurrent.Future<?> future) future.cancel(false);
                }
            } catch (RuntimeException error) {
                if (problem == null) problem = new IllegalStateException("Pending task cancellation failed");
                problem.addSuppressed(error);
            }
        }
        if (problem != null) throw problem;
        return removed;
    }

    /** ThreadPoolExecutor can report TERMINATED just before the last platform thread returns. */
    @Override public final boolean awaitTermination(long timeout, TimeUnit unit) throws InterruptedException {
        long budget = Math.max(0, unit.toNanos(timeout));
        long start = System.nanoTime();
        if (!super.awaitTermination(budget, TimeUnit.NANOSECONDS)) return false;
        for (var worker : workers.owned) {
            if (worker.isAlive()) {
                long left = budget - (System.nanoTime() - start);
                if (left <= 0 || !worker.join(java.time.Duration.ofNanos(left))) return false;
            }
            workers.owned.remove(worker);
        }
        return true;
    }

    /** Destruction fallback for a registered pool, including aborted container refreshes. */
    @Override public final void close() {
        CloseOwner target;
        synchronized (this) {
            target = owner;
            if (target == null && isTerminated() && workers.owned.isEmpty()) return;
            closing = true;
        }
        if (target != null) {
            // The coordinator may itself be waiting for the caller to return. Its finish() is the barrier.
            target.requestStop();
            return;
        }
        shutdown();
        long nanos = spec.shutdownTimeout().toNanos();
        long deadline = System.nanoTime() + nanos;
        try {
            if (!awaitTermination(nanos * 3 / 4, TimeUnit.NANOSECONDS)) {
                shutdownNow();
                if (!awaitTermination(Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS)) {
                    throw new IllegalStateException("Worker still running after timeout: " + spec.poolId());
                }
            }
        } catch (InterruptedException e) {
            try { shutdownNow(); }
            catch (RuntimeException failure) { e.addSuppressed(failure); }
            finally { Thread.currentThread().interrupt(); }
            throw new IllegalStateException("Interrupted closing " + spec.poolId(), e);
        }
    }

    private static final class CountingAbort extends AbortPolicy {
        final AtomicLong refusals = new AtomicLong();
        @Override public void rejectedExecution(Runnable task, ThreadPoolExecutor pool) {
            if (!(pool instanceof ManagedExecutor source) || source.abort!=this) {
                super.rejectedExecution(task,pool);
                return;
            }
            long version,sequence;
            boolean closed;
            synchronized (this) {
                sequence=refusals.incrementAndGet();
                version=source.generation;
                closed=source.closing || source.isShutdown();
            }
            throw new Refusal(source,task,version,sequence,closed);
        }
    }

    private static final class Workers implements ThreadFactory {
        private final String prefix;
        private final AtomicLong next = new AtomicLong();
        private final Set<Thread> owned = ConcurrentHashMap.newKeySet();
        Workers(String prefix) { this.prefix = prefix; }

        @Override public Thread newThread(Runnable worker) {
            owned.removeIf(t -> t.getState() == Thread.State.TERMINATED);
            var thread = Thread.ofPlatform().daemon(false).name(prefix + next.incrementAndGet()).unstarted(worker);
            owned.add(thread);
            return thread;
        }
    }
}
