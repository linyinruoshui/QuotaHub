package io.simcompare.pool;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;

/** The lifetime and namespace of this registry belong to one consumer or container. */
public final class PoolRegistry implements AutoCloseable {
    private final ConcurrentHashMap<String,ManagedExecutor> pools = new ConcurrentHashMap<>();
    private volatile boolean closed;

    public synchronized void register(String id, ManagedExecutor executor) {
        if (closed) throw new IllegalStateException("Registry is closed");
        if (!executor.spec().poolId().equals(id) || !executor.matchesInitialSpec()) {
            throw new IllegalArgumentException("Inconsistent pool spec for id=" + id);
        }
        var existing = pools.putIfAbsent(id, executor);
        if (existing != null && existing != executor) {
            throw new IllegalStateException("Duplicate managed pool id=" + id);
        }
    }

    /** Transfer the registered lanes together. Registry destruction can now only signal their owner. */
    public synchronized void bindOwner(ManagedExecutor.CloseOwner owner, ManagedExecutor... lanes) {
        if (closed) throw new IllegalStateException("Registry is closed");
        var bound = new ArrayList<ManagedExecutor>();
        try {
            for (var lane : lanes) {
                if (require(lane.spec().poolId()) != lane) throw new IllegalStateException("Foreign executor");
                lane.bind(owner);
                bound.add(lane);
            }
        } catch (RuntimeException invalid) {
            bound.forEach(lane -> lane.unbind(owner));
            throw invalid;
        }
    }

    public ManagedExecutor require(String id) {
        var pool = pools.get(id);
        if (pool == null) throw new IllegalArgumentException("Unknown pool " + id);
        return pool;
    }

    public Map<String, PoolView> views() {
        var copy = new TreeMap<String, PoolView>();
        pools.forEach((id, executor) -> copy.put(id, executor.view()));
        return Collections.unmodifiableMap(copy);
    }

    public PoolChange.Result change(PoolChange request) {
        var pool = request.poolId() == null ? null : pools.get(request.poolId());
        if (pool == null) return new PoolChange.Result(request, null, null,
                closed ? PoolChange.Status.CLOSED : PoolChange.Status.UNKNOWN_POOL, "No live registration");
        PoolChange.Result result;
        ManagedExecutor.CloseOwner notify = null;
        long generation = 0;
        synchronized (pool.replayGate) {
            synchronized (pool) {
                if (closed || pool != pools.get(request.poolId())) {
                    var read = new PoolChange.Sizes(pool.getCorePoolSize(), pool.getMaximumPoolSize());
                    return new PoolChange.Result(request, read, read, PoolChange.Status.CLOSED, "Closing");
                }
                result = pool.apply(request);
                if (result.status() == PoolChange.Status.APPLIED
                        && (result.actual().max() > result.before().max() ||
                            result.actual().core() > result.before().core())) {
                    generation = pool.grew();
                    notify = pool.owner();
                } else if (result.status()==PoolChange.Status.APPLIED ||
                           result.status()==PoolChange.Status.ROLLBACK_FAILED) {
                    // A pure shrink or uncertain readback cancels delayed growth notices.
                    pool.invalidateGrowth();
                }
            }
        }
        if (notify != null) {
            try { notify.capacityIncreased(pool, generation); }
            catch (RuntimeException failure) {
                System.getLogger(PoolRegistry.class.getName()).log(System.Logger.Level.WARNING,
                        "Growth applied, signal failed for " + pool.spec().poolId() + ": " + failure.getClass().getName());
            }
        }
        return result;
    }

    /** The owner hands off its ledger exactly once after stopping both lanes. No pool locks held. */
    public void afterExit(ManagedExecutor.CloseOwner owner, Runnable settle, ManagedExecutor... lanes) {
        var remaining = new java.util.concurrent.atomic.AtomicInteger(lanes.length);
        Runnable arrive = () -> {
            if (remaining.decrementAndGet() != 0) return;
            try { settle.run(); }
            finally { for (var pool : lanes) unregister(pool, owner); }
        };
        for (var pool : lanes) {
            if (pool.drained()) arrive.run();
            else pool.onStopped(arrive);
        }
    }

    public boolean unregister(ManagedExecutor executor) { return unregister(executor,null); }

    public synchronized boolean unregister(ManagedExecutor executor, ManagedExecutor.CloseOwner owner) {
        synchronized (executor) {
            if (owner != executor.owner() || (owner != null && !executor.isTerminated())) return false;
            if (pools.get(executor.spec().poolId()) != executor
                    || !pools.remove(executor.spec().poolId(), executor)) return false;
            executor.unbind(owner);
            return true;
        }
    }

    @Override public void close() {
        ArrayList<ManagedExecutor> owned;
        synchronized (this) {
            if (closed) return;
            closed = true;
            owned = new ArrayList<>(pools.values());
        }
        IllegalStateException issues = null;
        for (var pool : owned) {
            try { pool.close(); }
            catch (RuntimeException failure) {
                if (issues == null) issues = new IllegalStateException("Pool shutdown incomplete");
                issues.addSuppressed(failure);
            } finally {
                // Only the coordinator can finish settlement and retire a borrowed lane.
                if (pool.owner() == null) unregister(pool);
            }
        }
        if (issues != null) throw issues;
    }
}
