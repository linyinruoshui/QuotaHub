package io.simcompare.pool;

import java.util.Objects;
import java.util.concurrent.*;
import java.util.function.Supplier;

/**
 * The queued entry IS the caller's handle. Use an exclusive, unbounded, non-blocking completion
 * queue and bound the number of submissions upstream. A caller cancelling an accepted job gets
 * the same single completion. Cancellation of a running supplier does not interrupt its thread.
 * A rejected entry was never accepted, so no handle or completion escapes.
 */
public final class ManagedTasks {
    private ManagedTasks() {}

    public static <T> Future<T> submitCompletion(ManagedExecutor pool, Callable<T> task,
                                                 BlockingQueue<Future<T>> completed) {
        Objects.requireNonNull(completed);
        var handle = new FutureTask<T>(task) {
            @Override protected void done() { completed.add(this); }
        };
        pool.execute(handle);
        return handle;
    }

    public static <T> CompletableFuture<T> supplyAsync(ManagedExecutor pool, Supplier<T> task) {
        var handle = new Supply<>(Objects.requireNonNull(task));
        pool.execute(handle);
        return handle;
    }

    private static final class Supply<T> extends CompletableFuture<T> implements Runnable {
        private Supplier<T> source;
        Supply(Supplier<T> task) { source = task; }
        @Override public void run() {
            Supplier<T> task;
            synchronized (this) { task = source; source = null; }
            if (task == null || isDone()) return;
            try { complete(task.get()); }
            catch (Throwable t) { completeExceptionally(t); }
        }
        @Override public boolean cancel(boolean interrupt) {
            synchronized (this) { source = null; }
            return super.cancel(interrupt);
        }
    }
}
