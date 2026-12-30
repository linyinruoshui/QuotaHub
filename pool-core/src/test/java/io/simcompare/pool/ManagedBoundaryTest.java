package io.simcompare.pool;

import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
class ManagedBoundaryTest {
    static PoolSpec spec() {
        return new PoolSpec("reuse",1,1,Duration.ofSeconds(6),4,"sc-guard-",Duration.ofSeconds(2));
    }
    static class Owner implements ManagedExecutor.CloseOwner {
        final AtomicInteger growth = new AtomicInteger();
        @Override public void requestStop() {}
        @Override public void neverStarted(Runnable task) {}
        @Override public void capacityIncreased(ManagedExecutor source, long version) {
            assertFalse(Thread.holdsLock(source));
            assertEquals(growth.incrementAndGet(),version);
            if (version == 1) throw new IllegalStateException("injected signal loss");
        }
    }
    static void waitFor(CountDownLatch latch) {
        try { assertTrue(latch.await(5,SECONDS)); }
        catch (InterruptedException e) { throw new AssertionError(e); }
    }

    @RepeatedTest(3) void replacedInstanceSurvivesDelayedOwnerAndRepeatedClose() throws Exception {
        try (var registry = new PoolRegistry()) {
            var pool = new ManagedExecutor(spec());
            registry.register("reuse",pool);
            var owner = new Owner();
            registry.bindOwner(owner,pool);
            var entered = new CountDownLatch(1);
            var resume = new CountDownLatch(1);
            var called = new AtomicInteger();
            registry.afterExit(owner,() -> {
                called.incrementAndGet();
                entered.countDown();
                waitFor(resume);
            },pool);
            var a = Thread.startVirtualThread(pool::shutdownNow);
            var b = Thread.startVirtualThread(pool::shutdownNow);
            waitFor(entered);
            assertTrue(pool.isTerminated());
            assertFalse(registry.unregister(pool,new Owner()));
            assertTrue(registry.unregister(pool,owner));
            var other = new ManagedExecutor(spec());
            registry.register("reuse",other);
            resume.countDown();
            a.join(); b.join();
            for (var t : Thread.getAllStackTraces().keySet())
                if (t.getName().equals("sc-retire-reuse")) assertTrue(t.join(Duration.ofSeconds(3)));
            assertEquals(1,called.get());
            assertNull(pool.owner());
            assertSame(other,registry.require("reuse"));
            assertEquals(9,other.submit(() -> 9).get(2,SECONDS));
        }
    }

    @RepeatedTest(3) void growthDeliveryIsOutsideLockAndFailureDoesNotRollback() throws Exception {
        try (var registry = new PoolRegistry()) {
            var pool = new ManagedExecutor(spec()) {
                @Override public void setCorePoolSize(int core) {
                    if (core==5) throw new IllegalStateException("simulated resize fault");
                    super.setCorePoolSize(core);
                }
            };
            registry.register("reuse",pool);
            var owner = new Owner();
            registry.bindOwner(owner,pool);
            var queue = pool.getQueue();
            try {
                assertEquals(PoolChange.Status.APPLIED,registry.change(new PoolChange("reuse",2,2)).status());
                assertEquals(PoolChange.Status.ROLLED_BACK,registry.change(new PoolChange("reuse",5,5)).status());
                assertEquals(PoolChange.Status.NO_CHANGE,registry.change(new PoolChange("reuse",2,2)).status());
                assertEquals(PoolChange.Status.INVALID,registry.change(new PoolChange("reuse",6,4)).status());
                for (int i=0;i<20;i++) {
                    assertEquals(PoolChange.Status.APPLIED,registry.change(new PoolChange("reuse",1,1)).status());
                    assertEquals(PoolChange.Status.APPLIED,registry.change(new PoolChange("reuse",2,2)).status());
                }
                assertEquals(21,owner.growth.get());
                assertSame(queue,pool.getQueue());
                var go = new CountDownLatch(1);
                var closing = Thread.startVirtualThread(() -> { waitFor(go); pool.shutdownNow(); });
                go.countDown();
                var result = registry.change(new PoolChange("reuse",3,3));
                closing.join();
                assertTrue(result.status()==PoolChange.Status.APPLIED || result.status()==PoolChange.Status.CLOSED);
                assertEquals(PoolChange.Status.CLOSED,registry.change(new PoolChange("reuse",4,4)).status());
                assertEquals(owner.growth.get(),pool.generation());
            } finally {
                pool.shutdownNow();
                assertTrue(pool.awaitTermination(3,SECONDS));
                assertTrue(registry.unregister(pool,owner));
            }
        }
    }

    @RepeatedTest(3) void outerHandlesCarryResultsCausesAndExactlyOneCompletion() throws Exception {
        try (var pool = new ManagedExecutor(spec())) {
            var q = new LinkedBlockingQueue<Future<Integer>>();
            var ok = ManagedTasks.submitCompletion(pool,() -> 7,q);
            assertSame(ok,q.poll(2,SECONDS)); assertEquals(7,ok.get(2,SECONDS));
            var cause = new IllegalArgumentException("probe");
            var bad = ManagedTasks.submitCompletion(pool,() -> { throw cause; },q);
            assertSame(bad,q.poll(2,SECONDS));
            assertSame(cause,assertThrows(ExecutionException.class,() -> bad.get(2,SECONDS)).getCause());
            var error = ManagedTasks.supplyAsync(pool,() -> { throw cause; });
            assertSame(cause,assertThrows(ExecutionException.class,() -> error.get(2,SECONDS)).getCause());
            assertEquals(8,ManagedTasks.supplyAsync(pool,() -> 8).get(2,SECONDS));
            var started = new CountDownLatch(1);
            var wait = new CountDownLatch(1);
            var executing = pool.submit(() -> { started.countDown(); wait.await(8,SECONDS); return 1; });
            waitFor(started);
            var first = ManagedTasks.submitCompletion(pool,() -> 1,q);
            var other = ManagedTasks.supplyAsync(pool,() -> 2);
            var manual = ManagedTasks.submitCompletion(pool,() -> 3,q);
            var last = pool.submit(() -> 4);
            var observer = new AtomicBoolean();
            var watched = other.handle((n,t) -> {
                assertFalse(Thread.holdsLock(pool));
                assertTrue(t instanceof CancellationException);
                pool.shutdownNow(); observer.set(true);
                return 1;
            });
            assertTrue(manual.cancel(true));
            assertSame(manual,q.poll(2,SECONDS));
            assertThrows(RejectedExecutionException.class,() -> ManagedTasks.submitCompletion(pool,() -> 6,q));
            assertThrows(RejectedExecutionException.class,() -> ManagedTasks.supplyAsync(pool,() -> 9));
            assertEquals(4,pool.shutdownNow().size());
            assertSame(first,q.poll(2,SECONDS));
            assertTrue(q.isEmpty());
            assertEquals(1,watched.get(1,SECONDS)); assertTrue(observer.get());
            for (var handle : java.util.List.of(first,other,manual,last)) {
                assertThrows(CancellationException.class,() -> handle.get(1,SECONDS));
            }
            assertTrue(pool.awaitTermination(3,SECONDS));
            assertTrue(executing.isDone());
        }
    }
}
