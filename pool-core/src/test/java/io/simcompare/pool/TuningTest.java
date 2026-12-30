package io.simcompare.pool;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicIntegerArray;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import static io.simcompare.pool.PoolChange.*;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(25)
class TuningTest {
    private static PoolSpec spec(String id) {
        return new PoolSpec(id, 1, 2, Duration.ofSeconds(10), 8, "tune-" + id + "-", Duration.ofSeconds(3));
    }

    private static synchronized void log(String name, String content) throws Exception {
        Path dir = Path.of(System.getProperty("sc.evidence")).resolve("T02");
        Files.createDirectories(dir);
        Files.writeString(dir.resolve(name), content);
    }

    @Test void resizeLiveWithBacklogAndVerifyEveryTask() throws Exception {
        var release = new CountDownLatch(1);
        var first = new CountDownLatch(1);
        var three = new CountDownLatch(3);
        var done = new CountDownLatch(7);
        var executions = new AtomicIntegerArray(7);
        try (var registry = new PoolRegistry()) {
            var cpu = new ManagedExecutor(spec("cpu"));
            var io = new ManagedExecutor(spec("io"));
            registry.register("cpu",cpu);
            registry.register("io",io);
            var queue = cpu.getQueue();
            var ioView = io.view();
            var log = new StringBuilder("before_core,before_max,requested_core,requested_max,actual_core,actual_max,status,queued,executor_identity,queue_identity\n");
            try {
                for (int n=0; n<7; n++) {
                    int id = n;
                    cpu.execute(() -> {
                        executions.incrementAndGet(id);
                        first.countDown();
                        three.countDown();
                        try { release.await(); }
                        catch (InterruptedException e) { Thread.currentThread().interrupt(); }
                        finally { done.countDown(); }
                    });
                }
                assertTrue(first.await(4,TimeUnit.SECONDS));
                assertEquals(6,queue.size());
                for (PoolChange change : List.of(new PoolChange("cpu",3,4),new PoolChange("cpu",1,1))) {
                    Result result = registry.change(change);
                    assertEquals(Status.APPLIED, result.status());
                    if (change.core()==3) assertTrue(three.await(4,TimeUnit.SECONDS));
                    assertEquals(new Sizes(change.core(),change.max()), result.actual());
                    assertEquals(change.core(),cpu.getCorePoolSize());
                    assertEquals(change.max(),cpu.getMaximumPoolSize());
                    assertSame(cpu,registry.require("cpu"));
                    assertSame(queue,cpu.getQueue());
                    assertEquals(4,queue.size());
                    assertEquals(ioView,io.view());
                    log.append(result.before().core()+","+result.before().max()+","+change.core()+","+change.max()
                            +","+result.actual().core()+","+result.actual().max()+","+result.status()+","+queue.size()
                            +","+System.identityHashCode(cpu)+","+System.identityHashCode(queue)+"\n");
                }
            } finally { release.countDown(); }
            assertTrue(done.await(4,TimeUnit.SECONDS));
            for (int i=0;i<7;i++) assertEquals(1,executions.get(i));
            log("readback.csv",log.toString());
            log("backlog.txt","executions="+executions+" sameQueue=true sameExecutor=true ioUnchanged=true\n");
        }
    }

    @Test void invalidChangesAreExplicitAndDoNotChangeSizes() throws Exception {
        try (var registry = new PoolRegistry()) {
            var cpu = new ManagedExecutor(spec("cpu"));
            registry.register("cpu",cpu);
            StringBuilder log = new StringBuilder();
            for (var change : List.of(new PoolChange("cpu",-1,2),new PoolChange("cpu",3,2),
                    new PoolChange("cpu",0,0),new PoolChange("cpu",1,257),
                    new PoolChange("cpu",1,2,100,null),new PoolChange("cpu",1,2,null,"linked"))) {
                var r = registry.change(change);
                assertEquals(Status.INVALID,r.status());
                assertEquals(new Sizes(1,2),r.actual());
                log.append(r).append('\n');
            }
            assertEquals(Status.NO_CHANGE,registry.change(new PoolChange("cpu",1,2)).status());
            assertEquals(Status.UNKNOWN_POOL,registry.change(new PoolChange("unknown",1,2)).status());
            assertEquals(Status.APPLIED,registry.change(new PoolChange("cpu",0,1)).status());
            cpu.shutdown();
            assertEquals(Status.CLOSED,registry.change(new PoolChange("cpu",1,2)).status());
            log("validation.txt",log+"NO_CHANGE UNKNOWN_POOL zero-core=APPLIED CLOSED\n");
        }
    }

    @Test void concurrentWritersSerializeByPoolAndOtherPoolIsIndependent() throws Exception {
        var firstEntered = new CountDownLatch(1);
        var secondAttempt = new CountDownLatch(1);
        var unlock = new CountDownLatch(1);
        var a = new AtomicReference<Result>();
        var b = new AtomicReference<Result>();
        try (var registry = new PoolRegistry()) {
            var cpu = new ManagedExecutor(spec("cpu")) {
                @Override public void setMaximumPoolSize(int n) {
                    super.setMaximumPoolSize(n);
                    if (n==4) {
                        firstEntered.countDown();
                        try { if (!unlock.await(8,TimeUnit.SECONDS)) throw new IllegalStateException("test deadline"); }
                        catch (InterruptedException e) { throw new IllegalStateException(e); }
                    }
                }
            };
            registry.register("cpu",cpu);
            registry.register("io",new ManagedExecutor(spec("io")));
            var t1 = Thread.ofPlatform().name("writer-a").start(() -> a.set(registry.change(new PoolChange("cpu",3,4))));
            try {
                assertTrue(firstEntered.await(3,TimeUnit.SECONDS));
                var t2 = Thread.ofPlatform().name("writer-b").start(() -> {
                    secondAttempt.countDown();
                    b.set(registry.change(new PoolChange("cpu",1,1)));
                });
                assertTrue(secondAttempt.await(3,TimeUnit.SECONDS));
                assertEquals(Status.APPLIED,registry.change(new PoolChange("io",2,3)).status());
                assertNull(b.get());
                unlock.countDown();
                assertTrue(t1.join(Duration.ofSeconds(3)));
                assertTrue(t2.join(Duration.ofSeconds(3)));
                assertEquals(Status.APPLIED,a.get().status());
                assertEquals(Status.APPLIED,b.get().status());
                assertEquals(a.get().actual(),b.get().before());
                assertEquals(new Sizes(1,1),b.get().actual());
                log("concurrency.txt",a.get()+"\n"+b.get()+"\notherPoolUpdatedWhileFirstHeld=true\n");
            } finally { unlock.countDown(); }
        }
    }

    @Test void secondStepFailureRestoresOrReportsActualState() throws Exception {
        var log = new StringBuilder();
        for (boolean failRecovery : List.of(false,true)) {
            try (var registry = new PoolRegistry()) {
                var setters = new AtomicInteger();
                var pool = new ManagedExecutor(spec("cpu")) {
                    @Override public void setCorePoolSize(int n) {
                        setters.incrementAndGet();
                        throw new IllegalStateException("injected step two");
                    }
                    @Override public void setMaximumPoolSize(int n) {
                        setters.incrementAndGet();
                        if (n==2 && failRecovery) throw new IllegalStateException("injected restore");
                        super.setMaximumPoolSize(n);
                    }
                };
                registry.register("cpu",pool);
                var r = registry.change(new PoolChange("cpu",3,4));
                assertEquals(failRecovery ? Status.ROLLBACK_FAILED : Status.ROLLED_BACK,r.status());
                assertEquals(new Sizes(1,failRecovery ? 4 : 2),r.actual());
                assertEquals(r.actual(),new Sizes(pool.getCorePoolSize(),pool.getMaximumPoolSize()));
                assertEquals(3,setters.get());
                log.append(r).append('\n');
            }
        }
        log("rollback.txt",log.toString());
    }

    @Test void validatesSpecsFixedQueueRegistrationAndInterruptPreservation() throws Exception {
        assertThrows(IllegalArgumentException.class, () -> spec(" "));
        assertThrows(IllegalArgumentException.class, () -> new PoolSpec("x",1,1,Duration.ZERO,0,"x",Duration.ofSeconds(1)));
        assertThrows(IllegalArgumentException.class, () -> new PoolSpec("x",0,1,Duration.ZERO,1,"x",Duration.ZERO));
        assertThrows(IllegalArgumentException.class, () -> new ManagedExecutor(spec("x"), n -> new LinkedBlockingQueue<>()));
        try (var dir = new PoolRegistry(); var other = new ManagedExecutor(spec("cpu"))) {
            var registered = new ManagedExecutor(spec("cpu"));
            dir.register("cpu",registered);
            assertThrows(IllegalStateException.class, () -> dir.register("cpu",other));
            assertFalse(dir.unregister(other));
            assertThrows(UnsupportedOperationException.class, () -> dir.views().clear());
            assertThrows(UnsupportedOperationException.class, () -> registered.setRejectedExecutionHandler(new ThreadPoolExecutor.AbortPolicy()));
            var start = new CountDownLatch(1);
            var wait = new CountDownLatch(1);
            registered.execute(() -> {
                start.countDown();
                try { wait.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
            });
            assertTrue(start.await(3,TimeUnit.SECONDS));
            try {
                Thread.currentThread().interrupt();
                assertThrows(IllegalStateException.class,registered::close);
                assertTrue(Thread.currentThread().isInterrupted());
            } finally { Thread.interrupted(); wait.countDown(); }
            assertTrue(registered.awaitTermination(3,TimeUnit.SECONDS));
        }
    }
}
