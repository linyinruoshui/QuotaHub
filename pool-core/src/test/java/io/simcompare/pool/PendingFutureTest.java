package io.simcompare.pool;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;

import static org.junit.jupiter.api.Assertions.*;

@Timeout(30)
class PendingFutureTest {
    enum Mode { REGISTRY_TIMEOUT, EXPLICIT_TIMEOUT, INTERRUPTED, DIRECT }
    @Test void registryTimeoutCancelsQueuedFuture() throws Exception { verify(Mode.REGISTRY_TIMEOUT); }
    @Test void executorTimeoutCancelsQueuedFuture() throws Exception { verify(Mode.EXPLICIT_TIMEOUT); }
    @Test void interruptedCloseCancelsAndPreservesInterrupt() throws Exception { verify(Mode.INTERRUPTED); }
    @Test void shutdownNowCancelsOutsideLocks() throws Exception { verify(Mode.DIRECT); }

    private void verify(Mode mode) throws Exception {
        Path root=Files.createDirectories(Path.of(System.getProperty("sc.evidence")).resolve("F1/future"));
        try(var csv=Files.newBufferedWriter(root.resolve(mode+".csv"))) {
            csv.write("iteration,mode,queued,done,cancelled,get,cancellation_callbacks,ran,terminated,registrations,caller_interrupt\n");
            for(int i=1;i<=5;i++) {
                var registry=new PoolRegistry();
                var cpu=new ManagedExecutor(new PoolSpec("sample",1,2,Duration.ofMillis(100),2,"f1-future-",Duration.ofMillis(600)));
                registry.register("sample",cpu);
                var start=new CountDownLatch(1);
                var park=new CountDownLatch(1);
                var interrupted=new CountDownLatch(1);
                var worker=new AtomicReference<Thread>();
                var ran=new AtomicInteger();
                var callbacks=new AtomicInteger();
                var locked=new AtomicBoolean();
                try {
                    cpu.execute(()->{
                        worker.set(Thread.currentThread());
                        start.countDown();
                        try { park.await(); }
                        catch(InterruptedException e) { interrupted.countDown(); Thread.currentThread().interrupt(); }
                    });
                    assertTrue(start.await(3,TimeUnit.SECONDS));
                    var first=cpu.submit(()->{ ran.incrementAndGet(); return 42; });
                    var second=new FutureTask<Integer>(() -> ran.incrementAndGet()) {
                        @Override protected void done() {
                            locked.set(Thread.holdsLock(cpu)||Thread.holdsLock(registry));
                            callbacks.incrementAndGet();
                        }
                    };
                    cpu.execute(second);
                    int queued=cpu.getQueue().size();
                    assertEquals(2,queued);
                    boolean restored=false;
                    switch(mode) {
                        case REGISTRY_TIMEOUT -> registry.close();
                        case EXPLICIT_TIMEOUT -> cpu.close();
                        case DIRECT -> assertEquals(2,cpu.shutdownNow().size());
                        case INTERRUPTED -> {
                            Thread.currentThread().interrupt();
                            try { assertThrows(IllegalStateException.class,registry::close); }
                            finally { restored=Thread.interrupted(); }
                            assertTrue(restored);
                        }
                    }
                    assertTrue(interrupted.await(3,TimeUnit.SECONDS));
                    for(var future:java.util.List.of(first,second)) {
                        assertTrue(future.isDone());
                        assertTrue(future.isCancelled());
                        assertThrows(CancellationException.class,()->future.get(100,TimeUnit.MILLISECONDS));
                    }
                    assertTrue(cpu.awaitTermination(3,TimeUnit.SECONDS));
                    cpu.close(); registry.close(); registry.close();
                    assertEquals(0,ran.get());
                    assertEquals(1,callbacks.get());
                    assertFalse(locked.get());
                    assertFalse(worker.get().isAlive());
                    assertTrue(cpu.getQueue().isEmpty());
                    assertTrue(cpu.isTerminated()&&registry.views().isEmpty());
                    csv.write(i+","+mode+","+queued+","+first.isDone()+","+first.isCancelled()
                            +",CancellationException,"+callbacks.get()+","+ran.get()+","+cpu.isTerminated()
                            +","+registry.views().size()+","+restored+"\n");
                    csv.flush();
                } finally {
                    park.countDown();
                    cpu.shutdownNow();
                    registry.close();
                }
            }
        }
    }

    @Test void trulyUnresponsiveWorkerIsReportedSeparatelyFromAnUnstartedFuture() throws Exception {
        var root=Files.createDirectories(Path.of(System.getProperty("sc.evidence")).resolve("F1/future"));
        try(var csv=Files.newBufferedWriter(root.resolve("unresponsive.csv"))) {
            csv.write("iteration,interrupt_received,timeout,live_at_timeout,queued_cancelled,remaining_after_release\n");
            for(int i=1;i<=5;i++) {
                var cpu=new ManagedExecutor(new PoolSpec("stubborn",1,1,Duration.ofSeconds(1),1,
                        "f1-stubborn-",Duration.ofMillis(200)));
                var start=new CountDownLatch(1);
                var release=new CountDownLatch(1);
                var signal=new CountDownLatch(1);
                var running=new AtomicReference<Thread>();
                try {
                    cpu.execute(()->{
                        running.set(Thread.currentThread());
                        start.countDown();
                        // Intentionally ignore interruption, but only until the bounded test releases this worker.
                        while(release.getCount()!=0) {
                            try { if(!release.await(6,TimeUnit.SECONDS)) return; }
                            catch(InterruptedException ignored) { signal.countDown(); }
                        }
                    });
                    assertTrue(start.await(2,TimeUnit.SECONDS));
                    var future=cpu.submit(()->42);
                    var error=assertThrows(IllegalStateException.class,cpu::close);
                    assertTrue(error.getMessage().contains("Worker still running after timeout"));
                    assertTrue(signal.await(2,TimeUnit.SECONDS));
                    boolean live=running.get().isAlive();
                    assertTrue(live);
                    assertFalse(cpu.isTerminated());
                    assertTrue(future.isCancelled() && future.isDone());
                    assertThrows(CancellationException.class,()->future.get(100,TimeUnit.MILLISECONDS));
                    release.countDown();
                    assertTrue(cpu.awaitTermination(2,TimeUnit.SECONDS));
                    assertFalse(running.get().isAlive());
                    csv.write(i+","+(signal.getCount()==0)+","+error.getMessage()+","+live+","
                            +future.isCancelled()+","+cpu.getPoolSize()+"\n");
                } finally { release.countDown(); cpu.close(); }
            }
        }
    }

    @Test void gracefulCloseStillRunsAlreadyQueuedFuture() throws Exception {
        var registry=new PoolRegistry();
        var cpu=new ManagedExecutor(new PoolSpec("ordinary",1,1,Duration.ofSeconds(1),1,"f1-normal-",Duration.ofSeconds(3)));
        registry.register("ordinary",cpu);
        var entered=new CountDownLatch(1);
        var free=new CountDownLatch(1);
        try(registry) {
            cpu.execute(()->{
                entered.countDown();
                try { free.await(); } catch(InterruptedException e) { Thread.currentThread().interrupt(); }
            });
            assertTrue(entered.await(2,TimeUnit.SECONDS));
            var result=cpu.submit(()->42);
            cpu.shutdown();
            free.countDown();
            registry.close();
            assertEquals(42,result.get(1,TimeUnit.SECONDS));
            assertFalse(result.isCancelled());
        } finally { free.countDown(); }
    }
}
