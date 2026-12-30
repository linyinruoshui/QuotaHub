package dev.simcompare.service;

import io.simcompare.pool.*;
import org.junit.jupiter.api.Test;
import java.nio.file.Files;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import static org.junit.jupiter.api.Assertions.*;

class LifecycleTest extends Scenario {
    private static final String[] SINGLE={
            "--simcompare.pool.specs.compute.core=1","--simcompare.pool.specs.compute.max=1",
            "--simcompare.pool.specs.compute.queue-capacity=2","--simcompare.pool.specs.io.core=1",
            "--simcompare.pool.specs.io.max=1"};

    @Test void gracefulSealRejectsNewArrivalsButFinishesPipeline() throws Exception {
        var read=new CountDownLatch(1);
        var release=new CountDownLatch(1);
        var probe=new Probe();
        probe.worker=(w,p)->{
            if (w.stage()==Stage.READ) { read.countDown(); await(release); }
        };
        var context=SimCompareApp.open(SINGLE);
        var registry=context.getBean(PoolRegistry.class);
        try (context; var run=new Run("T09/drained",registry,limits(2,2,3),3,probe)) {
            try {
                run.add(job("x","initial","hot","0.1"));
                await(read);
                run.scheduler.seal(FINISH);
                assertThrows(IllegalStateException.class,()->run.add(job("x","late","basic","0.1")));
                assertFalse(run.io.isShutdown());
                assertFalse(run.cpu.isShutdown());
            } finally { release.countDown(); }
            var summary=run.finish(0);
            assertFalse(summary.forced());
            assertEquals(1,summary.succeeded());
            assertEquals(7,probe.matching(e->e.name().equals("OK")).stream().map(e->e.work().stage()).distinct().count());
            assertTrue(Files.exists(run.out.resolve("results/x/initial/report/summary.csv")));
            assertSame(summary,run.scheduler.finish(Duration.ZERO));
            run.scheduler.close();
            assertTrue(registry.views().isEmpty());
        }
        context.close();
        assertFalse(context.isActive());
        assertTrue(registry.views().isEmpty());
        assertTrue(SimCompareApp.workerNames().isEmpty());
    }

    @Test void deadlineWithRunningQueuedRetryAndPendingCancelsOnce() throws Exception {
        var started=new CountDownLatch(1);
        var never=new CountDownLatch(1);
        var frozen=new CountDownLatch(1);
        var resume=new CountDownLatch(1);
        var interrupted=new AtomicBoolean();
        var probe=new Probe();
        probe.worker=(w,p)->{
            if (w.stage()==Stage.ALIGN && w.slot()==0) {
                started.countDown();
                try { never.await(); }
                catch (InterruptedException e) { interrupted.set(true); throw e; }
            }
        };
        probe.control=e->{
            if (is(e,"ACCEPTED",Stage.ALIGN) && e.work().slot()==0) await(started);
            if (is(e,"RETRY_WAIT",Stage.ALIGN)) { frozen.countDown(); await(resume); }
        };
        var context=SimCompareApp.open(SINGLE);
        var registry=context.getBean(PoolRegistry.class);
        var config=new Limits(3,2,6,6,8,1,1<<20,1<<20,8,Duration.ofMillis(2),Duration.ofMillis(5),FINISH);
        try (context; var run=new Run("T09/timeout",registry,config,2,probe)) {
            try {
                run.add(job("wide","hot","hot","0.1"),job("outside","waiting","short1","0.1"));
                await(frozen);
                assertEquals(1,run.cpu.getActiveCount());
                assertEquals(2,run.cpu.getQueue().size());
                assertEquals(6,probe.matching(e->is(e,"READY",Stage.ALIGN)).size());
                assertEquals(3,probe.matching(e->is(e,"ACCEPTED",Stage.ALIGN)).size());
                assertEquals(1,probe.matching(e->is(e,"RETRY_WAIT",Stage.ALIGN)).size());
                Files.writeString(run.out.resolve("before-close.txt"),"held="+run.cpu.view()+" pending=2 retry_wait=1 outside=1\n");
                run.scheduler.seal(Duration.ZERO);
            } finally { resume.countDown(); }
            var result=run.finish(4);
            assertTrue(result.forced());
            assertTrue(interrupted.get());
            assertEquals(2,result.failed());
            assertEquals(2,probe.matching(e->is(e,"CANCEL_UNSTARTED",Stage.ALIGN)).size());
            assertEquals(1,probe.matching(e->is(e,"CANCELLED",Stage.ALIGN)).size());
            assertEquals(1,probe.matching(e->is(e,"IGNORED_LATE",Stage.ALIGN)).size());
            assertEquals(List.of(3,4,5),probe.matching(e->is(e,"CANCEL_PENDING",Stage.ALIGN)).stream()
                    .map(e->e.work().slot()).toList());
            assertTrue(probe.matching(e->e.name().equals("RETRY")||e.name().equals("WRITE_AUTHORIZED")).isEmpty());
            String status=Files.readString(run.out.resolve("status.csv"));
            assertTrue(status.contains("wide,hot,FAILED,TIMEOUT,6,0"));
            assertTrue(status.contains("outside,waiting,FAILED,CANCELLED,0,0"));
            assertSame(result,run.scheduler.finish(Duration.ZERO));
            assertFalse(Files.exists(run.out.resolve("results/wide")));
            assertEquals(1,run.cpu.rejectionCount());
            assertTrue(registry.views().isEmpty());
        } finally { never.countDown(); }
        context.close();
        registry.close();
        assertTrue(SimCompareApp.workerNames().isEmpty());
    }

    @Test void interruptedCallerKeepsInterruptStatusAfterCoordinatedStop() throws Exception {
        var started=new CountDownLatch(1);
        var never=new CountDownLatch(1);
        var probe=new Probe();
        probe.worker=(w,p)->{
            if(w.stage()==Stage.READ) { started.countDown(); never.await(); }
        };
        try(var run=new Run("T09/interrupt",pools(1,1,4),limits(2,2,2),3,probe)) {
            run.add(job("x","test","short1","0.1"));
            await(started);
            boolean restored;
            try {
                Thread.currentThread().interrupt();
                run.result=run.scheduler.finish(FINISH);
            } finally {
                restored=Thread.interrupted();
                never.countDown();
            }
            assertTrue(restored);
            assertTrue(run.result.forced());
            run.audit(4);
        } finally { never.countDown(); }
    }

    /** Only the test executor delays its return, after letting the real worker finish READ. */
    @Test void completionBeforeExecuteReturnsStillReleasesExactlyOnce() throws Exception {
        var returned=new CountDownLatch(1);
        var first=new AtomicBoolean(true);
        var registry=new PoolRegistry();
        var io=new ManagedExecutor(new PoolSpec("io",1,1,Duration.ofSeconds(1),4,
                "sc-io-",Duration.ofSeconds(2))) {
            @Override public void execute(Runnable task) {
                super.execute(task);
                if (first.getAndSet(false)) await(returned);
            }
            @Override protected void afterExecute(Runnable r,Throwable error) {
                try { super.afterExecute(r,error); }
                finally { returned.countDown(); }
            }
        };
        registry.register("io",io);
        registry.register("compute",new ManagedExecutor(new PoolSpec("compute",2,2,Duration.ofSeconds(1),8,
                "sc-cpu-",Duration.ofSeconds(2))));
        var probe=new Probe();
        try (var run=new Run("T10/early-completion",registry,limits(3,2,3),3,probe)) {
            run.add(job("batch","early","basic","0.1"));
            run.finish(0);
            var events=probe.matching(e->e.work().stage()==Stage.READ);
            assertEquals(List.of("READY","RESERVED","ACCEPTED","START","OK"),events.stream().map(Trace.Event::name).toList());
            long acceptedAt=events.get(2).time();
            long finishedAt=Long.parseLong(rows(run.out.resolve("attempts.csv")).getFirst()[10]);
            assertTrue(finishedAt<=acceptedAt);
            assertEquals(0,events.getLast().global());
            Files.writeString(run.out.resolve("race.txt"),"actual_finish_ns="+finishedAt+" accepted_event_ns="+acceptedAt
                    +"\ncredit_returned_once=true\n");
        }
    }
}
