package dev.simcompare.service;

import org.junit.jupiter.api.Test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.LockSupport;

import static org.junit.jupiter.api.Assertions.*;

/** Separates a controlled timeout with a real live worker from normal, fully settled forced stops. */
class DeadlineTest extends Scenario {
    @Test void queuedAdmissionsAlsoGetOneTerminalRecord() throws Exception {
        var limits=new Limits(2,1,6,6,8,1,1<<20,2<<20,8,
                Duration.ofMillis(5),Duration.ofMillis(25),FINISH);
        for(int n=1;n<=5;n++) {
            var probe=new Probe();
            var running=new CountDownLatch(1);
            var pending=new CountDownLatch(1);
            var release=new CountDownLatch(1);
            var proceed=new CountDownLatch(1);
            probe.worker=(w,p) -> {
                if(w.stage()==Stage.ALIGN && w.slot()==0) {
                    running.countDown();
                    assertTrue(release.await(10,TimeUnit.SECONDS),"missing stop");
                }
            };
            probe.control=e -> {
                if(is(e,"ACCEPTED",Stage.ALIGN)&&e.work().slot()==0) await(running);
                if(is(e,"RETRY_WAIT",Stage.ALIGN)) { pending.countDown(); await(proceed); }
            };
            try (var run=new Run("F1/admissions/run"+n,pools(1,1,2),limits,3,probe)) {
                try {
                    run.add(job("wide","one","hot","0.09"),job("short","two","short1","0.1"),
                            job("short","three","short1","0.2"));
                    await(pending);
                    assertEquals(2,run.cpu.getQueue().size());
                    run.registry.close();
                } finally { proceed.countDown(); }
                var summary=run.finish(4);
                assertEquals(3,summary.failed());
                assertEquals(0,summary.succeeded());
                var rows=rows(run.out.resolve("status.csv"));
                assertEquals(3,rows.size());
                assertEquals(2,rows.stream().filter(r -> r[0].equals("short") && r[3].equals("CANCELLED")).count());
                assertEquals(1,rows.stream().filter(r -> r[0].equals("wide") && r[3].equals("TIMEOUT")).count());
                assertEquals(2,probe.matching(e -> is(e,"CANCEL_UNSTARTED",Stage.ALIGN)).size());
                assertTrue(probe.matching(e -> e.name().equals("RETRY") || e.name().equals("WRITE_AUTHORIZED")).isEmpty());
                assertFalse(Files.exists(run.out.resolve("results/wide")));
            } finally { proceed.countDown(); release.countDown(); }
        }
    }

    @Test void oneGenuineNonResponderDoesNotMaskTwoReturnedTickets() throws Exception {
        // Its counters describe the instant at expiry (one outstanding start). They must not be
        // confused with settled ledgers. Preserve every raw file in an adjacent diagnostic directory.
        Path folder=RECORDS.toAbsolutePath().getParent();
        Path root=Files.createDirectories(folder.resolveSibling(folder.getFileName()+"-deadline"));
        try (var csv=Files.newBufferedWriter(root.resolve("deadline.csv"))) {
            csv.write("iteration,accepted,started,unstarted_cancelled,held_at_deadline,interrupted,live_at_deadline,terminal,threads_after_release,registrations_after_release\n");
            for (int n=1;n<=5;n++) {
                var out=Files.createDirectory(root.resolve("run"+n));
                var probe=new Probe();
                var running=new CountDownLatch(1);
                var blocked=new CountDownLatch(1);
                var releaseWorker=new CountDownLatch(1);
                var proceed=new CountDownLatch(1);
                var seenInterrupt=new AtomicBoolean();
                var timeout=new CountDownLatch(1);
                probe.worker=(w,p) -> {
                    if (w.stage()==Stage.ALIGN && w.slot()==0) {
                        running.countDown();
                        long end=System.nanoTime()+TimeUnit.SECONDS.toNanos(12);
                        while (releaseWorker.getCount()>0) {
                            assertTrue(System.nanoTime()<end,"safety deadline");
                            try { releaseWorker.await(1,TimeUnit.SECONDS); }
                            catch (InterruptedException expected) { seenInterrupt.set(true); }
                        }
                    }
                };
                probe.control=e -> {
                    if (is(e,"ACCEPTED",Stage.ALIGN) && e.work().slot()==0) await(running);
                    if (is(e,"RETRY_WAIT",Stage.ALIGN)) { blocked.countDown(); await(proceed); }
                    if (e.name().equals("JOB_TIMEOUT")) timeout.countDown();
                };
                try (var registry=pools(1,1,2);
                     var coord=new Coordinator(registry,limits(6,6,8),3,out,probe)) {
                    var cpu=registry.require("compute");
                    try {
                        coord.submit(List.of(job("wide","one","hot","0.09")));
                        await(blocked);
                        assertEquals(1,cpu.getActiveCount());
                        assertEquals(2,cpu.getQueue().size()); assertEquals(1,cpu.rejectionCount());
                        registry.close();
                        proceed.countDown();
                        await(timeout);
                        // Wait for the real expired counters to be flushed, not for an estimated delay.
                        long end=System.nanoTime()+TimeUnit.SECONDS.toNanos(1);
                        while (Files.size(out.resolve("counters.csv"))==0 && System.nanoTime()<end)
                            LockSupport.parkNanos(1_000_000);
                        assertTrue(Files.size(out.resolve("counters.csv"))>0);
                        assertTrue(seenInterrupt.get());
                        assertFalse(cpu.isTerminated());
                        assertEquals(1,cpu.getActiveCount());
                        assertTrue(cpu.getQueue().isEmpty());
                    } finally { proceed.countDown(); releaseWorker.countDown(); }
                    var error=assertThrows(IllegalStateException.class,() -> coord.finish(Duration.ZERO));
                    assertEquals("Tasks did not respond to interruption: 1",error.getCause().getMessage());
                    var status=rows(out.resolve("status.csv"));
                    assertEquals(1,status.size());
                    assertArrayEquals(new String[]{"wide","one","FAILED","TIMEOUT","4","0"},status.getFirst());
                    var cpuRow=rows(out.resolve("counters.csv")).stream().filter(r -> r[0].equals("compute")).findFirst().orElseThrow();
                    assertEquals("4",cpuRow[2]); assertEquals("2",cpuRow[5]);
                    assertEquals("2",cpuRow[9]); assertEquals("1",cpuRow[13]);
                    assertEquals("4",cpuRow[11]);
                    var diagnostics=Files.readString(out.resolve("diagnostics.txt"));
                    assertTrue(diagnostics.contains("TIMEOUT outstanding state=RUNNING"));
                    assertTrue(diagnostics.contains("worker timeout, unsettled=1"));
                    assertEquals(2,probe.matching(e -> is(e,"CANCEL_UNSTARTED",Stage.ALIGN)).size());
                    assertEquals(1,probe.matching(e -> is(e,"START",Stage.ALIGN)).size());
                    assertTrue(probe.matching(e -> e.name().equals("WRITE_AUTHORIZED") || e.name().equals("JOB_OK")).isEmpty());
                    assertFalse(Files.exists(out.resolve("results/wide")));
                    assertNull(probe.workerAssertion.get());
                    assertTrue(cpu.isTerminated());
                    assertTrue(registry.views().isEmpty());
                    assertTrue(SimCompareApp.workerNames().isEmpty());
                    csv.write(n+","+cpuRow[2]+","+cpuRow[5]+","+cpuRow[9]+","+cpuRow[13]+","+seenInterrupt.get()
                            +",true,"+status.getFirst()[3]+","+SimCompareApp.workerNames().size()+","+registry.views().size()+"\n");
                    csv.flush();
                }
            }
        }
    }
}
