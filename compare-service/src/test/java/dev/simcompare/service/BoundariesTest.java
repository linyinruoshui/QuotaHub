package dev.simcompare.service;

import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.RepetitionInfo;

import java.nio.file.*;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;

import static org.junit.jupiter.api.Assertions.*;

class BoundariesTest extends Scenario {
    @RepeatedTest(3) void retireAfterOwnerHasReallyExited(RepetitionInfo n) throws Exception {
        var out=Files.createDirectories(RECORDS.resolveSibling("P3A").resolve("late-"+n.getCurrentRepetition()));
        var probe=new Probe();
        var entered=new CountDownLatch(1);
        var release=new CountDownLatch(1);
        var spec=job("late","job","short1","0.1");
        probe.worker=(work,pool) -> {
            if (work.stage()!=Stage.ALIGN) return;
            entered.countDown();
            long end=System.nanoTime()+TimeUnit.SECONDS.toNanos(16);
            while (release.getCount()!=0) {
                assertTrue(System.nanoTime()<end);
                try { release.await(200,TimeUnit.MILLISECONDS); }
                catch (InterruptedException deliberate) { /* wait for actual release */ }
            }
        };
        try (var registry=pools(1,1,2);
             var owner=new Coordinator(registry,limits(1,1,8),1000,out,probe)) {
            var cpu=registry.require("compute");
            owner.submit(List.of(spec));
            await(entered);
            try {
                var a=Thread.startVirtualThread(cpu::shutdownNow);
                var b=Thread.startVirtualThread(registry::close);
                a.join(); b.join();
                var e=assertThrows(IllegalStateException.class,() -> owner.finish(Duration.ZERO));
                assertTrue(e.getCause().getMessage().contains("Tasks did not respond"));
                assertFalse(cpu.isTerminated());
                assertSame(cpu,registry.require("compute"));
                assertFalse(Files.exists(out.resolve("late-cleanup.csv")));
                assertTrue(Files.readString(out.resolve("diagnostics.txt")).contains(
                        "DEADLINE active=1 bytes="+spec.bytes()+" io=0 compute=1"));
            } finally { release.countDown(); }
            byte[] before=Files.readAllBytes(out.resolve("counters.csv"));
            long end=System.nanoTime()+TimeUnit.SECONDS.toNanos(5);
            while (!registry.views().isEmpty() && System.nanoTime()<end) LockSupport.parkNanos(1_000_000);
            assertTrue(registry.views().isEmpty());
            assertTrue(cpu.isTerminated());
            registry.close(); cpu.shutdownNow();
            assertArrayEquals(before,Files.readAllBytes(out.resolve("counters.csv")));
            assertEquals(1,rows(out.resolve("status.csv")).size());
            assertEquals("TIMEOUT",rows(out.resolve("status.csv")).getFirst()[3]);
            assertEquals(1,probe.matching(event -> event.name().equals("JOB_TIMEOUT")).size());
            assertTrue(probe.matching(event -> event.name().equals("JOB_OK")).isEmpty());
            assertTrue(Files.readAllLines(out.resolve("late-cleanup.csv")).get(1).startsWith("1,0,0,0,0,0,0,"));
            assertFalse(Files.exists(out.resolve("results/late")));
            assertNull(probe.workerAssertion.get());
        } finally { release.countDown(); }
    }

    @RepeatedTest(3) void oneBypassThenReserveEvenWithNewArrivals() {
        var ring=new AdmissionRing();
        ring.add(item("long1","a",9)); ring.add(item("long1","b",3));
        ring.add(item("short1","c",3)); ring.add(item("short1","d",3));
        assertEquals("c",ring.poll(4).key().experiment());
        for (int i=0;i<40;i++) {
            ring.add(item("arrival"+i,"v",1));
            assertNull(ring.poll(8));
        }
        assertEquals("a",ring.poll(9).key().experiment());
        assertEquals("d",ring.poll(9).key().experiment());
        assertEquals("arrival0",ring.poll(9).key().batch());
    }

    @RepeatedTest(3) void growthSignalsCannotWakeNewerRefusalsOrChangeFifo() throws Exception {
        try (var registry=pools(1,1,1)) {
            var lane=new Lane(registry.require("compute"),2,1);
            var job=new Experiment(item("a","q",1),Path.of("."),1);
            var head=new Task(job,Stage.ALIGN,null,1);
            head.state=Task.State.RETRY_WAIT; head.refusedAt=3; head.notBefore=100;
            lane.offer(head); lane.offer(new Task(job,Stage.MERGE,null,2));
            assertTrue(lane.signal(2)); assertFalse(lane.signal(3));
            lane.wakeWaiting(); assertNull(lane.eligible(50));
            assertTrue(lane.signal(4)); lane.wakeWaiting(); assertSame(head,lane.eligible(50));
            head.refusedAt=4; head.notBefore=200;
            lane.signal(4); lane.signal(3); lane.wakeWaiting();
            assertNull(lane.eligible(101)); assertSame(head,lane.eligible(200));
        }
    }
    private BatchPlan.Job item(String batch, String id, long size) {
        return new BatchPlan.Job(new BatchPlan.Key(batch,id),Path.of("a"),Path.of("b"),"0.1",size);
    }
}
