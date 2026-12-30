package dev.simcompare.service;

import org.junit.jupiter.api.Test;
import java.nio.file.Files;
import java.util.*;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicIntegerArray;
import static org.junit.jupiter.api.Assertions.*;

class RejectionTest extends Scenario {
    @Test void realFourthRefusalOnlyRetriesFourthTenTimes() throws Exception {
        var dir=Files.createDirectories(RECORDS.resolve("T06"));
        try (var summary=Files.newBufferedWriter(dir.resolve("repetitions.csv"))) {
            summary.write("run,submitted_align,accepted_align,rejected_align,retried_align,started_align,rejected_seq,retry_seq,reaccepted_seq,position,held_after_refusal,remaining\n");
            for (int i=1;i<=10;i++) {
                var probe=new Probe();
                var first=new CountDownLatch(1);
                var releaseFirst=new CountDownLatch(1);
                var rejected=new CountDownLatch(1);
                var allowRetry=new CountDownLatch(1);
                var second=new CountDownLatch(1);
                var executions=new AtomicIntegerArray(4);
                probe.worker=(work,pool)->{
                    if (work.stage()!=Stage.ALIGN) return;
                    assertEquals(1,executions.incrementAndGet(work.slot()));
                    if (work.slot()==0) { first.countDown(); await(releaseFirst); }
                    if (work.slot()==1) second.countDown();
                };
                probe.control=e->{
                    if (is(e,"ACCEPTED",Stage.ALIGN) && e.work().slot()==0) await(first);
                    if (is(e,"REJECTED",Stage.ALIGN)) { rejected.countDown(); await(allowRetry); }
                };
                try (var run=new Run("T06/run%02d".formatted(i),pools(1,1,2),limits(4,4,4),3,probe)) {
                    try {
                        run.add(job("wide","hot","hot","0.09"));
                        await(rejected);
                        assertEquals(1,run.cpu.getActiveCount());
                        assertEquals(2,run.cpu.getQueue().size());
                        assertEquals(0,run.cpu.getQueue().remainingCapacity());
                        assertEquals(1,run.cpu.rejectionCount());
                        assertEquals("[1, 0, 0, 0]",executions.toString());
                        var refusal=probe.matching(e->is(e,"REJECTED",Stage.ALIGN)).getFirst();
                        assertEquals(3,refusal.work().slot());
                        assertEquals(3,refusal.global());
                        assertEquals(3,refusal.batch());
                        assertEquals(0,refusal.position());
                        var prior=probe.matching(e->is(e,"RESERVED",Stage.ALIGN)).getLast();
                        assertEquals(4,prior.global());
                        assertEquals(4,prior.batch());
                        assertEquals(prior.position(),refusal.position());
                        assertEquals(prior.ring(),refusal.ring());
                        String frozen="refused="+run.cpu.view()+" executions="+executions+"\n";
                        releaseFirst.countDown();
                        await(second);
                        assertTrue(run.cpu.getQueue().remainingCapacity()>0);
                        assertEquals(0,executions.get(3));
                        Files.writeString(run.out.resolve("compensation.txt"),frozen+"before retry="+run.cpu.view()+"\n");
                    } finally { releaseFirst.countDown(); allowRetry.countDown(); }
                    run.finish(0);
                    assertEquals("[1, 1, 1, 1]",executions.toString());
                    var accepted=probe.matching(e->is(e,"ACCEPTED",Stage.ALIGN));
                    var rejectedEvents=probe.matching(e->is(e,"REJECTED",Stage.ALIGN));
                    var retried=probe.matching(e->is(e,"RETRY",Stage.ALIGN));
                    var reserved=probe.matching(e->is(e,"RESERVED",Stage.ALIGN));
                    var started=probe.matching(e->is(e,"START",Stage.ALIGN));
                    assertEquals(5,reserved.size());
                    assertEquals(1,rejectedEvents.size());
                    assertEquals(1,retried.size());
                    assertEquals(4,accepted.size());
                    assertEquals(4,started.size());
                    assertEquals(List.of(0,1,2,3),accepted.stream().map(e->e.work().slot()).toList());
                    assertEquals(List.of(1,1,1,2),accepted.stream().map(e->e.work().attempt()).toList());
                    assertEquals(List.of(0,1,2,3),started.stream().map(e->e.work().slot()).toList());
                    var fail=rejectedEvents.getFirst();
                    var retry=retried.getFirst();
                    assertEquals(fail.work().taskId(),retry.work().taskId());
                    assertEquals(fail.position(),retry.position());
                    assertEquals(fail.ring(),retry.ring());
                    assertEquals(retry.work(),accepted.getLast().work());
                    assertTrue(fail.seq()<retry.seq() && retry.seq()<accepted.getLast().seq());
                    assertEquals(1,run.cpu.rejectionCount());
                    summary.write(i+","+reserved.size()+","+accepted.size()+","+rejectedEvents.size()+","
                            +retried.size()+","+started.size()+","+fail.seq()+","+retry.seq()+","
                            +accepted.getLast().seq()+","+fail.position()+","+fail.batch()+","+run.result.computeHeld()+"\n");
                    summary.flush();
                }
            }
        }
    }

    @Test void threeRealRefusalsEndInOverload() throws Exception {
        var first=new CountDownLatch(1);
        var cancelled=new CountDownLatch(1);
        var probe=new Probe();
        probe.worker=(w,pool)->{
            if (w.stage()==Stage.ALIGN && w.slot()==0) { first.countDown(); await(cancelled); }
        };
        probe.control=e->{
            if (is(e,"ACCEPTED",Stage.ALIGN) && e.work().slot()==0) await(first);
            if (is(e,"CANCEL_PENDING",Stage.ALIGN)) cancelled.countDown();
        };
        try (var run=new Run("T06/exhausted",pools(1,1,2),limits(4,4,3),3,probe)) {
            run.add(job("wide","hot","hot","0.1"));
            run.finish(4);
            assertEquals(3,run.cpu.rejectionCount());
            assertEquals(List.of(1,2,3),probe.matching(e->is(e,"REJECTED",Stage.ALIGN)).stream()
                    .map(e->e.work().attempt()).toList());
            assertEquals(2,probe.matching(e->is(e,"RETRY",Stage.ALIGN)).size());
            assertTrue(probe.matching(e->is(e,"START",Stage.ALIGN)&&e.work().slot()==3).isEmpty());
            assertEquals("OVERLOADED",rows(run.out.resolve("status.csv")).getFirst()[3]);
            assertFalse(Files.exists(run.out.resolve("results/wide/hot")));
        }
    }

    @Test void closedPoolRefusalCannotRetry() throws Exception {
        var registry=pools(1,1,2);
        var probe=new Probe();
        probe.control=e->{ if (is(e,"READY",Stage.PLAN)) registry.require("compute").shutdown(); };
        try (var run=new Run("T06/closed",registry,limits(4,4,5),3,probe)) {
            run.add(job("wide","hot","hot","0.1"));
            run.finish(4);
            assertEquals(1,run.cpu.rejectionCount());
            assertEquals(1,probe.matching(e->is(e,"REJECTED",Stage.PLAN)).size());
            assertTrue(probe.matching(e->e.name().startsWith("RETRY")).isEmpty());
            assertEquals("POOL_CLOSED",rows(run.out.resolve("status.csv")).getFirst()[3]);
        }
    }
}
