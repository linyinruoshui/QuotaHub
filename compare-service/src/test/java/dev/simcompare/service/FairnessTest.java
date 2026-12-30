package dev.simcompare.service;

import org.junit.jupiter.api.Test;
import io.simcompare.pool.*;
import java.time.Duration;
import java.nio.file.Files;
import java.util.*;
import java.util.concurrent.*;
import static org.junit.jupiter.api.Assertions.*;

class FairnessTest extends Scenario {
    @Test void refusedHeadRetainsPriorityInTwoBatchRing() throws Exception {
        var first=new CountDownLatch(1);
        var admitted=new CountDownLatch(1);
        var allowNext=new CountDownLatch(1);
        var third=new CountDownLatch(1);
        var probe=new Probe();
        var reads=new Semaphore(0);
        var pools=new PoolRegistry();
        // Ensure the READ completion is in the mailbox before the next scheduling turn.
        pools.register("io",new ManagedExecutor(new PoolSpec("io",1,1,Duration.ofSeconds(3),4,
                "sc-io-",Duration.ofSeconds(2))) {
            @Override public void execute(Runnable command) {
                super.execute(command);
                try { assertTrue(reads.tryAcquire(8,TimeUnit.SECONDS)); }
                catch(InterruptedException e) { throw new AssertionError(e); }
            }
            @Override protected void afterExecute(Runnable r,Throwable error) {
                super.afterExecute(r,error);
                reads.release();
            }
        });
        pools.register("compute",new ManagedExecutor(new PoolSpec("compute",1,1,Duration.ofSeconds(3),2,
                "sc-cpu-",Duration.ofSeconds(2))));
        probe.worker=(w,p)->{
            if(w.stage()!=Stage.ALIGN || !w.batch().equals("large")) return;
            if(w.slot()==0) { first.countDown(); await(allowNext); }
            if(w.slot()==2) third.countDown();
        };
        probe.control=e->{
            if(is(e,"ACCEPTED",Stage.ALIGN) && e.work().batch().equals("large") && e.work().slot()==0) {
                await(first);
                await(admitted);
            }
            if(is(e,"REJECTED",Stage.PLAN)) {
                allowNext.countDown();
                await(third);
            }
        };
        var config=new Limits(3,2,4,4,5,2,1<<20,2<<20,4,Duration.ofNanos(1),Duration.ofNanos(1),FINISH);
        try(var run=new Run("T07/priority",pools,config,3,probe)) {
            try {
                run.add(job("large","same","hot","0.1"));
                await(first);
                run.add(job("small","same","short1","0.1"));
                admitted.countDown();
                assertEquals(2,run.finish(0).succeeded());
            } finally { admitted.countDown(); allowNext.countDown(); }
            var reject=probe.matching(e->is(e,"REJECTED",Stage.PLAN));
            assertEquals(1,reject.size());
            var refusal=reject.getFirst();
            var retry=probe.matching(e->is(e,"RETRY",Stage.PLAN)).getFirst();
            assertEquals("small|large",refusal.ring());
            assertEquals(0,refusal.position());
            assertEquals(refusal.position(),retry.position());
            assertEquals(refusal.ring(),retry.ring());
            var next=probe.matching(e->e.seq()>refusal.seq() && e.name().equals("ACCEPTED")
                    && e.work().pool().equals("compute")).getFirst();
            assertEquals(retry.work(),next.work());
            assertEquals(refusal.acceptedIndex()+1,next.acceptedIndex());
        }
    }

    @Test void arriveAfterLongHasStartedAndMeasureAcceptedOrderTenTimes() throws Exception {
        var dir=Files.createDirectories(RECORDS.resolve("T07"));
        try (var summary=Files.newBufferedWriter(dir.resolve("repetitions.csv"))) {
            summary.write("run,short_ready_seq,short_accepted_seq,short_compute_index,long_before_ready,long_in_between,long_before_short,long_peak,short_peak,long_total,short_total,rejected\n");
            for (int i=1;i<=10;i++) {
                var firstTwo=new CountDownLatch(2);
                var shortPlan=new CountDownLatch(1);
                var shortReady=new CountDownLatch(1);
                var bothBusy=new CountDownLatch(1);
                var initialRelease=new CountDownLatch(1);
                var releaseAll=new CountDownLatch(1);
                var probe=new Probe();
                probe.worker=(w,pool)->{
                    if (w.batch().equals("long") && w.stage()==Stage.ALIGN) {
                        firstTwo.countDown();
                        await(w.slot()<2?initialRelease:releaseAll);
                    }
                };
                probe.control=e->{
                    if (is(e,"READY",Stage.PLAN) && e.work().batch().equals("short")) shortPlan.countDown();
                    if (is(e,"READY",Stage.ALIGN) && e.work().batch().equals("short")) shortReady.countDown();
                    if (is(e,"ACCEPTED",Stage.ALIGN) && e.work().batch().equals("long")
                            && e.work().slot()==3) bothBusy.countDown();
                };
                try (var run=new Run("T07/run%02d".formatted(i),pools(1,2,4),limits(2,2,4),3,probe)) {
                    try {
                        run.add(job("long","same","long100","0.10"));
                        await(firstTwo);
                        run.add(job("short","same","short1","0.10"));
                        await(shortPlan);
                        assertEquals(2,probe.matching(e->is(e,"ACCEPTED",Stage.ALIGN)).size());
                        initialRelease.countDown();
                        await(shortReady);
                        await(bothBusy);
                    } finally { initialRelease.countDown(); releaseAll.countDown(); }
                    assertEquals(2,run.finish(0).succeeded());
                    var longList=probe.matching(e->is(e,"ACCEPTED",Stage.ALIGN) && e.work().batch().equals("long"));
                    var small=probe.matching(e->is(e,"ACCEPTED",Stage.ALIGN) && e.work().batch().equals("short"));
                    var ready=probe.matching(e->is(e,"READY",Stage.ALIGN) && e.work().batch().equals("short")).getFirst();
                    assertEquals(100,longList.size());
                    assertEquals(1,small.size());
                    var shortOne=small.getFirst();
                    assertTrue(ready.seq()<shortOne.seq());
                    assertEquals("long|short",ready.ring());
                    assertEquals(1,ready.position());
                    assertTrue(ready.global()<2 && ready.batch()==0,"both eligible at READY");
                    long before=longList.stream().filter(e->e.seq()<ready.seq()).count();
                    long between=longList.stream().filter(e->e.seq()>ready.seq() && e.seq()<shortOne.seq()).count();
                    assertTrue(before>=2 && before+between<100);
                    assertTrue(between<=1,"too many accepted long shards after short became ready");
                    assertEquals(between+1,shortOne.acceptedIndex()-ready.acceptedIndex());
                    var peaks=new TreeMap<String,Integer>();
                    for(var row:rows(run.out.resolve("batch-peaks.csv"))) if(row[0].equals("compute")) {
                        peaks.put(row[1],Integer.parseInt(row[2]));
                    }
                    assertEquals(Map.of("long",2,"short",1),peaks);
                    assertEquals(0,run.cpu.rejectionCount());
                    assertEquals(2,run.result.peakJobs());
                    summary.write(i+","+ready.seq()+","+shortOne.seq()+","+shortOne.acceptedIndex()+","+before+","
                            +between+","+(before+between)+","+peaks.get("long")+","+peaks.get("short")+","
                            +longList.size()+","+small.size()+","+run.cpu.rejectionCount()+"\n");
                    summary.flush();
                }
            }
        }
    }
}
