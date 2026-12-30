package dev.simcompare.service;

import dev.simcompare.domain.AlignedPoint;
import dev.simcompare.domain.PointKey;
import dev.simcompare.input.CsvInput;
import dev.simcompare.replay.Replay;
import dev.simcompare.storage.SnapshotStore;
import org.junit.jupiter.api.Test;

import java.math.BigInteger;
import java.nio.file.Files;
import java.security.MessageDigest;
import java.util.*;
import java.util.concurrent.*;

import static org.junit.jupiter.api.Assertions.*;

class PipelineTest extends Scenario {
    @Test void mixedByteIdenticalForThreeShardSizes() throws Exception {
        var expected=new TreeMap<String,String>();
        for (var r:rows(KIT.resolve("checks/expected-files.csv"))) expected.put(r[0]+"/"+r[1]+"/"+r[2],r[3]);
        assertEquals(74,expected.size());
        for (int k:List.of(1,3,1000)) {
            try (var run=new Run("T03/k"+k,pools(2,4,32),limits(12,4,6),k,new Probe())) {
                run.scheduler.submit(plan("mixed"));
                var result=run.finish(2);
                assertEquals(12,result.succeeded());
                assertEquals(6,result.failed());
                var actual=new TreeMap<String,String>();
                var dir=run.out.resolve("results");
                try (var paths=Files.walk(dir)) {
                    for (var p:paths.filter(Files::isRegularFile).toList()) {
                        actual.put(dir.relativize(p).toString().replace('\\','/'),HexFormat.of().formatHex(
                                MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(p))));
                    }
                }
                assertEquals(expected,actual);
                var statuses=rows(run.out.resolve("status.csv"));
                var basic=statuses.stream().filter(s->s[1].equals("basic")).findFirst().orElseThrow();
                assertEquals(k==1?10:k==3?5:4,Integer.parseInt(basic[4]));
                assertEquals(5,statuses.stream().filter(s->s[3].equals("ALIGN_ERROR")&&s[4].equals("0")&&s[5].equals("0")).count());
                assertEquals(1,statuses.stream().filter(s->s[3].equals("SCORE_ERROR")).count());
                assertFalse(Files.exists(dir.resolve("fixed/negative_tolerance/report")));
                assertTrue(Files.exists(dir.resolve("fixed/negative_tolerance/snap/manifest.properties")));
                String diagnostics=Files.readString(run.out.resolve("diagnostics.txt"));
                for (String msg : List.of("ref line 3 [DUPLICATE]","sim line 3 [DUPLICATE]","[TOLERANCE]","[EMPTY]","[VALUE]","[FRAME]")) {
                    assertTrue(diagnostics.contains(msg),msg);
                }
                for (String file:List.of("snap/aligned.csv","report/channels.csv","report/issues.csv","report/summary.csv")) {
                    assertEquals(-1,Files.mismatch(dir.resolve("fixed/basic/"+file),dir.resolve("fixed/permuted/"+file)));
                }
                assertEquals(100,SnapshotStore.load(dir.resolve("long/same/snap")).snapshot().points().size());
                assertEquals(1,SnapshotStore.load(dir.resolve("short/same/snap")).snapshot().points().size());
                assertTrue(Files.readString(dir.resolve("wide/sparse/snap/aligned.csv")).contains("999999999999999999,"));
                assertTrue(Files.readString(dir.resolve("fixed/weighted/report/summary.csv")).contains("1.000000,1.000000,4"));
                Files.writeString(run.out.resolve("comparison.txt"),"K="+k+" expected=74 actual=74 different=0\n");
            }
        }
    }

    @Test void laterShardFinishesFirstAndReplayCrossesBoundary() throws Exception {
        var observer=new Probe();
        var secondDone=new CountDownLatch(1);
        observer.worker=(work,pool)->{
            if (work.stage()==Stage.ALIGN && work.slot()==0) await(secondDone);
        };
        observer.control=e->{
            if (is(e,"OK",Stage.ALIGN) && e.work().slot()==1) secondDone.countDown();
        };
        try (var run=new Run("T04/out-of-order",pools(1,3,8),limits(4,4,3),3,observer)) {
            run.add(job("wide","hot","hot","0.09"));
            run.finish(0);
            var order=observer.matching(e->is(e,"OK",Stage.ALIGN)).stream().map(e->e.work().slot()).toList();
            assertEquals(4,order.size());
            assertTrue(order.indexOf(1)<order.indexOf(0),order.toString());
            var verified=SnapshotStore.load(run.out.resolve("results/wide/hot/snap"));
            var window=Replay.window(verified.snapshot(),new PointKey("X",4),BigInteger.TWO);
            assertEquals(List.of(2L,4L,5L,6L),window.stream().map(p->p.key().frame()).toList());
            assertEquals(AlignedPoint.Status.EXTRA,window.getLast().status());
            Files.writeString(run.out.resolve("order.txt"),"completed="+order+" replay="+window+"\n");
        }
    }

    @Test void corruptOrMissingPartNeverMerges() throws Exception {
        var spec=job("wide","hot","hot","0.09");
        var data=new Sharding.Inputs(CsvInput.read(spec.reference(),"ref"),CsvInput.read(spec.simulation(),"sim"));
        var plan=Sharding.plan(spec.key(),data,3);
        var ledger=new Sharding.Ledger(plan);
        var first=Sharding.align(plan.getFirst(),data);
        var second=Sharding.align(plan.get(1),data);
        var foreign=new Sharding.Identity(new BatchPlan.Key("other","hot"),"X",0,0);
        assertThrows(IllegalStateException.class,()->ledger.accept(0,new Sharding.Part(foreign,first.points())));
        assertThrows(IllegalStateException.class,()->ledger.accept(0,second));
        assertThrows(IllegalStateException.class,()->ledger.accept(0,new Sharding.Part(first.id(),second.points())));
        assertThrows(IllegalStateException.class,()->ledger.accept(0,new Sharding.Part(first.id(),List.of())));
        assertEquals(0,ledger.received());
        ledger.accept(0,first);
        assertThrows(IllegalStateException.class,()->ledger.accept(0,first));
        assertEquals(1,ledger.received());
        assertThrows(IllegalStateException.class,()->ledger.merge(data));
        assertFalse(ledger.complete());
        var wrong=new Sharding.Ledger(plan);
        var values=new ArrayList<>(first.points());
        values.set(0,new AlignedPoint(values.getFirst().key(),java.math.BigDecimal.TEN,null));
        wrong.accept(0,new Sharding.Part(first.id(),values));
        for (int i=1;i<plan.size();i++) wrong.accept(i,Sharding.align(plan.get(i),data));
        assertThrows(IllegalStateException.class,()->wrong.merge(data));
        Files.createDirectories(RECORDS.resolve("T04"));
        Files.writeString(RECORDS.resolve("T04/ledger.txt"),
                "PASS wrong job, wrong slot, wrong keys, wrong length, duplicate, incomplete, wrong values rejected\n");
    }

    @Test void blockedIoDoesNotPreventTwoConcurrentShards() throws Exception {
        var ioHeld=new CountDownLatch(1);
        var atPlan=new CountDownLatch(1);
        var release=new CountDownLatch(1);
        var overlap=new CountDownLatch(1);
        var barrier=new CyclicBarrier(2,overlap::countDown);
        var parallel=ConcurrentHashMap.<Thread>newKeySet();
        var probe=new Probe();
        var registry=pools(1,2,8);
        var actualIo=registry.require("io");
        var actualCpu=registry.require("compute");
        probe.worker=(work,pool)->{
            if (work.stage()==Stage.PLAN && work.batch().equals("a")) { atPlan.countDown(); await(ioHeld); }
            if (work.stage()==Stage.READ && work.batch().equals("b")) {
                assertSame(actualIo,pool);
                assertFalse(actualCpu.owns(Thread.currentThread()));
                ioHeld.countDown();
                await(release);
            }
            if (work.stage()==Stage.ALIGN && work.batch().equals("a") && work.slot()<2) {
                assertSame(actualCpu,pool);
                assertFalse(actualIo.owns(Thread.currentThread()));
                parallel.add(Thread.currentThread());
                barrier.await(6,TimeUnit.SECONDS);
                await(release);
            }
        };
        try (var run=new Run("T05/io-held",registry,limits(4,4,3),3,probe)) {
            try {
                run.add(job("a","exp","hot","0.1"));
                await(atPlan);
                run.add(job("b","exp","basic","0.1"));
                await(overlap);
                assertEquals(2,parallel.size());
                assertTrue(parallel.stream().allMatch(actualCpu::owns));
                assertEquals(1,actualIo.getActiveCount());
                Files.writeString(run.out.resolve("overlap.txt"),"cpu="+parallel+"\nio="+actualIo.view()+"\n");
            } finally { release.countDown(); }
            assertEquals(2,run.finish(0).succeeded());
        }
    }

    @Test void blockedComputeDoesNotPreventRead() throws Exception {
        var cpuHeld=new CountDownLatch(1);
        var read=new CountDownLatch(1);
        var release=new CountDownLatch(1);
        var probe=new Probe();
        var registry=pools(1,1,8);
        var cpu=registry.require("compute");
        var io=registry.require("io");
        probe.worker=(work,pool)->{
            if (work.stage()==Stage.ALIGN && work.batch().equals("a") && work.slot()==0) {
                assertSame(cpu,pool);
                cpuHeld.countDown();
                await(release);
            }
            if (work.stage()==Stage.READ && work.batch().equals("b")) {
                assertSame(io,pool);
                assertFalse(cpu.owns(Thread.currentThread()));
                read.countDown();
            }
        };
        try (var run=new Run("T05/cpu-held",registry,limits(4,3,4),3,probe)) {
            try {
                run.add(job("a","exp","hot","0.1"));
                await(cpuHeld);
                run.add(job("b","exp","short1","0.1"));
                await(read);
                assertEquals(1,cpu.getActiveCount());
                Files.writeString(run.out.resolve("overlap.txt"),"second read started while "+cpu.view()+"\n");
            } finally { release.countDown(); }
            assertEquals(2,run.finish(0).succeeded());
        }
    }
}
