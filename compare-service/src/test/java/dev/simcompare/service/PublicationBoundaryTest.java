package dev.simcompare.service;

import io.simcompare.pool.ManagedExecutor;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.RepetitionInfo;

import java.nio.file.Files;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

/** Move the cutoff past physical P1 writes, then race retirement against a same-name replacement. */
class PublicationBoundaryTest extends Scenario {
    @RepeatedTest(3) void stalePreparedDirectoryCannotBecomeAResult(RepetitionInfo test) throws Exception {
        int n=test.getCurrentRepetition();
        Stage target=n==1?Stage.SNAPSHOT:Stage.REPORT;
        var dir=Files.createDirectories(RECORDS.resolveSibling("P3A").resolve("publish-"+n));
        var ready=new CountDownLatch(1);
        var released=new CountDownLatch(1);
        var retiring=new CountDownLatch(1);
        var finish=new CountDownLatch(1);
        var thread=new AtomicReference<Thread>();
        var observer=new Observer() {
            @Override public void prepared(Work w,ManagedExecutor executor) {
                if (w.stage()!=target) return;
                ready.countDown();
                long deadline=System.nanoTime()+TimeUnit.SECONDS.toNanos(15);
                while (released.getCount()!=0 && System.nanoTime()<deadline) {
                    try { released.await(1,TimeUnit.SECONDS); }
                    catch (InterruptedException expected) { /* late I/O */ }
                }
            }
            @Override public void retired() {
                thread.set(Thread.currentThread());
                retiring.countDown();
                await(finish);
            }
        };
        try (var registry=pools(1,1,2);var owner=new Coordinator(registry,limits(2,2,8),3,dir,observer)) {
            var old=registry.require("io");
            owner.submit(List.of(job("publish","late","short1","0.10")));
            await(ready);
            var output=dir.resolve("results/publish/late");
            var finalPath=output.resolve(target==Stage.SNAPSHOT?"snap":"report");
            var source=output.resolve("snap/aligned.csv");
            var snapshot=target==Stage.REPORT?Files.readAllBytes(source):null;
            try {
                assertFalse(Files.exists(finalPath));
                owner.requestStop();
                var error=assertThrows(IllegalStateException.class,() -> owner.finish(Duration.ZERO));
                assertTrue(error.getCause().getMessage().contains("Tasks did not respond"));
                assertSame(old,registry.require("io"));
                assertFalse(old.isTerminated());
                byte[] atCut=Files.readAllBytes(dir.resolve("status.csv"));
                assertEquals("TIMEOUT",rows(dir.resolve("status.csv")).getFirst()[3]);
                released.countDown();
                assertTrue(retiring.await(5,TimeUnit.SECONDS));
                assertTrue(old.isTerminated());
                assertTrue(registry.unregister(old,owner));
                var replacement=new ManagedExecutor(old.spec());
                registry.register("io",replacement);
                finish.countDown();
                assertTrue(thread.get().join(Duration.ofSeconds(3)));
                assertSame(replacement,registry.require("io"));
                assertTrue(replacement.submit(() -> replacement.owns(Thread.currentThread())).get(2,TimeUnit.SECONDS));
                assertArrayEquals(atCut,Files.readAllBytes(dir.resolve("status.csv")));
                if (snapshot!=null) assertArrayEquals(snapshot,Files.readAllBytes(source));
                assertFalse(Files.exists(finalPath));
                try (var paths=Files.list(dir)) {
                    assertFalse(paths.anyMatch(p -> p.getFileName().toString().startsWith(".pending-")));
                }
            } finally { finish.countDown(); released.countDown(); }
        }
    }
}
