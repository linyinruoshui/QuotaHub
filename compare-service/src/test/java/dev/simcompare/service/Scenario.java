package dev.simcompare.service;

import io.simcompare.pool.*;
import org.junit.jupiter.api.extension.AfterTestExecutionCallback;
import org.junit.jupiter.api.extension.ExtensionContext;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Predicate;

import static org.junit.jupiter.api.Assertions.*;

@Timeout(90)
abstract class Scenario {
    static final Path KIT = Path.of(System.getProperty("sc.kit","../../kit")).toAbsolutePath().normalize();
    static final Path RECORDS = Path.of(System.getProperty("sc.evidence"));
    static final Duration FINISH = Duration.ofSeconds(12);

    @RegisterExtension
    final AfterTestExecutionCallback failures = new AfterTestExecutionCallback() {
        @Override public void afterTestExecution(ExtensionContext context) throws Exception {
            if (context.getExecutionException().isEmpty()) return;
            Files.createDirectories(RECORDS);
            var dump = new StringBuilder("seed=20261226\n"+context.getExecutionException().get()+"\n");
            Thread.getAllStackTraces().forEach((thread,stack) ->
                    dump.append(thread).append(' ').append(thread.getState()).append('\n')
                            .append(Arrays.toString(stack)).append('\n'));
            Files.writeString(RECORDS.resolve(context.getRequiredTestMethod().getName()+"-failure.txt"),dump);
        }
    };

    static void await(CountDownLatch latch) {
        try { assertTrue(latch.await(8,TimeUnit.SECONDS),"latch timeout: "+latch); }
        catch (InterruptedException e) { Thread.currentThread().interrupt(); throw new AssertionError(e); }
    }

    static Limits limits(int global, int batch, int attempts) {
        return new Limits(6,3,global,batch,128,8,1<<20,4<<20,attempts,
                Duration.ofMillis(2),Duration.ofMillis(10),FINISH);
    }

    static PoolRegistry pools(int io, int cpu, int capacity) {
        var registry=new PoolRegistry();
        registry.register("io",new ManagedExecutor(new PoolSpec("io",io,io,Duration.ofSeconds(5),16,
                "sc-io-",Duration.ofSeconds(2))));
        registry.register("compute",new ManagedExecutor(new PoolSpec("compute",cpu,cpu,Duration.ofSeconds(5),capacity,
                "sc-cpu-",Duration.ofSeconds(2))));
        return registry;
    }

    static BatchPlan.Job job(String batch,String id,String data,String tolerance) throws IOException {
        var dir=KIT.resolve("cases/data/"+data);
        Path a=dir.resolve("ref.csv"),b=dir.resolve("sim.csv");
        return new BatchPlan.Job(new BatchPlan.Key(batch,id),a,b,tolerance,Files.size(a)+Files.size(b));
    }

    static List<BatchPlan.Job> plan(String name) throws IOException {
        return BatchPlan.read(KIT.resolve("cases/"+name+".csv"),128);
    }

    @FunctionalInterface interface Worker { void run(Work work,ManagedExecutor executor) throws Exception; }

    static final class Probe implements Observer {
        final List<Trace.Event> events=Collections.synchronizedList(new ArrayList<>());
        final Set<Thread> threads=ConcurrentHashMap.newKeySet();
        final Queue<String> observed=new ConcurrentLinkedQueue<>();
        final AtomicReference<Throwable> workerAssertion = new AtomicReference<>();
        volatile Consumer<Trace.Event> control=e -> {};
        volatile Worker worker=(w,p) -> {};

        @Override public void event(Trace.Event e) {
            events.add(e);
            control.accept(e);
        }

        @Override public void starting(Work work, ManagedExecutor actual) throws Exception {
            var thread=Thread.currentThread();
            threads.add(thread);
            try {
                assertTrue(actual.owns(thread));
                assertFalse(thread.isDaemon());
                assertEquals(work.pool(),actual.spec().poolId());
                observed.add(work.prefix()+","+thread.threadId()+","+thread.getName()+","
                        +System.identityHashCode(actual)+","+System.identityHashCode(actual.getQueue())+",true");
                worker.run(work,actual);
            } catch (AssertionError failure) {
                workerAssertion.compareAndSet(null,failure);
                throw failure;
            }
        }

        List<Trace.Event> matching(Predicate<Trace.Event> filter) {
            synchronized (events) { return events.stream().filter(filter).toList(); }
        }
    }

    static final class Run implements AutoCloseable {
        final PoolRegistry registry;
        final ManagedExecutor io,cpu;
        final Path out;
        final Limits limits;
        final Probe probe;
        final Coordinator scheduler;
        Coordinator.Summary result;

        Run(String name, PoolRegistry registry, Limits limits, int k, Probe probe) throws Exception {
            this.registry=registry;
            this.limits=limits;
            this.probe=probe;
            io=registry.require("io");
            cpu=registry.require("compute");
            assertNotSame(io,cpu);
            assertNotSame(io.getQueue(),cpu.getQueue());
            Path requested=RECORDS.resolve(name);
            Files.createDirectories(requested.getParent());
            out=Files.createDirectory(requested);
            scheduler=new Coordinator(registry,limits,k,out,probe);
        }

        void add(BatchPlan.Job... jobs) { scheduler.submit(List.of(jobs)); }

        Coordinator.Summary finish(int code) throws Exception {
            result=scheduler.finish(FINISH);
            audit(code);
            return result;
        }

        void audit(int code) throws Exception {
            Files.writeString(out.resolve("workers.csv"),
                    "batch_id,experiment_id,stage,task_id,attempt,pool,thread_id,name,executor_identity,queue_identity,owner_verified\n"
                    +String.join("\n",probe.observed)+"\n");
            for (var t : probe.threads) assertTrue(t.join(Duration.ofSeconds(2)), "leaked "+t);
            assertNull(probe.workerAssertion.get(),() -> "Worker assertion: "+probe.workerAssertion.get());
            assertEquals(code,result.exitCode(),result.toString());
            assertEquals(result.jobs(),result.succeeded()+result.failed());
            assertEquals(0,result.remainingJobs());
            assertEquals(0,result.remainingBytes());
            assertEquals(0,result.ioHeld());
            assertEquals(0,result.computeHeld());
            assertEquals(0,result.residualPools());
            assertEquals(0,result.registrations());
            assertTrue(result.peakJobs()<=limits.activeJobs());
            assertTrue(result.peakBytes()<=limits.activeBytes());
            assertTrue(registry.views().isEmpty());
            assertTrue(io.isTerminated() && cpu.isTerminated());
            assertTrue(SimCompareApp.workerNames().isEmpty(),SimCompareApp.workerNames().toString());
            Audit.verify(out,limits,result.jobs());
            Files.writeString(out.resolve("lifecycle.txt"),result+"\nremaining_threads="+SimCompareApp.workerNames()
                    +"\nregistry="+registry.views()+"\nledger=balanced\n");
        }

        @Override public void close() {
            try { if (result==null) scheduler.finish(Duration.ZERO); }
            finally { registry.close(); }
        }
    }

    static List<String[]> rows(Path file) throws IOException {
        return Files.readAllLines(file).stream().skip(1).map(r -> r.split(",",-1)).toList();
    }

    static boolean is(Trace.Event e,String action,Stage stage) {
        return e.name().equals(action) && e.work().stage()==stage;
    }
}
