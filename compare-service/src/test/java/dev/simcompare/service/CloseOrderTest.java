package dev.simcompare.service;

import io.simcompare.pool.PoolChange;
import io.simcompare.pool.PoolRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.context.ConfigurableApplicationContext;

import java.io.IOException;
import java.nio.file.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;

import static org.junit.jupiter.api.Assertions.*;

/** Stop at a real fourth rejection, not at an artificial preflight or a time delay. */
class CloseOrderTest extends Scenario {
    enum Order { COORDINATOR, REGISTRY, SIMULTANEOUS, REPEATED, INTERRUPTED, EXECUTOR, RAW_NOW, CONTEXT }

    @Test void coordinatorFirst() throws Exception { repeat(Order.COORDINATOR); }
    @Test void registryFirst() throws Exception { repeat(Order.REGISTRY); }
    @Test void simultaneousCloseAndFinish() throws Exception { repeat(Order.SIMULTANEOUS); }
    @Test void repeatedCloseIsIdempotent() throws Exception { repeat(Order.REPEATED); }
    @Test void interruptedRegistryCaller() throws Exception { repeat(Order.INTERRUPTED); }
    @Test void managedExecutorFirst() throws Exception { repeat(Order.EXECUTOR); }
    @Test void directShutdownNowAndDuplicateReceipts() throws Exception { repeat(Order.RAW_NOW); }
    @Test void springContextDestroyedFirst() throws Exception { repeat(Order.CONTEXT); }

    private static void repeat(Order order) throws Exception {
        Path parent=Files.createDirectories(RECORDS.resolve("F1/"+order));
        try(var csv=Files.newBufferedWriter(parent.resolve("runs.csv"),StandardOpenOption.CREATE_NEW)) {
            csv.write("round,order,submitted,accepted,rejected,started,running_cancelled,never_started,releases,held,status,registrations,residual_pools,remaining_bytes,threads\n");
            for(int i=1;i<=5;i++) {
                csv.write(scenario(order,i)+"\n");
                csv.flush();
            }
        }
    }

    private static String scenario(Order order,int n) throws Exception {
        var running=new CountDownLatch(1);
        var atRetry=new CountDownLatch(1);
        var proceed=new CountDownLatch(1);
        var parked=new CountDownLatch(1);
        var interrupted=new AtomicBoolean();
        var probe=new Probe();
        probe.worker=(w,pool)->{
            if(w.stage()==Stage.ALIGN && w.slot()==0) {
                running.countDown();
                try { assertTrue(parked.await(12,TimeUnit.SECONDS),"missing shutdown"); }
                catch(InterruptedException signal) { interrupted.set(true); throw signal; }
            }
        };
        probe.control=e->{
            if(is(e,"ACCEPTED",Stage.ALIGN) && e.work().slot()==0) await(running);
            if(is(e,"RETRY_WAIT",Stage.ALIGN)) { atRetry.countDown(); await(proceed); }
        };
        ConfigurableApplicationContext context=order==Order.CONTEXT?SimCompareApp.open(
                "--simcompare.pool.specs.compute.core=1","--simcompare.pool.specs.compute.max=1",
                "--simcompare.pool.specs.compute.queue-capacity=2"):null;
        PoolRegistry registry=context==null?pools(1,1,2):context.getBean(PoolRegistry.class);
        try(context; var run=new Run("F1/"+order+"/run"+n,registry,limits(6,6,8),3,probe)) {
            var startTogether=new CyclicBarrier(2);
            var stopRequest=new CountDownLatch(1);
            var secondary=new FutureTask<Coordinator.Summary>(()->{
                startTogether.await(5,TimeUnit.SECONDS);
                run.scheduler.seal(Duration.ZERO);
                stopRequest.countDown();
                return run.scheduler.finish(FINISH);
            });
            Thread peer=null;
            try {
                run.add(job("wide","one","hot","0.09"));
                await(atRetry);
                assertEquals(1,run.cpu.getActiveCount());
                assertEquals(2,run.cpu.getQueue().size());
                assertEquals(1,run.cpu.rejectionCount());
                assertEquals(3,probe.matching(e->is(e,"ACCEPTED",Stage.ALIGN)).size());
                assertEquals(3,probe.matching(e->is(e,"RETRY_WAIT",Stage.ALIGN)).getFirst().global());
                assertFalse(registry.unregister(run.cpu),"live owned lane removed");
                Files.writeString(run.out.resolve("frozen.txt"),run.cpu.view()+"\n");
                switch(order) {
                    case COORDINATOR -> run.scheduler.seal(Duration.ZERO);
                    case REGISTRY -> registry.close();
                    case EXECUTOR -> run.cpu.close();
                    case REPEATED -> {
                        registry.close(); registry.close();
                        run.cpu.close(); run.io.close();
                        run.scheduler.seal(Duration.ZERO); run.scheduler.seal(Duration.ZERO);
                    }
                    case INTERRUPTED -> {
                        Thread.currentThread().interrupt();
                        try { registry.close(); }
                        finally { assertTrue(Thread.interrupted(),"lost caller interrupt"); }
                    }
                    case SIMULTANEOUS -> {
                        peer=Thread.ofPlatform().name("test-close-peer").start(secondary);
                        startTogether.await(5,TimeUnit.SECONDS);
                        registry.close();
                        await(stopRequest);
                    }
                    case RAW_NOW -> {
                        var drained=run.cpu.shutdownNow();
                        assertEquals(2,drained.size());
                        assertTrue(run.cpu.shutdownNow().isEmpty());
                        // Deliberate replay of identical receipts, never another execution of the task.
                        drained.forEach(run.scheduler::neverStarted);
                    }
                    case CONTEXT -> { context.close(); assertFalse(context.isActive()); }
                }
                assertThrows(IllegalStateException.class,()->run.add(job("late","one","short1","0.10")));
                if(order!=Order.COORDINATOR && order!=Order.SIMULTANEOUS) {
                    assertEquals(PoolChange.Status.CLOSED,registry.change(new PoolChange("compute",1,2)).status());
                }
            } finally { proceed.countDown(); }
            var summary=run.finish(4);
            if(peer!=null) {
                assertSame(summary,secondary.get(5,TimeUnit.SECONDS));
                assertTrue(peer.join(Duration.ofSeconds(2)));
            }
            assertSame(summary,run.scheduler.finish(Duration.ZERO));
            run.scheduler.close(); run.scheduler.close();
            registry.close(); registry.close();
            assertTrue(interrupted.get());
            assertTrue(summary.forced());
            assertEquals(1,summary.failed());
            assertEquals(0,summary.succeeded());
            assertEquals(1,probe.matching(e->is(e,"CANCELLED",Stage.ALIGN) && e.work().slot()==0).size());
            assertEquals(1,probe.matching(e->is(e,"CANCEL_PENDING",Stage.ALIGN) && e.work().slot()==3).size());
            var reaped=probe.matching(e->is(e,"CANCEL_UNSTARTED",Stage.ALIGN));
            assertEquals(List.of(1,2),reaped.stream().map(e->e.work().slot()).sorted().toList());
            assertEquals(order==Order.RAW_NOW?2:0,probe.matching(e->e.name().equals("IGNORED_DUPLICATE")).size());
            assertTrue(probe.matching(e->e.name().equals("RETRY")||e.name().equals("WRITE_AUTHORIZED")).isEmpty());
            var status=rows(run.out.resolve("status.csv"));
            assertEquals(1,status.size());
            assertArrayEquals(new String[]{"wide","one","FAILED","TIMEOUT","4","0"},status.getFirst());
            assertFalse(Files.exists(run.out.resolve("results/wide")));
            assertFalse(Files.readString(run.out.resolve("diagnostics.txt")).contains("unresponsive"));
            var cpu=rows(run.out.resolve("counters.csv")).stream().filter(row->row[0].equals("compute")).findFirst().orElseThrow();
            assertEquals("5,4,1,0,2,1,0,1,2,1,5",String.join(",",Arrays.copyOfRange(cpu,1,12)));
            return String.join(",",Integer.toString(n),order.name(),cpu[1],cpu[2],cpu[3],cpu[5],cpu[8],cpu[9],
                    cpu[11],cpu[13],status.getFirst()[3],""+summary.registrations(),""+summary.residualPools(),
                    ""+summary.remainingBytes(),""+SimCompareApp.workerNames().size());
        } finally { proceed.countDown(); parked.countDown(); }
    }

    @Test void registrationClaimIsExclusiveAndAllOrNothing() throws IOException {
        var registry=pools(1,1,2);
        var cpu=registry.require("compute");
        var io=registry.require("io");
        var owner=new io.simcompare.pool.ManagedExecutor.CloseOwner() {
            @Override public void requestStop() { fail("partial ownership"); }
            @Override public void neverStarted(Runnable work) { fail("unexpected removal"); }
        };
        try(registry) {
            assertThrows(IllegalStateException.class,()->registry.bindOwner(owner,cpu,io,cpu));
        }
        assertTrue(registry.views().isEmpty());
        assertTrue(cpu.isTerminated() && io.isTerminated());
    }
}
