package dev.simcompare.service;

import dev.simcompare.persistence.*;
import dev.simcompare.persistence.Work.*;
import io.simcompare.pool.*;
import io.simcompare.starter.LocalPoolControl;
import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.boot.SpringApplication;
import org.springframework.context.ConfigurableApplicationContext;

import java.io.*;
import java.nio.file.*;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;

/**
 * Runs in a separate child JVM on an explicit test class path. It controls barriers through
 * the parent's stdin pipe only. No extra route, production component scan or admin socket.
 */
public final class LabMain implements Checkpoints {
    private final Path controls=Path.of(Database.Config.required("SC_PROBE_DIR"));
    private final List<Cut> cuts=new CopyOnWriteArrayList<>();
    private final Map<String,Lease> leases=new ConcurrentHashMap<>();
    private final Set<String> off=ConcurrentHashMap.newKeySet();
    private final AtomicInteger ioFailures=new AtomicInteger();
    private final AtomicBoolean rollback=new AtomicBoolean();
    private ConfigurableApplicationContext context;
    private PoolRegistry registry;
    private ManagedExecutor original;
    private Resident resident;
    private Database db;
    private Policy policy;
    private volatile Runnable repeatReport,repeatFlush;

    private record Cut(String label,String kind,String point,String job,String slots,AtomicInteger remaining,
                       CountDownLatch latch) {
        boolean matches(String point,String job,int slot) {
            if (!this.point.equals(point) || (!this.job.equals("*") && !this.job.equals(job))) return false;
            if (!slots.equals("*") && !Arrays.asList(slots.split(",")).contains(""+slot)) return false;
            return remaining.getAndUpdate(x -> x==0?0:x-1)>0;
        }
        void await() {
            long stop=System.nanoTime()+TimeUnit.SECONDS.toNanos(140);
            boolean interrupted=false;
            while (latch.getCount()>0) {
                long left=stop-System.nanoTime();
                if (left<=0) throw new IllegalStateException("probe deadline "+label);
                try { if (!latch.await(left,TimeUnit.NANOSECONDS)) throw new IllegalStateException("probe timeout "+label); }
                catch (InterruptedException e) {
                    interrupted=true;
                    if (!kind.equals("HARD")) break;
                }
            }
            if (interrupted) Thread.currentThread().interrupt();
        }
    }

    private static synchronized void emit(String line) {
        System.out.println("PROBE "+line+" at="+Instant.now());
    }

    @Override public boolean permitted(String action) { return !off.contains(action); }
    @Override public void claimed(Lease l) {
        if (leases.size()>=48) leases.remove(leases.keySet().iterator().next());
        leases.put(l.id(),l);
    }
    @Override public void submitted(Ticket t) {
        // Reservation committed, but the coordinator has not taken its local credit yet.
        hit("SUBMITTED_"+t.stage(),t.lease().id(),t.id(),t.slot());
    }

    // Keep all JDK offer, size and capacity behavior. Only a worker about to dequeue can wait.
    private final class GatedQueue extends ArrayBlockingQueue<Runnable> {
        private static final long serialVersionUID=1L;
        GatedQueue(int capacity) { super(capacity); }
        private void beforeTake() {
            if (Thread.currentThread().getName().startsWith("sc-cpu-"))
                hit("BEFORE_COMPUTE_TAKE","pool","",-1);
        }
        @Override public Runnable take() throws InterruptedException {
            beforeTake();
            return super.take();
        }
        @Override public Runnable poll(long timeout,TimeUnit unit) throws InterruptedException {
            beforeTake();
            return super.poll(timeout,unit);
        }
    }

    @Override public void input(Lease l) throws IOException {
        if (ioFailures.getAndUpdate(n -> n==0?0:n-1)>0) {
            emit("IO_FAULT "+l.id());
            // Produce a real NoSuchFileException in this test-only scratch directory.
            Files.readAllBytes(controls.resolve("absent_"+UUID.randomUUID()));
        }
    }
    @Override public void flushed(Ticket io,String plan,List<Slice> slices) {
        if (off.contains("NO_CAPTURE")) return;
        repeatFlush=() -> new Publications(db,policy,Checkpoints.NONE).flush(io,plan,slices);
    }
    @Override public void reported(Ticket t,String report,String snapshot,ObjectRef ref) {
        if (off.contains("NO_CAPTURE")) return;
        repeatReport=() -> new Publications(db,policy,Checkpoints.NONE).report(t,report,snapshot,ref);
    }
    @Override public void hit(String point,String job,String ticket,int slot) {
        for (var cut:cuts) {
            if (!cut.matches(point,job,slot)) continue;
            // No file access or blocking at transactional failure injection points.
            if (point.endsWith("_TX") || point.endsWith("_BEFORE_COMMIT"))
                throw new IllegalStateException("test rollback "+point);
            emit("HIT "+cut.label+" "+point+" "+job+" "+ticket+" "+slot);
            switch (cut.kind) {
                case "HARD","HOLD" -> cut.await();
                case "ERROR" -> throw new IllegalStateException("injected worker failure");
                case "LOST" -> throw new org.springframework.dao.DataAccessResourceFailureException("missing receipt");
                default -> throw new IllegalArgumentException("unknown cut type");
            }
            emit("LEFT "+cut.label+" "+job+" "+slot);
        }
    }

    private ManagedExecutor faulty(PoolSpec spec) {
        return new ManagedExecutor(spec) {
            @Override public void setCorePoolSize(int n) {
                if (rollback.compareAndSet(true,false)) throw new IllegalStateException("injected resize failure");
                super.setCorePoolSize(n);
            }
        };
    }
    private void start(String[] args) throws IOException {
        try (var paths=Files.list(controls)) {
            paths.map(x -> x.getFileName().toString()).filter(s -> s.startsWith("off-"))
                    .forEach(s -> off.add(s.substring(4)));
        }
        var app=new SpringApplication(ApiApp.class);
        app.addInitializers(child -> {
            child.getBeanFactory().registerSingleton("labProbes",this);
            if (off.contains("FREE_DEQUEUE"))
                child.getBeanFactory().registerSingleton("labQueues",(QueueFactory)GatedQueue::new);
            if (off.contains("ROLLBACK_POOL")) {
                child.getBeanFactory().addBeanPostProcessor(new BeanPostProcessor() {
                    @Override public Object postProcessBeforeInitialization(Object bean,String name) {
                        if (!name.equals("compute") || !(bean instanceof ManagedExecutor executor)) return bean;
                        executor.close();
                        return faulty(executor.spec());
                    }
                });
            }
        });
        context=app.run(args);
        registry=context.getBean(PoolRegistry.class);
        original=registry.require("compute");
        resident=context.getBean(Resident.class);
        db=context.getBean(Database.class);
        policy=context.getBean(Policy.class);
        emit("CONTROL_READY "+ProcessHandle.current().pid());
    }

    private String apply(int core,int max) {
        var control=LocalPoolControl.local(context);
        var before=original.getQueue();
        var receipt=control.applyWithReceipt(new PoolChange("compute",core,max));
        return receipt.result().status()+" notification="+receipt.notification()+" growth="+original.generation()
                +" same="+(registry.require("compute")==original && before==original.getQueue())
                +" core="+original.getCorePoolSize()+" max="+original.getMaximumPoolSize();
    }

    private String stale(Runnable action) {
        try { action.run(); return "WRITTEN"; }
        catch (Stale expected) { return "STALE matched=0"; }
    }

    private String command(String[] a) throws Exception {
        switch (a[1]) {
            case "CUT" -> {
                String phase=a[4];
                if (phase.endsWith("_TX") || phase.endsWith("_BEFORE_COMMIT")) {
                    if (!"ERROR".equals(a[3])) throw new IllegalArgumentException("transactional cut must throw");
                }
                cuts.add(new Cut(a[2],a[3],phase,a[5],a[6],new AtomicInteger(Integer.parseInt(a[7])),new CountDownLatch(1)));
            }
            case "GO" -> {
                for (var c:cuts) if (c.label.equals(a[2])) { c.latch.countDown(); cuts.remove(c); }
            }
            case "OFF" -> off.add(a[2]);
            case "ON" -> off.remove(a[2]);
            case "IO" -> ioFailures.set(Integer.parseInt(a[2]));
            case "TUNE" -> { return apply(Integer.parseInt(a[2]),Integer.parseInt(a[3])); }
            case "BURST" -> {
                StringBuilder changes=new StringBuilder();
                for (int i:new int[]{2,1,2,1,2}) changes.append(apply(i,i)).append('|');
                return changes.toString();
            }
            case "ROLLBACK" -> { rollback.set(true); return apply(2,2); }
            case "POOL" -> {
                var pool=registry.require(a[2]);
                return "generation="+pool.generation()+" size="+pool.getPoolSize()
                        +" active="+pool.getActiveCount()+" queued="+pool.getQueue().size()
                        +" remaining="+pool.getQueue().remainingCapacity()+" rejected="+pool.rejectionCount()
                        +" core="+pool.getCorePoolSize()+" max="+pool.getMaximumPoolSize()
                        +" queue="+System.identityHashCode(pool.getQueue());
            }
            case "DB_FACTS" -> { return DatabaseProbe.connections(db); }
            case "DB_READY" -> { return DatabaseProbe.readiness(db); }
            case "RENEW" -> {
                var l=Objects.requireNonNull(leases.get(a[2]));
                return "matched="+new LeaseQueue(db,policy,Checkpoints.NONE,l.owner()).renew(l);
            }
            case "FAIL" -> {
                var l=Objects.requireNonNull(leases.get(a[2]));
                return stale(() -> new Attempts(db,policy,Checkpoints.NONE).failure(l,null,"TEST_LATE",false));
            }
            case "AGAIN_REPORT" -> { return stale(Objects.requireNonNull(repeatReport)); }
            case "AGAIN_FLUSH" -> { return stale(Objects.requireNonNull(repeatFlush)); }
            case "DRAIN" -> resident.drain();
            case "FORCE" -> resident.requestStop();
            case "CLOSE" -> resident.close();
            case "LOSE_POOL" -> original.shutdown();
            case "REGISTRY_CLOSE" -> { registry.close(); registry.close(); }
            case "HARD_CLOSE" -> { original.shutdownNow(); original.shutdownNow(); }
            case "STATE" -> {
                return "terminated="+original.isTerminated()+" unbound="+BindingProbe.unbound(original)
                        +" size="+registry.views().size()+" active="+original.getActiveCount()
                        +" queued="+original.getQueue().size();
            }
            case "REPLACE" -> {
                if (!registry.unregister(original,resident)) throw new IllegalStateException("owner mismatch");
                registry.register("compute",new ManagedExecutor(original.spec()));
            }
            case "USE_NEW" -> {
                var replacement=registry.require("compute");
                var f=ManagedTasks.supplyAsync(replacement,() -> replacement.owns(Thread.currentThread()));
                return "replacement="+(replacement!=original)+" owns="+f.get(3,TimeUnit.SECONDS)
                        +" oldUnbound="+BindingProbe.unbound(original);
            }
            default -> throw new IllegalArgumentException("unknown command");
        }
        return "OK";
    }

    public static void main(String[] args) throws Exception {
        var p=new LabMain();
        p.start(args);
        try (var in=new BufferedReader(new InputStreamReader(System.in))) {
            for (String line;(line=in.readLine())!=null && !line.equals("STOP");) {
                var a=line.split(" ");
                try { emit("ACK "+a[0]+" "+p.command(a)); }
                catch (Throwable error) {
                    emit("FAIL "+a[0]+" "+error.getClass().getName());
                    error.printStackTrace(System.err);
                }
            }
        } finally {
            p.cuts.forEach(c -> c.latch.countDown());
            p.context.close();
            emit("CONTEXT_EXIT terminated="+p.original.isTerminated()+" unbound="+BindingProbe.unbound(p.original)
                    +" views="+p.registry.views().size());
        }
    }
}
