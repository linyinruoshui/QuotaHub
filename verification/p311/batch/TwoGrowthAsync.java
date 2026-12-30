package dev.simcompare.service;
import io.simcompare.pool.*;
import java.nio.file.*;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import static java.util.concurrent.TimeUnit.*;
/**
 * Test two successive effective increases with an unmodified ManagedExecutor and its stock queue.
 * The only test rendezvous are Observer callbacks. No rejection or queue implementation is faked.
 */
public final class TwoGrowthAsync {
    static void require(boolean ok,String why) {if(!ok)throw new AssertionError(why);}
    static void await(CountDownLatch c) {
        try {require(c.await(8,SECONDS),"barrier");}
        catch(InterruptedException e){throw new AssertionError(e);}
    }
    static PoolSpec spec(String id){return new PoolSpec(id,1,1,Duration.ofSeconds(30),1,id.equals("io")?"sc-io-":"sc-cpu-",Duration.ofSeconds(1));}
    static void increase(PoolRegistry reg,int core) {
        require(reg.change(new PoolChange("compute",core,2)).status()==PoolChange.Status.APPLIED,"growth failed");
    }
    static boolean run(Path out,String mode,int number) throws Exception {
        Files.createDirectory(out);
        String csv="channel,frame,value\nA,0,1\nA,1,1\nA,2,1\n";
        Path r=Files.writeString(out.resolve("ref.csv"),csv), s=Files.writeString(out.resolve("sim.csv"),csv);
        var job=new BatchPlan.Job(new BatchPlan.Key("B","E"),r,s,"0.10",Files.size(r)+Files.size(s));
        var first=new CountDownLatch(1);var hold=new CountDownLatch(1);var second=new CountDownLatch(1);
        var calls=new AtomicIntegerArray(3);
        var elapsed=new AtomicLong(-1);var waitAt=new AtomicLong(-1);var utc=new AtomicLong(-1);
        var queued=new AtomicInteger(-1);
        var cpu=new ManagedExecutor(spec("compute"));
        var limits=new Limits(1,1,3,3,4,1,16384,16384,8,Duration.ofMillis(5),Duration.ofMillis(250),Duration.ofSeconds(20));
        try(var reg=new PoolRegistry()){
            reg.register("io",new ManagedExecutor(spec("io")));reg.register("compute",cpu);
            var open=new CountDownLatch(1);var tuned=new CountDownLatch(1);
            var tuner=Thread.ofPlatform().name("independent-config").start(()->{
                try {await(open);increase(reg,2);if(mode.equals("core_taken"))await(second);}
                finally {tuned.countDown();}
            });
            Observer obs=new Observer(){
                public void starting(Work w,ManagedExecutor executor){
                    if(w.stage()!=Stage.ALIGN)return;
                    calls.incrementAndGet(w.slot());
                    if(w.slot()==0){first.countDown();await(hold);}
                    if(w.slot()==1)second.countDown();
                }
                public void event(Trace.Event e){
                    if(e.work().stage()!=Stage.ALIGN)return;
                    if(e.name().equals("ACCEPTED")&&e.work().slot()==0)await(first);
                    if(e.name().equals("RETRY_WAIT")&&e.work().attempt()==7){
                        require(cpu.rejectionCount()==7 && cpu.getQueue().size()==1,"expected 7 true refusals");
                        waitAt.set(e.time());utc.set(System.nanoTime());
                        increase(reg,1);
                        if (mode.equals("both_before")){open.countDown();await(tuned);}
                    }
                    if(e.name().equals("RETRY")&&e.work().attempt()==8){
                        elapsed.set(e.time()-waitAt.get());
                        if(!mode.equals("both_before")){
                            open.countDown();await(tuned);
                        }
                        queued.set(cpu.getQueue().size());
                    }
                    if(e.work().attempt()==8 && (e.name().equals("REJECTED") || e.name().equals("ACCEPTED"))){
                        utc.set(System.nanoTime()-utc.get());hold.countDown();
                    }
                }
            };
            try(var c=new Coordinator(reg,limits,1,out,obs)){
                c.submit(List.of(job));
                var summary=c.finish(Duration.ofSeconds(20));
                String row=Files.readAllLines(out.resolve("status.csv")).get(1);
                System.out.printf("run=%d mode=%s rejections=%d retry_us=%d outcome_us=%d gen=%d queuedAtRetry=%d starts=%s exit=%d result=%s%n",
                    number,mode,cpu.rejectionCount(),elapsed.get()/1000,utc.get()/1000,cpu.generation(),queued.get(),calls,summary.exitCode(),row);
                boolean ok=summary.exitCode()==0&&cpu.rejectionCount()==7&&calls.get(0)==1&&calls.get(1)==1&&calls.get(2)==1;
                boolean failed=summary.exitCode()==4&&cpu.rejectionCount()==8&&calls.get(2)==0&&row.contains("FAILED,OVERLOADED");
                require((ok||failed)&&elapsed.get()>=0&&elapsed.get()<250000000L&&cpu.generation()==2,"unexpected result");
                return ok;
            }finally{hold.countDown();open.countDown();tuner.join(5000);}
        }
    }
    public static void main(String[] args)throws Exception{
        Path p=Files.createDirectory(Path.of(args[0])).toRealPath();int failed=0;
        for (int i=0;i<10;i++){
            require(run(p.resolve("both"+i),"both_before",i),"control both before");
            require(run(p.resolve("ready"+i),"core_taken",i),"control both taken");
            if(!run(p.resolve("split"+i),"split",i))failed++;
        }
        System.out.println("overloaded_after_two_effective_increases="+failed+"/10");
        require(failed==0,"last replay refused between two effective increases");
    }
}
