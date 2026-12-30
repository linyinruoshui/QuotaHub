package dev.simcompare.service;
import io.simcompare.pool.*;
import java.nio.file.*;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import static java.util.concurrent.TimeUnit.*;
/** Real counted executor and standard queue. The tuning thread never waits on or coordinates with a RETRY. */
public final class TwoGrowthFree {
    static void require(boolean ok,String why) {if(!ok)throw new AssertionError(why);}
    static void await(CountDownLatch c) {
        try {require(c.await(8,SECONDS),"barrier");}
        catch(InterruptedException e){throw new AssertionError(e);}
    }
    static PoolSpec spec(String id){return new PoolSpec(id,1,1,Duration.ofSeconds(30),1,id.equals("io")?"sc-io-":"sc-cpu-",Duration.ofSeconds(1));}
    static void increase(PoolRegistry reg,int core,int max) {
        require(reg.change(new PoolChange("compute",core,max)).status()==PoolChange.Status.APPLIED,"growth failed");
    }
    static boolean run(Path out,int number,int budget,int gap,String mode) throws Exception {
        Files.createDirectory(out);
        String csv="channel,frame,value\nA,0,1\nA,1,1\nA,2,1\n";
        Path r=Files.writeString(out.resolve("ref.csv"),csv), s=Files.writeString(out.resolve("sim.csv"),csv);
        var job=new BatchPlan.Job(new BatchPlan.Key("B","E"),r,s,"0.10",Files.size(r)+Files.size(s));
        var first=new CountDownLatch(1);var hold=new CountDownLatch(1);var waiting=new CountDownLatch(1);
        var calls=new AtomicIntegerArray(3);
        var cpu=new ManagedExecutor(spec("compute"));
        var limits=new Limits(1,1,3,3,4,1,16384,16384,budget,Duration.ofMillis(budget==8?5:250),Duration.ofMillis(250),Duration.ofSeconds(20));
        try(var reg=new PoolRegistry()){
            reg.register("io",new ManagedExecutor(spec("io")));reg.register("compute",cpu);
            Observer obs=new Observer(){
                public void starting(Work w,ManagedExecutor executor){
                    if(w.stage()!=Stage.ALIGN)return;
                    calls.incrementAndGet(w.slot());
                    if(w.slot()==0){first.countDown();await(hold);}
                }
                public void event(Trace.Event e){
                    if(e.work().stage()!=Stage.ALIGN)return;
                    if(e.name().equals("ACCEPTED")&&e.work().slot()==0)await(first);
                    if(e.name().equals("RETRY_WAIT")&&e.work().attempt()==budget-1)waiting.countDown();
                    if(e.work().attempt()==budget && (e.name().equals("REJECTED") || e.name().equals("ACCEPTED")))hold.countDown();
                }
            };
            try(var c=new Coordinator(reg,limits,1,out,obs)){
                c.submit(List.of(job));
                try{
                    await(waiting);
                    require(cpu.rejectionCount()==budget-1 && cpu.getQueue().size()==1,"precondition");
                    // This thread has no access to RETRY. For burst, both increases run on this external thread.
                    if (mode.equals("burst")){
                        increase(reg,1,2);
                        if (gap>0) {
                            long start=System.nanoTime();
                            while(System.nanoTime()-start<gap)Thread.onSpinWait();
                        }
                        increase(reg,2,2);
                    }else if(mode.equals("one"))increase(reg,2,2);
                    else increase(reg,1,2);
                }catch(Throwable t){hold.countDown();throw t;}
                var summary=c.finish(Duration.ofSeconds(20));
                String row=Files.readAllLines(out.resolve("status.csv")).get(1);
                var log=Files.readAllLines(out.resolve("replays.csv"));
                var replay=log.stream().map(sx->sx.split(",")).filter(t->t[5].equals(""+budget)&&t[7].equals("GROWTH")).findFirst().orElseThrow();
                boolean ok=summary.exitCode()==0&&cpu.rejectionCount()==budget-1&&calls.get(0)==1&&calls.get(1)==1&&calls.get(2)==1;
                boolean failed=summary.exitCode()==4&&cpu.rejectionCount()==budget&&calls.get(2)==0&&row.contains("FAILED,OVERLOADED");
                System.out.printf("run=%d budget=%d gap_ns=%d mode=%s rejections=%d consumed=%s gen=%d starts=%s exit=%d result=%s%n",
                    number,budget,gap,mode,cpu.rejectionCount(),replay[11],cpu.generation(),calls,summary.exitCode(),row);
                require((ok||failed)&&cpu.generation()==(mode.equals("burst")?2:1),"unexpected result");
                if(failed)require(replay[11].equals("1") && log.getLast().split(",")[7].equals("SATURATED"),"unexpected failure mode");
                return ok;
            }finally{hold.countDown();}
        }
    }
    public static void main(String[] args)throws Exception{
        Path p=Files.createDirectory(Path.of(args[0])).toRealPath();int failed=0;
        int budget=Integer.parseInt(args[1]),count=Integer.parseInt(args[2]),fixedGap=Integer.parseInt(args[3]);
        for(int i=0;i<count;i++){
            int gap=fixedGap>=0?fixedGap:new int[]{0,2000,5000,8000,10000,13000,15000,20000,30000,50000}[i%10];
            if(i%10==0){
                require(run(p.resolve("one"+i),i,budget,0,"one"),"single 2/2");
                require(run(p.resolve("max"+i),i,budget,0,"max"),"single 1/2");
            }
            if(!run(p.resolve("burst"+i),i,budget,gap,"burst"))failed++;
        }
        System.out.println("overloaded_in_external_burst="+failed+"/"+count);
        require(failed==0,"consecutive increases spent last attempt");
    }
}
