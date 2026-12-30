package dev.simcompare.service;
import io.simcompare.pool.*;
import java.nio.file.*;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
public class LifecycleRace {
  static void must(boolean condition,String why){if(!condition)throw new AssertionError(why);}
  static void waitFor(CountDownLatch l) {try {must(l.await(8,TimeUnit.SECONDS),"Latch timed out");}
    catch(InterruptedException x){ throw new RuntimeException(x);}}
  static void test(Path data,Path out,boolean registryFirst)throws Exception{
    var reg=new PoolRegistry();
    var cpu=new ManagedExecutor(new PoolSpec("compute",1,1,Duration.ofSeconds(1),2,"sc-cpu-",Duration.ofMillis(400)));
    var io=new ManagedExecutor(new PoolSpec("io",1,1,Duration.ofSeconds(1),2,"sc-io-",Duration.ofMillis(400)));
    reg.register("io",io);reg.register("compute",cpu);
    var first=new CountDownLatch(1);var pending=new CountDownLatch(1);
    var release=new CountDownLatch(1);var parked=new CountDownLatch(1);
    var interrupted=new CountDownLatch(1);var reaped=new AtomicInteger();
    var gate=new Observer(){
      @Override public void starting(Work w,ManagedExecutor p)throws Exception{
        if(w.stage()==Stage.ALIGN && w.slot()==0){first.countDown();try{parked.await(10,TimeUnit.SECONDS);}
          catch(InterruptedException e){interrupted.countDown();throw e;}}
      }
      @Override public void event(Trace.Event e){
        if(e.work().stage()==Stage.ALIGN && e.name().equals("ACCEPTED") && e.work().slot()==0)waitFor(first);
        if(e.work().stage()==Stage.ALIGN && e.name().equals("RETRY_WAIT")){pending.countDown();waitFor(release);}
        if(e.name().equals("CANCEL_UNSTARTED"))reaped.incrementAndGet();
      }
    };
    var lim=new Limits(2,1,6,6,8,2,1<<20,2<<20,8,Duration.ofMillis(5),Duration.ofMillis(25),Duration.ofSeconds(10));
    Path a=data.resolve("hot/ref.csv"), b=data.resolve("hot/sim.csv");
    var job=new BatchPlan.Job(new BatchPlan.Key("wide","one"),a,b,"0.09",Files.size(a)+Files.size(b));
    try(reg;var coord=new Coordinator(reg,lim,3,out,gate)){
      try{
        coord.submit(List.of(job));waitFor(pending);
        must(cpu.getQueue().size()==2 && cpu.rejectionCount()==1,"precondition");
        if(registryFirst)reg.close();
        coord.seal(Duration.ZERO);release.countDown();
        String label=registryFirst?"registry-first":"coordinator-first";
        try {
          var s=coord.finish(Duration.ofSeconds(4));
          must(s.computeHeld()==0 && s.ioHeld()==0 && s.remainingJobs()==0 && s.remainingBytes()==0 && s.residualPools()==0,"credit leak");
          System.out.println(label+" accounted, reaped="+reaped.get()+" "+s);
        }catch(IllegalStateException e){
          System.out.println(label+" failure="+e.getCause()+" reaped="+reaped.get()+" poolTerminated="+cpu.isTerminated()+" queue="+cpu.getQueue().size());
          if (!registryFirst) throw e;
        }
        must(interrupted.getCount()==0,"no running task interrupted");
      } finally {release.countDown();parked.countDown();}
    }
  }
  public static void main(String[]args)throws Exception{
    Path data=Path.of(args[0]).toRealPath();Path target=Files.createDirectory(Path.of(args[1]));
    for(int i=0;i<3;i++) for(boolean reg:new boolean[]{false,true})
       test(data,Files.createDirectory(target.resolve((reg?"reg-":"coord-")+i)),reg);
  }
}
