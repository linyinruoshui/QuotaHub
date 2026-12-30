package dev.simcompare.service;
import io.simcompare.pool.*;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import java.time.Duration;
class Three {
 static final Duration WAIT=Duration.ofSeconds(12);
 static final String[] names={"largeA","largeB","short"};
 static void expect(boolean b,String why){if(!b)throw new AssertionError(why);}
 static void await(CountDownLatch l){try{expect(l.await(5,TimeUnit.SECONDS),"latch timeout");}catch(InterruptedException e){throw new RuntimeException(e);}}
 static BatchPlan.Job job(Path dir,String batch) throws Exception{
  var d=dir.resolve(batch.startsWith("large")?"long100":"short1");
  Path a=d.resolve("ref.csv"),b=d.resolve("sim.csv");
  return new BatchPlan.Job(new BatchPlan.Key(batch,"same"),a,b,"0.10",Files.size(a)+Files.size(b));
 }
 public static void main(String[] args)throws Exception{
  Path data=Path.of(args[0]).toRealPath();
  for(int i=0;i<2;i++)for(int r=0;r<5;r++)run(data,Files.createDirectory(Path.of(args[1]+"-"+i+"-"+r)),i==1);
 }
 static void run(Path data,Path out,boolean tune) throws Exception{
  var pool=new PoolRegistry();
  var barrier=new CountDownLatch(3);
  var done=new Semaphore(0);
  Map<String,CountDownLatch> plans=new HashMap<>();
  for(String n:names)plans.put(n,new CountDownLatch(1));
  var first=new CountDownLatch(1);
  var allow=new CountDownLatch(tune?1:0);
  var changes=new ArrayList<PoolChange.Result>();
  var starts=ConcurrentHashMap.<String>newKeySet();
  var events=new ArrayList<Trace.Event>();
  var cpu=new ManagedExecutor(new PoolSpec("compute",3,3,WAIT,1,"sc-cpu-",WAIT)){
   @Override protected void afterExecute(Runnable r,Throwable t){ super.afterExecute(r,t);done.release();}
  };
  pool.register("compute",cpu);
  pool.register("io",new ManagedExecutor(new PoolSpec("io",2,2,WAIT,4,"sc-io-",WAIT)));
  var lim=new Limits(5,2,4,1,10,5,1000000,2000000,8,Duration.ofMillis(250),Duration.ofMillis(250),WAIT);
  var probe=new Observer(){
   int issued;
   public void starting(Work w, ManagedExecutor p){
    expect(starts.add(w.key()+":"+w.stage()+":"+w.taskId()),"double start");
    if(w.stage()==Stage.PLAN){barrier.countDown();await(plans.get(w.batch()));}
    if(w.stage()==Stage.ALIGN&&w.batch().equals("largeA")&&w.slot()==0){first.countDown();await(allow);}
   }
   public void event(Trace.Event e){
    events.add(e);
    var w=e.work();
    if(e.name().equals("ACCEPTED")&&w.stage()==Stage.PLAN&&++issued==3) {
      await(barrier);
      for(String n:names){
       plans.get(n).countDown();try{expect(done.tryAcquire(5,TimeUnit.SECONDS),"plan timeout");}catch(Exception x){throw new RuntimeException(x);}
      }
      if(tune){
        changes.add(pool.change(new PoolChange("compute",1,1)));
        for(long end=System.nanoTime()+2_000_000_000L;cpu.getPoolSize()>1&&System.nanoTime()<end;) Thread.yield();
        expect(cpu.getPoolSize()==1,"workers failed to retire");
      }
    }
    if(w.stage()==Stage.ALIGN&&w.slot()==0&&w.batch().equals("largeA")&&e.name().equals("ACCEPTED")) await(first);
    if(w.stage()==Stage.ALIGN&&w.batch().equals("short")&&e.name().equals("REJECTED")){
      changes.add(pool.change(new PoolChange("compute",3,4)));
      allow.countDown();
    }
   }
  };
  try(pool; var coord=new Coordinator(pool,lim,3,out,probe)){
    coord.submit(List.of(job(data,names[0]),job(data,names[1]),job(data,names[2])));
    var s=coord.finish(WAIT);
    expect(s.succeeded()==3&&s.computeHeld()==0&&s.ioHeld()==0&&s.residualPools()==0&&s.remainingBytes()==0,s.toString());
  }
  var aligns=events.stream().filter(e->e.work().stage()==Stage.ALIGN).toList();
  var start=aligns.stream().filter(e->e.work().batch().equals("short")&&e.name().equals("READY")).findFirst().orElseThrow();
  var accept=aligns.stream().filter(e->e.work().batch().equals("short")&&e.name().equals("ACCEPTED")).findFirst().orElseThrow();
  var rejected=aligns.stream().filter(e->e.work().batch().equals("short")&&e.name().equals("REJECTED")).toList();
  long between=aligns.stream().filter(e->e.seq()>start.seq()&&e.seq()<accept.seq()&&e.name().equals("ACCEPTED")).count();
  long afterRej=rejected.isEmpty()?0:aligns.stream().filter(e->e.seq()>rejected.getFirst().seq()&&e.seq()<accept.seq()&&e.name().equals("ACCEPTED")).count();
  expect(starts.size()==219,"starts "+starts.size());
  System.out.println(out+" starts="+starts.size()+" successful=3 shortRefused="+rejected.size()+" afterReady="+between+" afterRejection="+afterRej+" waitMs="+(accept.time()-start.time())/1000000.0+" changes="+changes.stream().map(x->x.status().name()).toList());
 }
}
