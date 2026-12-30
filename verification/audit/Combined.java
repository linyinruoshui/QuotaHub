import io.simcompare.pool.*;
import java.time.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;

public class Combined {
 static void ok(boolean actual) { if(!actual) throw new AssertionError(); }
 static ManagedExecutor create() {return new ManagedExecutor(new PoolSpec("p",1,1,Duration.ofSeconds(1),2,"check-",Duration.ofSeconds(2)));}
 static void scenario() throws Exception {
  try(var registry=new PoolRegistry()){
   var p=create();registry.register("p",p);var q=p.getQueue();
   var hold = new CountDownLatch(1);var first=new CountDownLatch(1);var started=new CountDownLatch(3);var finished=new CountDownLatch(4);
   var seen = new AtomicIntegerArray(4);
   var actions = new Runnable[4];
   for(int i=0;i<4;i++){final int n=i; actions[i]=()->{
    seen.incrementAndGet(n);first.countDown();started.countDown();
    try{hold.await();}catch(InterruptedException e){Thread.currentThread().interrupt();}finally{finished.countDown();}
   };}
   p.execute(actions[0]);ok(first.await(3,TimeUnit.SECONDS));
   p.execute(actions[1]);p.execute(actions[2]);ok(q.size()==2);
   try{p.execute(actions[3]);throw new AssertionError("refusal missing");}catch(RejectedExecutionException expected){}
   ok(p.rejectionCount()==1 && seen.get(3)==0);
   ok(registry.change(new PoolChange("p",3,4)).status()==PoolChange.Status.APPLIED);
   ok(started.await(3,TimeUnit.SECONDS));ok(q.isEmpty());
   p.execute(actions[3]);
   ok(registry.change(new PoolChange("p",1,1)).status()==PoolChange.Status.APPLIED);
   ok(p.getQueue()==q && q.size()==1);
   p.shutdown();
   ok(registry.change(new PoolChange("p",2,3)).status()==PoolChange.Status.CLOSED);
   hold.countDown();ok(finished.await(2,TimeUnit.SECONDS));ok(p.awaitTermination(3,TimeUnit.SECONDS));
   for(int i=0;i<4;i++)ok(seen.get(i)==1);
   ok(p.rejectionCount()==1&&p.getCompletedTaskCount()==4);
  }
 }
 public static void main(String[] args)throws Exception{
  for(int i=0;i<100;i++)scenario();
  System.out.println("PASS 100/100: each 4 tasks; 1 running+2 queued -> 4th rejected -> expand to 3/4 -> retry 4th -> shrink 1/1 -> shutdown -> update CLOSED -> 4 tasks each once");
  try(var r=new PoolRegistry()){
   var e=create();r.register("p",e);
   System.out.println("registry max=257: "+r.change(new PoolChange("p",1,257)).status());
   r.require("p").setMaximumPoolSize(257);
   System.out.println("raw setter actual max="+r.views().get("p").max());
  }
 }
}
