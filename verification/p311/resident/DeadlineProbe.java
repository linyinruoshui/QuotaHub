package dev.simcompare.service;
import dev.simcompare.persistence.*;
import dev.simcompare.persistence.Work.*;
import io.simcompare.pool.*;
import java.time.*;
import java.nio.file.*;
import java.util.concurrent.*;
import java.util.function.*;
/** Load P3.1's actual Resident, Heartbeats, LeaseQueue, Attempts and Fenced from api.jar. No real MySQL here. */
public class DeadlineProbe {
 public static void main(String[] args)throws Exception{
  var registry=new PoolRegistry();
  for(String name:new String[]{"io","compute"})registry.register(name,new ManagedExecutor(new PoolSpec(name,1,1,Duration.ofSeconds(1),4,"audit-",Duration.ofSeconds(2))));
  var policy=new Policy(Integer.parseInt(args[3]),Integer.parseInt(args[4]),5,3,3);
  var limits=new Limits(6,2,12,4,512,1,1048576,4194304,8,Duration.ofMillis(5),Duration.ofMillis(250),Duration.ofSeconds(4));
  var entered=new CountDownLatch(1);var go=new CountDownLatch(1);
  Pipeline.Factory factory=l->new Pipeline(){
    public String first(){return "READ";}
    public Object execute(Ticket t)throws Exception{if(l.epoch()==1 && Boolean.parseBoolean(args[5])){Thread.sleep(4130);throw new java.io.IOException("controlled first READ failure");} entered.countDown();if(!go.await(30,TimeUnit.SECONDS))throw new AssertionError();return null;}
    public void commit(Ticket t,Object x){throw new AssertionError("unexpected stale work");}
    public boolean confirmed(Ticket t,Object x){throw new AssertionError();}
    public void advance(Ticket t,Object x,BiConsumer<String,Integer> ready){throw new AssertionError();}
  };
  System.out.println("Java control flow with synthetic, serial SQLite rows. No real MySQL transactions or locks.");
  try(var db=new Database(args[0],args[1]);var owner=new Resident(registry,new GateAuth(),db,factory,Checkpoints.NONE,limits,policy,Path.of(args[2]))){
   String query="SELECT state,epoch,code, (UTC_TIMESTAMP(6)-deadline_at)/1000 AS past_deadline_ms, (lease_until-deadline_at)/1000 AS lease_beyond_deadline_ms,lease_until<=UTC_TIMESTAMP(6) AS expired,deadline_at<=UTC_TIMESTAMP(6) AS due FROM sc_job";
   try{
     if(!entered.await(8,TimeUnit.SECONDS))throw new AssertionError("read never started");
     System.out.println("started "+db.metadata.run(query));
     for(int i=0;i<250;i++) {
       var z=db.metadata.run(query).get(0);
       if(z.get("past_deadline_ms").asInt()>=5050) break;
       Thread.sleep(60);
     }
     var z=db.metadata.run(query).get(0);
     System.out.println("deadline+5s worker held: "+z);
     for(int i=0;i<320;i++) {
       if(db.metadata.run(query).get(0).get("state").asText().equals("FAILED")) break;
       Thread.sleep(60);
     }
     var last=db.metadata.run(query).get(0);
     System.out.println("settlement worker still held: "+last);
     if(!last.get("code").asText().equals("JOB_DEADLINE"))throw new AssertionError("no terminal");
   }finally{go.countDown();}
   Thread.sleep(700);
   System.out.println("worker returned "+db.metadata.run(query));
   System.out.println("evidence "+db.metadata.run("SELECT (SELECT COUNT(*) FROM sc_event WHERE event_name='JOB_TERMINAL') AS terminals, (SELECT fail_count FROM sc_batch) AS failures, (SELECT COUNT(*) FROM sc_attempt WHERE state='ABANDONED') AS abandoned, lease_until IS NULL AND lease_owner IS NULL AS cleared, (finished_at-deadline_at)/1000 AS settled_ms FROM sc_job"));
  }
 }
}
