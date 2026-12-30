import io.simcompare.pool.*;
import io.simcompare.starter.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import org.springframework.boot.*;
import org.springframework.boot.autoconfigure.*;
import org.springframework.context.*;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.event.EventListener;

public class PoolProbe {
 static PoolSpec spec(String id,int capacity, long ms) {
    return new PoolSpec(id,1,2,Duration.ofMillis(100),capacity,"audit-"+id+"-",Duration.ofMillis(ms));
 }
 static void check(boolean ok){if(!ok) throw new AssertionError();}
 static void resizing() throws Exception{
    try (var registry = new PoolRegistry()){
        var pool = new ManagedExecutor(spec("cpu",7,2000));registry.register("cpu",pool);
        var counter = new AtomicIntegerArray(8);
        var first = new CountDownLatch(1);
        var three = new CountDownLatch(3);
        var release=new CountDownLatch(1);
        var done=new CountDownLatch(8);
        var queue=pool.getQueue();
        for(int i=0;i<8;i++){
          int id=i;
          pool.execute(()->{counter.incrementAndGet(id);first.countDown();three.countDown();try{release.await();}catch(InterruptedException x){Thread.currentThread().interrupt();}finally{done.countDown();}});
        }
        check(first.await(2,TimeUnit.SECONDS));
        check(queue.size()==7);
        check(registry.change(new PoolChange("cpu",3,4)).status()==PoolChange.Status.APPLIED);
        check(three.await(2,TimeUnit.SECONDS));
        check(registry.change(new PoolChange("cpu",1,1)).status()==PoolChange.Status.APPLIED);
        check(queue==pool.getQueue());
        check(queue.size()==5);
        check(registry.change(new PoolChange("cpu",2,1)).status()==PoolChange.Status.INVALID);
        check(registry.change(new PoolChange("cpu",1,1,5,null)).status()==PoolChange.Status.INVALID);
        release.countDown();
        check(done.await(2,TimeUnit.SECONDS));
        for(int n=0;n<8;n++)check(counter.get(n)==1);
        check(registry.change(new PoolChange("cpu",0,1)).status()==PoolChange.Status.APPLIED);
        check(pool.submit(()->"ok").get(3,TimeUnit.SECONDS).equals("ok"));
    }
 }
 static void fallback() throws Exception{
   var registry=new PoolRegistry();var pool=new ManagedExecutor(spec("sample",1,600));
   registry.register("sample",pool);
   var start=new CountDownLatch(1);var screen=new CountDownLatch(1);
   pool.execute(()->{start.countDown();try{screen.await();}catch(InterruptedException x){Thread.currentThread().interrupt();}});
   check(start.await(2,TimeUnit.SECONDS));
   var queued=pool.submit(()->42);
   check(pool.getQueue().size()==1);
   registry.close();
   System.out.println("registryClose terminated="+pool.isTerminated()+" registryEmpty="+registry.views().isEmpty()+" queue="+pool.getQueue().size()+" queuedFutureDone="+queued.isDone()+" cancelled="+queued.isCancelled());
   try{System.out.println("get="+queued.get(100,TimeUnit.MILLISECONDS));}catch(TimeoutException ex){System.out.println("future get=TIMEOUT");}finally{queued.cancel(false);}
 }
 @Configuration(proxyBeanMethods=false) @EnableAutoConfiguration @EnableManagedPools static class Root {
   @Bean(destroyMethod="") @ManagedPool("a") ManagedExecutor mother(){return new ManagedExecutor(spec("a",4,1000));}
 }
 @Configuration(proxyBeanMethods=false) @EnableAutoConfiguration @EnableManagedPools static class Child {
   @Bean(destroyMethod="") @ManagedPool("a") ManagedExecutor newborn(){return new ManagedExecutor(spec("a",4,1000));}
 }
 @Configuration(proxyBeanMethods=false) @EnableAutoConfiguration @EnableManagedPools static class BadObserver {
   @Bean(destroyMethod="") @ManagedPool("p") ManagedExecutor pool(){return new ManagedExecutor(spec("p",4,1000));}
   @EventListener public void received(PoolChange.Result result){throw new IllegalStateException("observer failed");}
 }
 static ConfigurableApplicationContext context(Class<?> cls,ConfigurableApplicationContext parent) {
   var app=new SpringApplication(cls);
   app.setWebApplicationType(WebApplicationType.NONE);app.setRegisterShutdownHook(false);
   if(parent!=null)app.addInitializers(c->c.setParent(parent));
   return app.run("--spring.main.banner-mode=off","--logging.level.root=OFF");
 }
 static void hierarchy() throws Exception {
   try(var parent=context(Root.class,null)){
      var root=parent.getBean(PoolRegistry.class);
      ManagedExecutor own=null;
      try(var child=context(Child.class,parent)){
        own=child.getBean("newborn",ManagedExecutor.class);
        own.prestartCoreThread();
        var cr=child.getBean(PoolRegistry.class);
        System.out.println("hierarchy sameRegistry="+(cr==root)+" ownChildRegistry="+child.getBeansOfType(PoolRegistry.class).size()+" childResolvesOwn="+(cr.require("a")==own));
        child.getBean(LocalPoolControl.class).apply(new PoolChange("a",3,4));
        System.out.println("after child change parentCore="+root.require("a").getCorePoolSize()+" childCore="+own.getCorePoolSize());
      }finally{
        if(own!=null){System.out.println("child context closed: newborn terminated="+own.isTerminated()+" activePoolSize="+own.getPoolSize());own.close();}
      }
   }
 }
 static void observerFailure(){
   try(var ctx=context(BadObserver.class,null)){
    var registry=ctx.getBean(PoolRegistry.class);var ctrl=ctx.getBean(LocalPoolControl.class);
    try {System.out.println(ctrl.apply(new PoolChange("p",3,4)));}catch(Exception ex){System.out.println("listener exception passed to caller="+ex+" actualCore="+registry.require("p").getCorePoolSize()+" actualMax="+registry.require("p").getMaximumPoolSize());}
   }
 }
 public static void main(String[] args)throws Exception{
   for(int i=0;i<20;i++)resizing();
   System.out.println("resizing stress=20/20 each 8 tasks once, fixed queue, zero-core task ok");
   fallback();hierarchy(); observerFailure();
 }
}
