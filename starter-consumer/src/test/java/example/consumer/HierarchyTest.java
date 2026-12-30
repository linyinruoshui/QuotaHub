package example.consumer;

import io.simcompare.pool.*;
import io.simcompare.starter.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.context.event.EventListener;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.LinkedBlockingQueue;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(35)
class HierarchyTest {
    static final PoolChange grow = new PoolChange("a",3,4);
    static final PoolChange reset = new PoolChange("a",1,2);

    static class Capture {
        final List<ManagedExecutor> pools=new ArrayList<>();
        final List<PoolChange.Result> results=new ArrayList<>();
        boolean fail;
        ManagedExecutor create() {
            var executor=new ManagedExecutor(StarterTest.spec("a"));
            pools.add(executor);
            assertTrue(executor.prestartCoreThread());
            return executor;
        }
        @EventListener public void result(PoolChange.Result result) {
            assertFalse(Thread.holdsLock(pools.getFirst()));
            results.add(result);
            if (fail) {
                fail=false;
                throw new IllegalStateException("observer failed");
            }
        }
    }

    @Configuration(proxyBeanMethods=false) @EnableAutoConfiguration @EnableManagedPools
    static class Active {
        @Bean(destroyMethod="") @ManagedPool("a") ManagedExecutor sample(Capture c) { return c.create(); }
    }

    @Configuration(proxyBeanMethods=false) @EnableAutoConfiguration @EnableManagedPools
    static class Custom extends Active {
        @Bean @Primary PoolRegistry customRegistry() { return new PoolRegistry(); }
        @Bean QueueFactory customQueue() { return LinkedBlockingQueue::new; }
    }

    @Configuration(proxyBeanMethods=false) @EnableAutoConfiguration
    static class Unmarked {
        @Bean(destroyMethod="") @ManagedPool("a") ManagedExecutor sample(Capture c) { return c.create(); }
    }

    @Configuration(proxyBeanMethods=false) @EnableAutoConfiguration @EnableManagedPools
    static class Conflict extends Active {
        @Bean(destroyMethod="") @ManagedPool("a") ManagedExecutor duplicate(Capture c) { return c.create(); }
    }

    static ConfigurableApplicationContext open(Class<?> type, ConfigurableApplicationContext parent,
                                               Capture capture, String... options) {
        var app=new SpringApplication(type);
        app.setWebApplicationType(WebApplicationType.NONE);
        app.setRegisterShutdownHook(false);
        app.setLogStartupInfo(false);
        app.addInitializers(ctx -> {
            if (parent!=null) ctx.setParent(parent);
            ctx.getBeanFactory().registerSingleton("capture",capture);
        });
        var args=new ArrayList<>(List.of("--spring.main.banner-mode=off","--logging.level.root=OFF"));
        args.addAll(List.of(options));
        return app.run(args.toArray(String[]::new));
    }

    static <T> T only(ConfigurableApplicationContext ctx,Class<T> type) {
        var local=ctx.getBeansOfType(type);
        assertEquals(1,local.size(),type.toString());
        return local.values().iterator().next();
    }

    static PoolChange.Sizes sizes(ManagedExecutor pool) {
        return new PoolChange.Sizes(pool.getCorePoolSize(),pool.getMaximumPoolSize());
    }

    static void expect(ManagedExecutor pool,int core,int max) {
        assertEquals(new PoolChange.Sizes(core,max),sizes(pool));
    }

    static void record(String file,String line) throws Exception {
        var dir=Path.of(System.getProperty("sc.evidence")).resolve("F2");
        Files.createDirectories(dir);
        Files.writeString(dir.resolve(file+".txt"),line+"\n");
    }

    static void inactive(ConfigurableApplicationContext ctx) {
        for (var type: List.of(PoolRegistry.class,LocalPoolControl.class,ManagedPoolRegistrar.class,
                QueueFactory.class,PoolProperties.class))
            assertTrue(ctx.getBeansOfType(type).isEmpty(),type.toString());
        assertThrows(IllegalStateException.class,() -> LocalPoolControl.local(ctx));
    }

    @Test void sameNameWithDirectAndPublishedRequestsChildClosesParentContinues() throws Exception {
        var up=new Capture();
        var down=new Capture();
        try (var parent=open(Active.class,null,up);var child=open(Active.class,parent,down)) {
            for (var type : List.of(PoolRegistry.class, LocalPoolControl.class, ManagedPoolRegistrar.class,
                    PoolProperties.class,PoolMarker.class))
                assertNotSame(only(parent,type),only(child,type),type.toString());
            only(parent,QueueFactory.class);
            only(child,QueueFactory.class);
            var pr=only(parent,PoolRegistry.class);
            var cr=only(child,PoolRegistry.class);
            var pc=LocalPoolControl.local(parent);
            var cc=LocalPoolControl.local(child);
            var p=pr.require("a");
            var c=cr.require("a");
            assertSame(up.pools.getFirst(),p);
            assertSame(down.pools.getFirst(),c);
            assertNotSame(p,c);
            var worker=c.submit(Thread::currentThread).get(2,SECONDS);
            expect(p,1,2); expect(c,1,2);
            var actual=cc.apply(grow);
            assertEquals(PoolChange.Status.APPLIED,actual.status());
            expect(p,1,2); expect(c,3,4);
            child.publishEvent(cc.command(reset));
            expect(p,1,2); expect(c,1,2);
            child.publishEvent(cc.command(grow));
            expect(p,1,2); expect(c,3,4);
            child.publishEvent(reset);
            child.publishEvent(grow);
            expect(p,1,2); expect(c,3,4);
            assertEquals(5,down.results.size());
            assertTrue(down.results.stream().allMatch(x -> x.status()==PoolChange.Status.APPLIED));
            assertTrue(up.results.isEmpty());
            assertTrue(pc.lastReceipt().isEmpty());
            assertEquals(2,pc.ignoredUntargeted());
            String snapshot="direct="+actual+"\nparent="+sizes(p)+" child="+sizes(c)
                    +"\nparent notifications="+up.results.size()+" child notifications="+down.results.size();
            child.close();
            worker.join(2000);
            assertFalse(worker.isAlive());
            assertTrue(c.isTerminated()); assertEquals(0,c.getPoolSize()); assertTrue(cr.views().isEmpty());
            assertEquals("alive",p.submit(() -> "alive").get(2,SECONDS));
            expect(p,1,2);
            record("hierarchy",snapshot+"\nchild terminated="+c.isTerminated()+" threads="+c.getPoolSize()
                    +" parent live="+!p.isShutdown());
        }
        assertTrue(up.pools.getFirst().isTerminated());
    }

    @Test void parentOverrideAndLocalPropertyBindingCannotCaptureChild() throws Exception {
        var up=new Capture();
        var down=new Capture();
        try (var root=open(Custom.class,null,up,"--simcompare.pool.specs.external.core=5");
             var child=open(Active.class,root,down,"--simcompare.pool.specs.external.core=7")) {
            assertNotSame(only(root,QueueFactory.class),only(child,QueueFactory.class));
            assertEquals(5,only(root,PoolProperties.class).specs().get("external").core());
            assertEquals(7,only(child,PoolProperties.class).specs().get("external").core());
            assertSame(up.pools.getFirst(),only(root,PoolRegistry.class).require("a"));
            assertSame(down.pools.getFirst(),only(child,PoolRegistry.class).require("a"));
            child.publishEvent(LocalPoolControl.local(child).command(grow));
            expect(up.pools.getFirst(),1,2); expect(down.pools.getFirst(),3,4);
            assertTrue(up.results.isEmpty());
            assertEquals(1,down.results.size());
        }
        record("override","independent properties 5/7, child owns id a despite parent @Primary");
    }

    @Test void parentOnlyAndExplicitlyDisabledChildDoNotInheritManagement() throws Exception {
        for (var type:List.of(Unmarked.class,Active.class)) {
            var up=new Capture();
            var down=new Capture();
            try (var parent=open(Active.class,null,up);
                 var child=open(type,parent,down,"--simcompare.pool.enabled="+(type==Unmarked.class))) {
                inactive(child);
                child.publishEvent(grow);
                assertEquals(1,LocalPoolControl.local(parent).ignoredUntargeted());
                expect(up.pools.getFirst(),1,2);
                expect(down.pools.getFirst(),1,2);
                assertTrue(up.results.isEmpty()); assertTrue(down.results.isEmpty());
                child.close();
                assertFalse(down.pools.getFirst().isShutdown());
                assertEquals(7,up.pools.getFirst().submit(() -> 7).get(2,SECONDS));
            } finally { down.pools.forEach(ManagedExecutor::close); }
        }
        record("parent-only","unmarked and explicitly disabled child have no local management. Parent unchanged");
    }

    @Test void plainSpringChildCannotForwardBareChangesToItsBootParent() throws Exception {
        var up=new Capture();
        try (var parent=open(Active.class,null,up);var child=new AnnotationConfigApplicationContext()) {
            child.setParent(parent);
            child.refresh();
            inactive(child);
            child.publishEvent(grow);
            expect(up.pools.getFirst(),1,2);
            assertTrue(up.results.isEmpty());
            assertEquals(1,LocalPoolControl.local(parent).ignoredUntargeted());
        }
        record("plain-child","post-refresh bare request from a non-Boot child ignored by parent");
    }

    @Test void onlyChildEnabledManagesOwnBean() throws Exception {
        var up=new Capture();
        var down=new Capture();
        try (var parent=open(Unmarked.class,null,up);var child=open(Active.class,parent,down)) {
            inactive(parent);
            child.publishEvent(grow);
            expect(up.pools.getFirst(),1,2); expect(down.pools.getFirst(),3,4);
            assertTrue(up.results.isEmpty()); assertEquals(1,down.results.size());
            child.close();
            assertTrue(down.pools.getFirst().isTerminated());
            assertFalse(up.pools.getFirst().isShutdown());
        } finally { up.pools.forEach(ManagedExecutor::close); }
        record("child-only","child managed and terminated, unmanaged parent unchanged");
    }

    @Test void siblingsAndTargetedAncestorDoNotCrossApply() throws Exception {
        var up=new Capture();
        var left=new Capture();
        var right=new Capture();
        try (var root=open(Active.class,null,up);var a=open(Active.class,root,left);var b=open(Active.class,root,right)) {
            assertEquals(3,Set.of(only(root,PoolRegistry.class),only(a,PoolRegistry.class),only(b,PoolRegistry.class)).size());
            a.publishEvent(grow);
            expect(left.pools.getFirst(),3,4); expect(up.pools.getFirst(),1,2); expect(right.pools.getFirst(),1,2);
            b.publishEvent(LocalPoolControl.local(b).command(new PoolChange("a",1,1)));
            expect(left.pools.getFirst(),3,4); expect(up.pools.getFirst(),1,2); expect(right.pools.getFirst(),1,1);
            root.publishEvent(LocalPoolControl.local(root).command(new PoolChange("a",2,2)));
            expect(left.pools.getFirst(),3,4); expect(up.pools.getFirst(),2,2); expect(right.pools.getFirst(),1,1);
            assertEquals(1,left.results.size()); assertEquals(1,right.results.size()); assertEquals(1,up.results.size());
            a.close();
            assertTrue(left.pools.getFirst().isTerminated());
            assertEquals(9,right.pools.getFirst().submit(() -> 9).get(2,SECONDS));
        }
        record("siblings","three contexts with id a, one delivery per target and independent shutdown");
    }

    @Test void localConflictReleasesBothWorkersAndParentSurvives() throws Exception {
        var bad=new Capture();
        var up=new Capture();
        try (var parent=open(Active.class,null,up)) {
            var error=assertThrows(Exception.class,() -> {
                try (var ctx=open(Conflict.class,parent,bad)) { fail("Unexpected startup "+ctx); }
            });
            var cause=(Throwable)error;
            while (cause.getCause()!=null) cause=cause.getCause();
            assertTrue(cause.getMessage().contains("Duplicate managed pool id=a"),cause.toString());
            assertEquals(2,bad.pools.size());
            assertTrue(bad.pools.stream().allMatch(ManagedExecutor::isTerminated));
            assertSame(up.pools.getFirst(),only(parent,PoolRegistry.class).require("a"));
            assertEquals("ok",up.pools.getFirst().submit(() -> "ok").get(2,SECONDS));
            record("conflict",cause+" terminated="+bad.pools.size()+" parent live=true");
        } finally { bad.pools.forEach(ManagedExecutor::close); }
    }

    @Test void throwingObserverIsSeparateFromAppliedStateAndNextCommand() throws Exception {
        var capture=new Capture();
        capture.fail=true;
        try (var ctx=open(Active.class,null,capture)) {
            var ctrl=LocalPoolControl.local(ctx);
            var pool=capture.pools.getFirst();
            var result=assertDoesNotThrow(() -> ctrl.apply(grow));
            assertEquals(PoolChange.Status.APPLIED,result.status());
            assertEquals(new PoolChange.Sizes(1,2),result.before());
            assertEquals(new PoolChange.Sizes(3,4),result.actual());
            assertEquals(result.actual(),sizes(pool));
            assertEquals(List.of(result),capture.results);
            var first=ctrl.lastReceipt().orElseThrow();
            assertSame(first,ctrl.lastNotificationFailure().orElseThrow());
            assertSame(result,first.result());
            assertEquals(LocalPoolControl.Notification.FAILED,first.notification());
            assertTrue(first.notificationError().contains("observer failed"));
            assertEquals(1,ctrl.notificationFailures());
            var second=ctrl.applyWithReceipt(reset);
            assertEquals(PoolChange.Status.APPLIED,second.result().status());
            assertEquals(LocalPoolControl.Notification.DELIVERED,second.notification());
            assertEquals(result.actual(),second.result().before());
            assertEquals(second.result().actual(),sizes(pool)); expect(pool,1,2);
            assertEquals(1,ctrl.notificationFailures());
            assertSame(first,ctrl.lastNotificationFailure().orElseThrow());
            assertSame(second,ctrl.lastReceipt().orElseThrow());
            assertEquals(List.of(result,second.result()),capture.results);
            capture.fail=true;
            var third=ctrl.applyWithReceipt(new PoolChange("a",4,1));
            assertEquals(PoolChange.Status.INVALID,third.result().status());
            assertEquals(LocalPoolControl.Notification.FAILED,third.notification());
            assertEquals(2,ctrl.notificationFailures());
            assertEquals(3,capture.results.size()); expect(pool,1,2);
            record("observer",first+"\n"+second+"\n"+third+"\ncommands=3 notifications="+capture.results.size()
                    +" failures="+ctrl.notificationFailures());
        }
    }
}
