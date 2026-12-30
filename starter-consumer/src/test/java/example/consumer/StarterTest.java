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
import org.springframework.context.annotation.Configuration;
import org.springframework.context.event.EventListener;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.jar.JarFile;

import static org.junit.jupiter.api.Assertions.*;

@Timeout(30)
class StarterTest {
    static PoolSpec spec(String name) {
        return new PoolSpec(name,1,2,Duration.ofSeconds(4),8,"probe-"+name+"-",Duration.ofSeconds(3));
    }

    static final class Captured {
        final List<ManagedExecutor> pools = new ArrayList<>();
        final List<PoolChange.Result> results = new ArrayList<>();
        ManagedExecutor create(String name) {
            var pool = new ManagedExecutor(spec(name));
            pools.add(pool);
            pool.prestartCoreThread();
            return pool;
        }
    }

    private ConfigurableApplicationContext open(Class<?> source, Captured capture, String... options) {
        var app = new SpringApplication(source);
        app.setWebApplicationType(WebApplicationType.NONE);
        app.setRegisterShutdownHook(false);
        app.setLogStartupInfo(false);
        app.addInitializers(ctx -> ctx.getBeanFactory().registerSingleton("captured",capture));
        var args = new ArrayList<>(List.of("--spring.main.banner-mode=off","--logging.level.root=OFF"));
        args.addAll(List.of(options));
        return app.run(args.toArray(String[]::new));
    }

    private static void record(String file, String line) throws Exception {
        Path path = Path.of(System.getProperty("sc.evidence")).resolve("T01");
        Files.createDirectories(path);
        Files.writeString(path.resolve(file+".txt"),line+"\n");
    }

    @ManagedPool("typed")
    static class Typed extends ManagedExecutor {
        Typed() { super(StarterTest.spec("typed")); }
    }

    @Configuration(proxyBeanMethods=false)
    @EnableAutoConfiguration @EnableManagedPools
    static class Good {
        @Bean(destroyMethod="") @ManagedPool("method")
        ExecutorService method(Captured c) { return c.create("method"); }
        @Bean(destroyMethod="") ManagedExecutor typed() { return new Typed(); }
        @Bean(destroyMethod="") ExecutorService ordinary() { return Executors.newSingleThreadExecutor(); }
        @Bean Recorder recorder(Captured c,PoolRegistry registry) { return new Recorder(c,registry); }
    }

    static class Recorder {
        private final Captured observed;
        private final PoolRegistry registry;
        Recorder(Captured c, PoolRegistry registry) { this.observed = c; this.registry = registry; }
        @EventListener public void result(PoolChange.Result value) {
            assertFalse(Thread.holdsLock(registry.require(value.request().poolId())));
            observed.results.add(value);
        }
    }

    @Configuration(proxyBeanMethods=false) @EnableAutoConfiguration
    static class NoMarker {
        @Bean(destroyMethod="") @ManagedPool("method") ManagedExecutor example() { return new ManagedExecutor(spec("method")); }
    }

    @Configuration(proxyBeanMethods=false) @EnableAutoConfiguration @EnableManagedPools
    static class OptOut {
        @Bean(destroyMethod="") @ManagedPool("method") ManagedExecutor example() { return new ManagedExecutor(spec("method")); }
    }

    @Configuration(proxyBeanMethods=false) @EnableAutoConfiguration @EnableManagedPools
    static class OverrideConfig {
        @Bean PoolRegistry userRegistry() { return new PoolRegistry(); }
        @Bean QueueFactory customQueue() { return LinkedBlockingQueue::new; }
        @Bean(destroyMethod="") @ManagedPool("custom")
        ManagedExecutor custom(QueueFactory queues) { return new ManagedExecutor(spec("custom"),queues); }
    }

    @Configuration(proxyBeanMethods=false) @EnableAutoConfiguration @EnableManagedPools
    static class Duplicate {
        @Bean(destroyMethod="") @ManagedPool("dup") ManagedExecutor one(Captured c) { return c.create("dup"); }
        @Bean(destroyMethod="") @ManagedPool("dup") ManagedExecutor two(Captured c) { return c.create("dup"); }
    }

    @Configuration(proxyBeanMethods=false) @EnableAutoConfiguration @EnableManagedPools
    static class InvalidType {
        @Bean @ManagedPool("oops") Object invalid() { return new Object(); }
    }

    @Configuration(proxyBeanMethods=false) @EnableAutoConfiguration @EnableManagedPools
    static class Blank {
        @Bean(destroyMethod="") @ManagedPool(" ") ManagedExecutor invalid(Captured c) { return c.create("blank"); }
    }

    @Configuration(proxyBeanMethods=false) @EnableAutoConfiguration @EnableManagedPools
    static class WrongId {
        @Bean(destroyMethod="") @ManagedPool("wanted") ManagedExecutor invalid(Captured c) { return c.create("actual"); }
    }

    @Configuration(proxyBeanMethods=false) @EnableAutoConfiguration @EnableManagedPools
    static class Conflicting {
        @Bean(destroyMethod="") @ManagedPool("other")
        Typed clash(Captured captured) {
            var typed=new Typed();
            typed.prestartCoreThread();
            captured.pools.add(typed);
            return typed;
        }
    }

    @Configuration(proxyBeanMethods=false) @EnableAutoConfiguration @EnableManagedPools
    static class Misconfigured {
        @Bean(destroyMethod="") @ManagedPool("method")
        ManagedExecutor misconfigured(Captured captured) { return captured.create("method"); }
    }

    @Test void conflictingMethodTypeAndConfiguredSpecBothFailAndClose() throws Exception {
        StringBuilder notes=new StringBuilder();
        for (Class<?> kind:List.of(Conflicting.class,Misconfigured.class)) {
            var capture=new Captured();
            var failure=assertThrows(Exception.class,()->{
                try(var unexpected=open(kind,capture,"--simcompare.pool.specs.method.core=1",
                        "--simcompare.pool.specs.method.max=2","--simcompare.pool.specs.method.queue-capacity=7",
                        "--simcompare.pool.specs.method.keep-alive=4s","--simcompare.pool.specs.method.shutdown-timeout=3s",
                        "--simcompare.pool.specs.method.thread-name-prefix=probe-method-")) {
                    fail("Unexpected startup "+unexpected);
                }
            });
            String reason=kind==Conflicting.class?"Conflicting pool ids":"Bean differs from the configured specification";
            Throwable cause=failure;
            while(cause.getCause()!=null) cause=cause.getCause();
            assertTrue(cause.getMessage().contains(reason),failure.toString());
            assertEquals(1,capture.pools.size());
            assertTrue(capture.pools.getFirst().isTerminated());
            notes.append(reason).append(" closed=true\n");
        }
        record("specification",notes.toString());
    }

    @Test void loadedFromInstalledLibraryAndImportsWithNoBusinessClasses() throws Exception {
        Path path = Path.of(EnableManagedPools.class.getProtectionDomain().getCodeSource().getLocation().toURI());
        assertTrue(Files.isRegularFile(path) && path.toString().endsWith(".jar"));
        try (var jar = new JarFile(path.toFile())) {
            var entry = jar.getJarEntry("META-INF/spring/org.springframework.boot.autoconfigure.AutoConfiguration.imports");
            assertNotNull(entry);
            try (var in = jar.getInputStream(entry)) {
                String value = new String(in.readAllBytes(),java.nio.charset.StandardCharsets.UTF_8).strip();
                assertEquals("io.simcompare.starter.PoolAutoConfiguration",value);
                record("imports",path.getFileName()+" "+value);
            }
            assertTrue(jar.stream().noneMatch(e -> e.getName().contains("BOOT-INF")));
        }
        assertThrows(ClassNotFoundException.class,() -> Class.forName("dev.simcompare.domain.PointKey"));
        assertThrows(ClassNotFoundException.class,() -> Class.forName("dev.simcompare.service.SimCompareApp"));
    }

    @Test void methodAndTypeRegisteredEventSynchronousAndOrdinaryPoolUntouched() throws Exception {
        var capture = new Captured();
        var ctx = open(Good.class,capture);
        var registry = ctx.getBean(PoolRegistry.class);
        var plain = ctx.getBean("ordinary",ExecutorService.class);
        try {
            assertEquals(Set.of("method","typed"),registry.views().keySet());
            assertSame(ctx.getBean("method"),registry.require("method"));
            assertSame(ctx.getBean("typed"),registry.require("typed"));
            ctx.publishEvent(new PoolChange("method",3,4));
            assertEquals(1,capture.results.size());
            assertEquals(PoolChange.Status.APPLIED,capture.results.getFirst().status());
            assertEquals(3,registry.require("method").getCorePoolSize());
            assertEquals(1,registry.require("typed").getCorePoolSize());
            record("methods",registry.views()+"\n"+capture.results);
            ctx.close();
            assertTrue(registry.views().isEmpty());
            assertTrue(capture.pools.getFirst().isTerminated());
            assertFalse(plain.isShutdown());
        } finally { ctx.close(); plain.shutdownNow(); }
    }

    @Test void absentMarkerOrPropertyDisabledLeavesBeansAlone() throws Exception {
        for (var type : List.of(NoMarker.class,OptOut.class)) {
            var ctx = open(type,new Captured(),"--simcompare.pool.enabled="+(type==NoMarker.class));
            var instance = ctx.getBean(ManagedExecutor.class);
            try {
                assertTrue(ctx.getBeansOfType(PoolRegistry.class).isEmpty());
                assertTrue(ctx.getBeansOfType(ManagedPoolRegistrar.class).isEmpty());
                ctx.close();
                assertFalse(instance.isShutdown());
            } finally { ctx.close(); instance.close(); }
        }
        record("conditions","no marker: inactive\nmarker plus enabled=false: inactive");
    }

    @Test void userOverridesBackOff() throws Exception {
        try (var ctx = open(OverrideConfig.class,new Captured())) {
            var registry = ctx.getBean(PoolRegistry.class);
            assertSame(ctx.getBean("userRegistry"),registry);
            assertEquals(1,ctx.getBeansOfType(QueueFactory.class).size());
            assertInstanceOf(LinkedBlockingQueue.class,registry.require("custom").getQueue());
            record("override","one user registry, one user queue factory, custom pool registered");
        }
    }

    @Test void contextsAreIsolatedCloseAndReopen() throws Exception {
        try (var left = open(Good.class,new Captured()); var right = open(Good.class,new Captured())) {
            var a = left.getBean(PoolRegistry.class);
            var b = right.getBean(PoolRegistry.class);
            assertNotSame(a,b);
            assertNotSame(a.require("method"),b.require("method"));
            left.close();
            assertTrue(a.views().isEmpty());
            assertFalse(b.require("method").isShutdown());
            assertEquals("alive",b.require("method").submit(() -> "alive").get(3,TimeUnit.SECONDS));
        }
        try (var reopened = open(Good.class,new Captured())) {
            assertEquals(2,reopened.getBean(PoolRegistry.class).views().size());
        }
        record("isolation","two independent registries and same IDs, closed one, other still ran, reopened");
    }

    @Test void invalidAndDuplicateFailAtStartupAndCleanup() throws Exception {
        var log = new StringBuilder();
        for (var kind : List.of(Duplicate.class,InvalidType.class,Blank.class,WrongId.class)) {
            var capture = new Captured();
            Exception error = assertThrows(Exception.class,() -> {
                try (var unexpected = open(kind,capture)) { fail("Unexpected startup " + unexpected); }
            });
            String messages = error.toString();
            for (var c=error.getCause();c!=null;c=c.getCause()) messages+=" "+c.getMessage();
            String expected = kind==Duplicate.class?"Duplicate managed pool id=dup":kind==InvalidType.class?
                    "Expected an unproxied":kind==Blank.class?"Blank managed pool id":"Inconsistent pool spec";
            assertTrue(messages.contains(expected),messages);
            assertEquals(kind==Duplicate.class?2:kind==InvalidType.class?0:1,capture.pools.size());
            for (var pool : capture.pools) assertTrue(pool.isTerminated(),pool.toString());
            log.append(kind.getSimpleName()+" expected="+expected+" closed="+capture.pools.size()+"\n");
        }
        try (var good = open(Good.class,new Captured())) {
            assertEquals(2,good.getBean(PoolRegistry.class).views().size());
        }
        record("failures",log+"reopen=ok");
    }
}
