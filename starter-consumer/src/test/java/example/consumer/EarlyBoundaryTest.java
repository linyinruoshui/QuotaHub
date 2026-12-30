package example.consumer;

import io.simcompare.pool.PoolRegistry;
import io.simcompare.starter.LocalPoolControl;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Timeout;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.WebApplicationType;
import org.springframework.context.ApplicationContextInitializer;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.core.Ordered;

import java.util.concurrent.atomic.AtomicBoolean;

import static example.consumer.HierarchyTest.*;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(40)
class EarlyBoundaryTest {
    record Early(ConfigurableApplicationContext ancestor, AtomicBoolean called)
            implements ApplicationContextInitializer<ConfigurableApplicationContext>, Ordered {
        @Override public int getOrder() { return HIGHEST_PRECEDENCE; }
        @Override public void initialize(ConfigurableApplicationContext context) {
            context.setParent(ancestor);
            context.addBeanFactoryPostProcessor(factory -> {
                context.publishEvent(grow);
                called.set(true);
            });
        }
    }
    @RepeatedTest(3) void parentIgnoresBareCommandsBeforeRefreshEvenWithoutLocalPools() {
        for (int mode=0;mode<3;mode++) {
            var p = new Capture();
            var c = new Capture();
            var called = new AtomicBoolean();
            try (var parent = open(Active.class,null,p)) {
                var app = new SpringApplication(mode==2 ? Unmarked.class : Active.class);
                app.setWebApplicationType(WebApplicationType.NONE);
                app.setRegisterShutdownHook(false);
                app.setLogStartupInfo(false);
                app.addInitializers(new Early(parent,called),ctx -> ctx.getBeanFactory().registerSingleton("capture",c));
                try (var child = app.run("--spring.main.banner-mode=off","--logging.level.root=OFF",
                        "--simcompare.pool.enabled="+(mode!=1))) {
                    assertTrue(called.get());
                    expect(p.pools.getFirst(),1,2);
                    assertTrue(p.results.isEmpty());
                    if (mode==0) {
                        child.publishEvent(grow);
                        expect(c.pools.getFirst(),3,4);
                        assertNotSame(only(parent,PoolRegistry.class),only(child,PoolRegistry.class));
                    } else {
                        assertThrows(IllegalStateException.class,() -> LocalPoolControl.local(child));
                        assertTrue(child.getBeansOfType(PoolRegistry.class).isEmpty());
                    }
                    expect(p.pools.getFirst(),1,2);
                    assertTrue(p.results.isEmpty());
                } finally { c.pools.forEach(pool -> pool.close()); }
            }
            assertTrue(p.pools.stream().allMatch(pool -> pool.isTerminated()));
            assertTrue(c.pools.stream().allMatch(pool -> pool.isTerminated()));
        }
    }
}
