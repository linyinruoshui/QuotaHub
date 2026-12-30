package example.consumer;

import io.simcompare.pool.ManagedExecutor;
import io.simcompare.pool.PoolChange;
import io.simcompare.pool.PoolRegistry;
import io.simcompare.pool.PoolSpec;
import io.simcompare.starter.EnableManagedPools;
import io.simcompare.starter.LocalPoolControl;
import io.simcompare.starter.ManagedPool;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.SpringBootConfiguration;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.context.annotation.Bean;

import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

@SpringBootConfiguration(proxyBeanMethods = false)
@EnableAutoConfiguration
@EnableManagedPools
public class Consumer {
    @Bean(destroyMethod = "")
    @ManagedPool("sample")
    ManagedExecutor sample() {
        return new ManagedExecutor(new PoolSpec("sample",1,2,Duration.ofSeconds(5),8,
                "independent-",Duration.ofSeconds(3)));
    }

    public static void main(String[] args) throws Exception {
        var app = new SpringApplication(Consumer.class);
        app.setWebApplicationType(WebApplicationType.NONE);
        app.setRegisterShutdownHook(false);
        try (var context = app.run(args)) {
            var pool = context.getBean(PoolRegistry.class).require("sample");
            var control = context.getBean(LocalPoolControl.class);
            var hold = new CountDownLatch(1);
            var started = new CountDownLatch(1);
            var done = new CountDownLatch(7);
            var seen = new AtomicInteger();
            try {
                for (int i = 0; i < 7; i++) pool.execute(() -> {
                    seen.incrementAndGet();
                    started.countDown();
                    try { hold.await(); }
                    catch (InterruptedException e) { Thread.currentThread().interrupt(); }
                    finally { done.countDown(); }
                });
                if (!started.await(5,TimeUnit.SECONDS)) throw new IllegalStateException("No worker");
                var original = pool.getQueue();
                System.out.println("backlog=" + original.size());
                for (var request : new PoolChange[]{new PoolChange("sample",3,4),new PoolChange("sample",1,1)}) {
                    var result = control.apply(request);
                    System.out.println(result);
                    if (result.status()!=PoolChange.Status.APPLIED || pool.getQueue()!=original
                            || pool.getQueue().isEmpty()) throw new IllegalStateException("Live update failed");
                }
            } finally { hold.countDown(); }
            if (!done.await(5,TimeUnit.SECONDS) || seen.get()!=7) throw new IllegalStateException("Missing work");
            System.out.println("CONSUMER_PASS completed=" + seen + " sameQueue=true");
        }
    }
}
