package dev.simcompare.service;

import io.simcompare.pool.PoolChange;
import io.simcompare.pool.PoolRegistry;
import io.simcompare.starter.LocalPoolControl;
import org.springframework.context.ConfigurableApplicationContext;

import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicIntegerArray;

/** Explicit, local-only command. No tasks are created on ordinary Boot startup. */
final class TuningDemo {
    private TuningDemo() {}

    static void show(ConfigurableApplicationContext context) throws InterruptedException {
        var registry=context.getBean(PoolRegistry.class);
        var control=context.getBean(LocalPoolControl.class);
        var compute=registry.require("compute");
        var ioBefore=registry.require("io").view();
        var queue=compute.getQueue();
        var first=new CountDownLatch(1);
        var three=new CountDownLatch(3);
        var release=new CountDownLatch(1);
        var done=new CountDownLatch(7);
        var executions=new AtomicIntegerArray(7);
        try {
            for (int i=0;i<7;i++) {
                int id=i;
                compute.execute(() -> {
                    executions.incrementAndGet(id);
                    first.countDown();
                    three.countDown();
                    try { release.await(); }
                    catch (InterruptedException e) { Thread.currentThread().interrupt(); }
                    finally { done.countDown(); }
                });
            }
            if (!first.await(5, TimeUnit.SECONDS)) throw new IllegalStateException("No initial worker");
            System.out.println("initial "+compute.view());
            for (var change : List.of(new PoolChange("compute",3,4), new PoolChange("compute",1,1))) {
                var result=control.apply(change);
                if (change.core()==3 && !three.await(5,TimeUnit.SECONDS)) throw new IllegalStateException("No growth");
                System.out.println(result+" queued="+queue.size());
                if (result.status()!=PoolChange.Status.APPLIED || compute!=registry.require("compute")
                        || queue!=compute.getQueue() || queue.isEmpty() || !ioBefore.equals(registry.require("io").view())) {
                    throw new IllegalStateException("Unexpected pool state");
                }
            }
        } finally { release.countDown(); }
        if (!done.await(5,TimeUnit.SECONDS)) throw new IllegalStateException("Backlog did not drain");
        for (int i=0;i<7;i++) if (executions.get(i)!=1) throw new IllegalStateException("Wrong execution count");
        System.out.println("TUNE_PASS executions="+executions+" sameQueue=true sameExecutor=true ioUnchanged=true");
    }
}
