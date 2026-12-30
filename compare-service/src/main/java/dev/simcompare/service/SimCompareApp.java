package dev.simcompare.service;

import io.simcompare.pool.ManagedExecutor;
import io.simcompare.pool.PoolRegistry;
import io.simcompare.pool.QueueFactory;
import io.simcompare.starter.EnableManagedPools;
import io.simcompare.starter.ManagedPool;
import io.simcompare.starter.PoolProperties;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;

import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.util.*;

@SpringBootApplication(proxyBeanMethods = false)
@EnableManagedPools
@EnableConfigurationProperties(Limits.class)
public class SimCompareApp {
    // The registry owns fallback destruction. The coordinator drains and unregisters its own lanes first.
    @Bean(destroyMethod="") @ManagedPool("io")
    ManagedExecutor inputOutput(PoolProperties props, QueueFactory queues) {
        return new ManagedExecutor(props.spec("io"),queues);
    }

    @Bean(destroyMethod="") @ManagedPool("compute")
    ManagedExecutor compute(PoolProperties props, QueueFactory queues) {
        return new ManagedExecutor(props.spec("compute"),queues);
    }

    public static void main(String[] args) {
        int code=run(args);
        var residual=workerNames();
        if (!residual.isEmpty()) {
            System.err.println("SYSTEM_ERROR residual threads after context close: " + residual);
            throw new IllegalStateException("Unfinished workers");
        }
        if (code!=0) System.exit(code);
    }

    static List<String> workerNames() {
        return Thread.getAllStackTraces().keySet().stream().filter(Thread::isAlive)
                .map(Thread::getName).filter(name -> name.startsWith("sc-io-") || name.startsWith("sc-cpu-")
                        || name.equals("sc-coordinator")).sorted().toList();
    }

    static ConfigurableApplicationContext open(String... settings) {
        var application=new SpringApplication(SimCompareApp.class);
        application.setWebApplicationType(WebApplicationType.NONE);
        application.setRegisterShutdownHook(false);
        application.setDefaultProperties(Map.of("spring.config.location","classpath:/application.properties"));
        return application.run(settings);
    }

    static int run(String[] args) {
        try {
            if (args.length==1 && args[0].equals("--tune-demo")) {
                try (var ctx=open("--simcompare.pool.specs.compute.core=1","--simcompare.pool.specs.compute.max=2")) {
                    TuningDemo.show(ctx);
                }
                return 0;
            }
            var raw=new LinkedHashMap<String,String>();
            var settings=new ArrayList<String>();
            for (String arg : args) {
                int pos=arg.indexOf('=');
                if (!arg.startsWith("--") || pos<3 || pos==arg.length()-1) throw usage();
                String key=arg.substring(2,pos);
                String value=arg.substring(pos+1);
                if (value.isBlank() || raw.putIfAbsent(key,value)!=null) throw usage();
                if (key.startsWith("simcompare.pool.") || key.startsWith("simcompare.scheduler.")) settings.add(arg);
                else if (!Set.of("plan","out","shard-keys").contains(key)) throw usage();
            }
            if (!raw.keySet().containsAll(Set.of("plan","out","shard-keys"))) throw usage();
            Path output=Path.of(raw.get("out"));
            if (Files.exists(output, LinkOption.NOFOLLOW_LINKS)) throw new FileAlreadyExistsException(output.toString());
            String k=raw.get("shard-keys");
            if (!k.matches("[0-9]{1,9}")) throw usage();
            int shardSize=Limits.shardSize(Integer.parseInt(k));
            Path plan=Path.of(raw.get("plan"));
            try (var ctx=open(settings.toArray(String[]::new))) {
                var limits=ctx.getBean(Limits.class);
                var jobs=BatchPlan.read(plan,limits.maxRows());
                var registry=ctx.getBean(PoolRegistry.class);
                Path root=BatchPlan.createOutput(output);
                try (var scheduler=new Coordinator(registry,limits,shardSize,root,Observer.NONE)) {
                    scheduler.submit(jobs);
                    var result=scheduler.finish(limits.drainTimeout());
                    System.out.println(result);
                    return result.exitCode();
                }
            }
        } catch (FileAlreadyExistsException conflict) {
            System.err.println("[OUTPUT_EXISTS] output must be new");
            return 3;
        } catch (IllegalArgumentException invalid) {
            System.err.println("[INVALID_INPUT] "+invalid.getMessage());
            return 2;
        } catch (Exception failure) {
            System.err.println("[SYSTEM_ERROR] "+failure);
            failure.printStackTrace(System.err);
            return 4;
        }
    }

    private static IllegalArgumentException usage() {
        return new IllegalArgumentException("Usage: --plan=FILE --out=NEW_DIRECTORY --shard-keys=1..100000 or --tune-demo");
    }
}
