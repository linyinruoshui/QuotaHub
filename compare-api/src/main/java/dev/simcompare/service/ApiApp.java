package dev.simcompare.service;

import dev.simcompare.persistence.Checkpoints;
import dev.simcompare.persistence.Attempts;
import dev.simcompare.persistence.Publications;
import dev.simcompare.persistence.Work.Policy;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import dev.simcompare.persistence.Database;
import dev.simcompare.persistence.Requests;
import io.simcompare.pool.*;
import io.simcompare.starter.*;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.SpringBootConfiguration;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.autoconfigure.flyway.FlywayAutoConfiguration;
import org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.web.embedded.tomcat.TomcatServletWebServerFactory;
import org.springframework.boot.web.server.WebServerFactoryCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Profile;

import java.io.IOException;
import java.net.InetAddress;
import java.nio.file.Path;

/** Explicit bean graph. No scanning of the batch runner or any test-only components. */
@SpringBootConfiguration(proxyBeanMethods=false)
@EnableAutoConfiguration(exclude={DataSourceAutoConfiguration.class, FlywayAutoConfiguration.class})
@EnableManagedPools
@EnableConfigurationProperties(Limits.class)
public class ApiApp {
    public static void main(String[] args) throws IOException {
        var context=SpringApplication.run(ApiApp.class,args);
        // Optional local launcher pipe. No remote control endpoint.
        if ("true".equals(System.getenv("SC_STDIN_CLOSE"))) {
            try (var input=new java.io.BufferedReader(new java.io.InputStreamReader(System.in))) {
                if ("STOP".equals(input.readLine())) context.close();
            } finally { if (context.isActive()) context.close(); }
        }
    }

    @Bean @Profile("local") GateAuth gateAuth() { return new GateAuth(); }

    @Bean WebServerFactoryCustomizer<TomcatServletWebServerFactory> localBind(GateAuth auth) throws Exception {
        int port=Integer.parseInt(Database.Config.required("SC_HTTP_PORT"));
        if (port<1025 || port>65535 || port==3306) throw new IllegalArgumentException("Invalid dedicated port");
        var loopback=InetAddress.getByName("127.0.0.1");
        return factory -> { factory.setAddress(loopback); factory.setPort(port); };
    }

    @Bean Database.Config config(GateAuth auth) { return Database.Config.environment(); }

    @Bean(destroyMethod="close") Database database(Database.Config config) { return new Database(config); }

    @Bean ObjectStore store(Database.Config config) throws IOException {
        return new ObjectStore(Path.of(Database.Config.required("SC_STORAGE")),config.name());
    }

    @Bean Requests requests(Database database,ObjectProvider<Checkpoints> points) {
        return new Requests(database,points.getIfAvailable(() -> Checkpoints.NONE));
    }
    @Bean HttpApi httpApi(Requests requests,ObjectStore store,Limits limits) {
        return new HttpApi(requests,store,limits);
    }

    @Bean Policy leasePolicy(@Value("${sc.lease-ms:15000}") int lease,
                            @Value("${sc.pulse-ms:4000}") int pulse,
                            @Value("${sc.job-seconds:3600}") int seconds) {
        return new Policy(lease,pulse,seconds,3,3);
    }

    @Bean(destroyMethod="close")
    Resident resident(PoolRegistry registry,@Qualifier("inputOutput") ManagedExecutor io,
                      @Qualifier("compute") ManagedExecutor compute,GateAuth auth,Database database,
                      ObjectStore store,Limits limits,Policy policy,ObjectProvider<Checkpoints> points) throws IOException {
        var hooks=points.getIfAvailable(() -> Checkpoints.NONE);
        var attempts=new Attempts(database,policy,hooks);
        var publications=new Publications(database,policy,hooks);
        Path journal=Path.of(Database.Config.required("SC_JOURNAL"));
        if (!journal.isAbsolute()) throw new IllegalArgumentException("Absolute journal required");
        return new Resident(registry,auth,database,
                l -> new DurableFlow(l,store,attempts,publications,hooks),hooks,limits,policy,journal);
    }

    @Bean(destroyMethod="") @ManagedPool("io")
    ManagedExecutor inputOutput(PoolProperties props,QueueFactory queues) {
        return new ManagedExecutor(props.spec("io"),queues);
    }
    @Bean(destroyMethod="") @ManagedPool("compute")
    ManagedExecutor compute(PoolProperties props,QueueFactory queues) {
        return new ManagedExecutor(props.spec("compute"),queues);
    }
}
