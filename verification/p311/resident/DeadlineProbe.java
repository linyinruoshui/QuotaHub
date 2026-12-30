package dev.simcompare.service;

import com.fasterxml.jackson.databind.JsonNode;
import dev.simcompare.persistence.Checkpoints;
import dev.simcompare.persistence.Database;
import dev.simcompare.persistence.Work.Policy;
import dev.simcompare.persistence.Work.Ticket;
import io.simcompare.pool.ManagedExecutor;
import io.simcompare.pool.PoolRegistry;
import io.simcompare.pool.PoolSpec;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.function.BiConsumer;

import static java.util.concurrent.TimeUnit.SECONDS;

/** Real scheduler and heartbeat code, serialized SQLite projection and a controlled READ failure. */
public final class DeadlineProbe {
    private static final String STATE = """
        SELECT state,epoch,code, (UTC_TIMESTAMP(6)-deadline_at)/1000 AS past_deadline_ms,
               (lease_until-deadline_at)/1000 AS lease_beyond_deadline_ms,
               lease_until<=UTC_TIMESTAMP(6) AS expired,deadline_at<=UTC_TIMESTAMP(6) AS due FROM sc_job""";
    private static final String EVIDENCE = """
        SELECT (SELECT COUNT(*) FROM sc_event WHERE event_name='JOB_TERMINAL') AS terminals,
               (SELECT fail_count FROM sc_batch) AS failures,
               (SELECT COUNT(*) FROM sc_attempt WHERE state='ABANDONED') AS abandoned,
               lease_until IS NULL AND lease_owner IS NULL AS cleared,
               (finished_at-deadline_at)/1000 AS settled_ms FROM sc_job""";

    private static JsonNode state(Database db) {
        return db.metadata.run(STATE).get(0);
    }

    private static void awaitOffset(Database db, int offsetMillis) throws InterruptedException {
        long limit=System.nanoTime()+SECONDS.toNanos(12);
        while (state(db).get("past_deadline_ms").asLong()<offsetMillis) {
            if (System.nanoTime()>limit) throw new AssertionError("database clock did not advance");
            Thread.sleep(20);
        }
    }

    public static void main(String[] args) throws Exception {
        var policy=new Policy(Integer.parseInt(args[3]),Integer.parseInt(args[4]),5,3,3);
        var limits=new Limits(6,2,12,4,512,1,1048576,4194304,8,
                Duration.ofMillis(5),Duration.ofMillis(250),Duration.ofSeconds(4));
        var entered=new CountDownLatch(1);
        var release=new CountDownLatch(1);
        System.out.println("Java scheduler, serial SQLite model, no MySQL locks");
        try (var db=new Database(args[0],args[1]); var registry=new PoolRegistry()) {
            for (String name:new String[]{"io","compute"}) {
                registry.register(name,new ManagedExecutor(new PoolSpec(name,1,1,Duration.ofSeconds(1),4,
                        "audit-",Duration.ofSeconds(2))));
            }
            Pipeline.Factory factory=lease -> new Pipeline() {
                public String first() { return "READ"; }
                public Object execute(Ticket t) throws Exception {
                    if (lease.epoch()==1 && Boolean.parseBoolean(args[5])) {
                        // Use DB claim time, not cold JVM startup or READ dispatch time.
                        // Fail ~4.13s into a 5s job, after the intended heartbeat(s).
                        awaitOffset(db,-870);
                        throw new IOException("controlled first READ failure");
                    }
                    entered.countDown();
                    if (!release.await(30,SECONDS)) throw new AssertionError("worker release timeout");
                    return null;
                }
                public void commit(Ticket t,Object x) { throw new AssertionError("unexpected stale work"); }
                public boolean confirmed(Ticket t,Object x) { throw new AssertionError(); }
                public void advance(Ticket t,Object x,BiConsumer<String,Integer> ready) { throw new AssertionError(); }
            };
            try (var owner=new Resident(registry,new GateAuth(),db,factory,Checkpoints.NONE,limits,policy,Path.of(args[2]))) {
                try {
                    if (!entered.await(9,SECONDS)) throw new AssertionError("missed the pre-deadline READ window: "+state(db));
                    System.out.println("started "+db.metadata.run(STATE));
                    awaitOffset(db,5050);
                    System.out.println("deadline+5s worker held: "+state(db));
                    long limit=System.nanoTime()+SECONDS.toNanos(16);
                    while (!"FAILED".equals(state(db).get("state").asText()) && System.nanoTime()<limit) Thread.sleep(40);
                    var settled=state(db);
                    System.out.println("settlement worker still held: "+settled);
                    if (!"JOB_DEADLINE".equals(settled.get("code").asText())) throw new AssertionError("no terminal");
                } finally {
                    release.countDown();
                }
            }
            // Resident.close has drained the owner and returned workers before checking the final rows.
            System.out.println("worker returned "+db.metadata.run(STATE));
            System.out.println("evidence "+db.metadata.run(EVIDENCE));
        }
    }
}
