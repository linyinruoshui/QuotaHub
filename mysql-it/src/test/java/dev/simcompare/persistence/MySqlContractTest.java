package dev.simcompare.persistence;

import dev.simcompare.persistence.Model.*;
import dev.simcompare.persistence.Work.*;
import org.junit.jupiter.api.*;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.DriverManager;
import java.util.*;
import java.util.concurrent.*;

import static org.junit.jupiter.api.Assertions.*;

/** Separate, fresh, native MySQL schema. No embedded substitute or skip condition. */
@Timeout(25)
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class MySqlContractTest {
    static Database db;
    static Database.Config cfg;
    static Requests requests;
    static Item item;
    static LeaseQueue alice, bob;
    static Attempts attempts;
    static final Policy POLICY=new Policy(1300,300,120,3,3);
    static final String CLIENT="mysql_it";

    @BeforeAll static void init() throws Exception {
        cfg=Database.Config.environment();
        db=new Database(cfg);
        assertTrue(db.metadata.sql.queryForObject("SELECT VERSION()",String.class).startsWith("8.4."));
        assertEquals(0,count("sc_job"));
        requests=new Requests(db,Checkpoints.NONE);
        alice=new LeaseQueue(db,POLICY,Checkpoints.NONE,UUID.randomUUID().toString());
        bob=new LeaseQueue(db,POLICY,Checkpoints.NONE,UUID.randomUUID().toString());
        attempts=new Attempts(db,POLICY,Checkpoints.NONE);
        String file=Model.id("f");
        Path storage=Path.of(Database.Config.required("SC_STORAGE"));
        assertEquals(cfg.name(),Files.readString(storage.resolve(".scope")));
        Path path=Files.createDirectory(storage.resolve("in")).resolve(file+".csv");
        byte[] data="channel,frame,value\r\nA,1,0.100\r\n".getBytes(StandardCharsets.UTF_8);
        Files.write(path,data,java.nio.file.StandardOpenOption.CREATE_NEW);
        requests.remember(CLIENT,new FileRef(file,"in/"+file+".csv",Model.sha(data),data.length));
        item=new Item("X",file,file,"0.10",3);
    }
    @AfterAll static void finish() { if (db!=null) db.close(); }
    int jobs() { return count("sc_job"); }
    static int count(String table) {
        return db.metadata.sql.queryForObject("SELECT COUNT(*) FROM "+table,Integer.class);
    }
    static String submit(String key) { return requests.batch(CLIENT,key,List.of(item),1024).id(); }
    static Picked pick(LeaseQueue q) { return q.claim(4096,4096,Set.of()); }

    @Test @Order(1) void freshAndRepeatedMigrationHaveSameChecksums() {
        String q="SELECT checksum FROM flyway_schema_history WHERE success=1 ORDER BY installed_rank";
        var first=db.metadata.sql.queryForList(q,Integer.class);
        assertEquals(2,first.size());
        try (var second=new Database(cfg)) {
            assertEquals(first,second.metadata.sql.queryForList(q,Integer.class));
            assertEquals(10,second.metadata.sql.queryForObject("""
                SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE()
                AND table_name LIKE 'sc_%' AND engine='InnoDB'""",Integer.class));
        }
    }

    @Test @Order(2) void exceptionAfterBindingRollsBackEveryInsert() {
        Requests fault=new Requests(db,new Checkpoints() {
            @Override public void hit(String phase,String id,String ticket,int slot) {
                if (phase.equals("BATCH_BEFORE_COMMIT")) throw new IllegalStateException("cut");
            }
        });
        var second=new Item("Y",item.refFileId(),item.simFileId(),"0.10",3);
        assertEquals("cut",assertThrows(IllegalStateException.class,() ->
                fault.batch(CLIENT,"retry",List.of(item,second),1024)).getMessage());
        assertEquals(0,jobs()); assertEquals(0,count("sc_batch")); assertEquals(0,count("sc_request"));
        assertEquals(0,db.metadata.sql.queryForObject("SELECT turn_no FROM sc_dispatch",Integer.class));
    }

    @Test @Order(3) void twoContendersOneWinnerAndOneTerminal() throws Exception {
        String batch=submit("retry");
        assertEquals(batch,submit("retry"));
        var start=new CyclicBarrier(2);
        try (var workers=Executors.newFixedThreadPool(2)) {
            var x=workers.submit(() -> { start.await(3,TimeUnit.SECONDS); return pick(alice); });
            var y=workers.submit(() -> { start.await(3,TimeUnit.SECONDS); return pick(bob); });
            var a=x.get(4,TimeUnit.SECONDS); var b=y.get(4,TimeUnit.SECONDS);
            assertNotEquals(a==null,b==null);
            var l=(a==null?b:a).lease();
            assertEquals(1,l.epoch());
            assertEquals(batch,l.batch());
            assertTrue((a==null?bob:alice).renew(l));
            attempts.timeout(l,List.of());
            assertThrows(Stale.class,() -> attempts.timeout(l,List.of()));
            assertEquals("FAILED",requests.batch(CLIENT,batch).status());
            assertEquals(1,db.metadata.sql.queryForObject(
                    "SELECT COUNT(*) FROM sc_event WHERE job_id=? AND terminal_key IS NOT NULL",Integer.class,l.id()));
        }
    }

    @Test @Order(4) void leaseCanExpireWhileRenewalIsWaitingForRowLock() throws Exception {
        String batch=submit("lock");
        var first=pick(alice).lease();
        try (var c=DriverManager.getConnection("jdbc:mysql://127.0.0.1:"+cfg.port()+"/"+cfg.name()+
                "?sslMode=REQUIRED&socketTimeout=5000&connectTimeout=2000",cfg.user(),cfg.secret());
             var workers=Executors.newSingleThreadExecutor()) {
            c.setAutoCommit(false);
            try (var q=c.prepareStatement("SELECT row_rev FROM sc_job WHERE job_id=? FOR UPDATE")) {
                q.setString(1,first.id());
                try (var row=q.executeQuery()) { assertTrue(row.next()); }
            }
            var renew=workers.submit(() -> alice.renew(first));
            Thread.sleep(150);
            assertFalse(renew.isDone());
            long end=System.nanoTime()+TimeUnit.SECONDS.toNanos(3);
            while (!db.metadata.sql.queryForObject("SELECT lease_until<=UTC_TIMESTAMP(6) FROM sc_job WHERE job_id=?",
                    Boolean.class,first.id())) {
                assertTrue(System.nanoTime()<end);
                Thread.sleep(10);
            }
            c.commit();
            assertFalse(renew.get(2,TimeUnit.SECONDS),"expired lease revived after lock");
        }
        assertFalse(alice.renew(first));
        assertThrows(Stale.class,() -> attempts.failure(first,null,"LATE",false));
        var recovered=pick(bob).lease();
        assertEquals(first.epoch()+1,recovered.epoch());
        assertNotEquals(first.owner(),recovered.owner());
        assertFalse(alice.renew(first));
        attempts.timeout(recovered,List.of());
        assertEquals("TIMEOUT",requests.batch(CLIENT,batch).items().getFirst().code());
    }

    @Test @Order(5) void repeatedInfrastructureFailureIsBoundedAndReleasesLease() throws Exception {
        String batch=submit("retry-budget");
        for(int n=0;n<4;n++) {
            long end=System.nanoTime()+TimeUnit.SECONDS.toNanos(3);
            Picked p;
            while ((p=pick(bob))==null) { assertTrue(System.nanoTime()<end); Thread.sleep(20); }
            var l=p.lease();
            assertEquals(n,l.failures());
            assertEquals(n<3?"RETRY_WAIT":"INFRA_EXHAUSTED",attempts.failure(l,null,"INFRA",true));
        }
        assertEquals("FAILED",requests.batch(CLIENT,batch).status());
        assertNull(pick(alice));
        assertEquals(0,db.metadata.sql.queryForObject("SELECT COUNT(*) FROM sc_job WHERE lease_owner IS NOT NULL",Integer.class));
    }

    @Test @Order(6) void retryWithoutAnotherHeartbeatExpiresAtTheOriginalDeadline() throws Exception {
        var policy=new Policy(15000,4000,5,3,3);
        var worker=new LeaseQueue(db,policy,Checkpoints.NONE,UUID.randomUUID().toString());
        var writes=new Attempts(db,policy,Checkpoints.NONE);
        var sql=db.metadata.sql;
        String batch=submit("deadline-retry");
        var first=pick(worker).lease();
        assertEquals(batch,first.batch());
        String capped="""
            SELECT CAST(deadline_at AS CHAR) FROM sc_job
            WHERE job_id=? AND lease_until=deadline_at AND deadline_at>UTC_TIMESTAMP(6)""";
        String original=sql.queryForObject(capped,String.class,first.id());
        assertEquals("RETRY_WAIT",writes.failure(first,null,"INFRA",true));
        long end=System.nanoTime()+TimeUnit.SECONDS.toNanos(8);
        Picked retry;
        while ((retry=pick(worker))==null) { assertTrue(System.nanoTime()<end); Thread.sleep(20); }
        assertNull(retry.immediateFailure());
        var second=retry.lease();
        assertEquals(first.epoch()+1,second.epoch());
        assertEquals(original,sql.queryForObject(capped,String.class,second.id()));
        var ticket=writes.reserve(second,"READ",-1,false).ticket();
        writes.accepted(ticket);
        writes.start(ticket);
        // Omit a heartbeat, as on a late retry whose next pulse misses the deadline.
        assertNull(bob.expire());
        while (!sql.queryForObject("SELECT deadline_at<=UTC_TIMESTAMP(6) FROM sc_job WHERE job_id=?",
                Boolean.class,second.id())) {
            assertTrue(System.nanoTime()<end);
            Thread.sleep(25);
        }
        var settled=bob.expire();
        assertNotNull(settled);
        assertEquals("JOB_DEADLINE",settled.immediateFailure());
        assertEquals(second.epoch()+1,settled.lease().epoch());
        assertEquals("ABANDONED",writes.status(ticket));
        assertFalse(worker.renew(second));
        assertThrows(Stale.class,() -> writes.ok(ticket));
        assertNull(bob.expire());
        assertEquals("JOB_DEADLINE",requests.batch(CLIENT,batch).items().getFirst().code());
        assertEquals(1,sql.queryForObject(
                "SELECT COUNT(*) FROM sc_event WHERE job_id=? AND terminal_key IS NOT NULL",Integer.class,second.id()));
    }

    @Test @Order(7) void legacyLeaseIsNotPreemptedAndCanSettleOnClaim() {
        var sql=db.metadata.sql;
        var worker=new LeaseQueue(db,new Policy(15000,4000,120,3,3),Checkpoints.NONE,UUID.randomUUID().toString());
        String batch=submit("deadline-legacy");
        var first=pick(worker).lease();
        assertEquals(batch,first.batch());
        // Simulate an old software version leaving a live lease beyond the total deadline.
        assertEquals(1,sql.update("""
            UPDATE sc_job SET deadline_at=TIMESTAMPADD(SECOND,-1,UTC_TIMESTAMP(6))
            WHERE job_id=? AND lease_until>UTC_TIMESTAMP(6)""",first.id()));
        assertNull(bob.expire());
        assertNull(pick(bob));
        assertFalse(worker.renew(first));
        assertEquals(1,sql.update("UPDATE sc_job SET lease_until=deadline_at WHERE job_id=?",first.id()));
        var settled=pick(bob);
        assertEquals("JOB_DEADLINE",settled.immediateFailure());
        assertEquals(first.epoch()+1,settled.lease().epoch());
        assertEquals("FAILED",requests.batch(CLIENT,batch).status());
        assertNull(bob.expire());
        assertNull(pick(bob));
    }

    @Test @Order(8) void deferredReservationIsReusableOnlyByTheCurrentLease() {
        var policy=new Policy(15000,4000,120,3,3);
        var a=new LeaseQueue(db,policy,Checkpoints.NONE,UUID.randomUUID().toString());
        var b=new LeaseQueue(db,policy,Checkpoints.NONE,UUID.randomUUID().toString());
        var writes=new Attempts(db,policy,Checkpoints.NONE);
        String batch=submit("reserved-replay");
        var first=pick(a).lease();
        assertEquals(batch,first.batch());
        var refused=writes.reserve(first,"READ",-1,false).ticket();
        assertTrue(writes.rejected(refused,false,2,5_000_000));
        var parked=writes.reserve(first,"READ",-1,true).ticket();
        assertEquals(2,parked.attempt());
        assertEquals(1,parked.rejected());
        writes.resume(parked);
        assertEquals("RESERVED",writes.status(parked));
        assertEquals(2,db.metadata.sql.queryForObject(
                "SELECT COUNT(*) FROM sc_attempt WHERE job_id=?",Integer.class,first.id()));

        // An unsubmitted ticket is fenced just like an already running task.
        assertEquals(1,db.metadata.sql.update("""
                UPDATE sc_job SET lease_until=TIMESTAMPADD(SECOND,-1,UTC_TIMESTAMP(6))
                WHERE job_id=? AND epoch=?""",first.id(),first.epoch()));
        var second=pick(b).lease();
        assertEquals(first.epoch()+1,second.epoch());
        assertEquals("ABANDONED",writes.status(parked));
        assertThrows(Stale.class,() -> writes.resume(parked));
        assertThrows(Stale.class,() -> writes.accepted(parked));
        writes.timeout(second,List.of());
        assertEquals("TIMEOUT",requests.batch(CLIENT,batch).items().getFirst().code());
    }
}
