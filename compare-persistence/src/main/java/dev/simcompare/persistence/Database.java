package dev.simcompare.persistence;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.flywaydb.core.Flyway;
import org.springframework.dao.TransientDataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.support.JdbcTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.List;
import java.util.function.Supplier;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.locks.LockSupport;

/** Isolated metadata, scheduler and heartbeat connection budgets. No implicit default datasource. */
public final class Database implements AutoCloseable {
    public record Config(int port,String name,String user,String secret) {
        public Config {
            if (port<1025 || port>65535 || port==3306 || !name.matches("scp3[a-z0-9]{1,50}")
                    || !user.matches("sc_[a-z0-9]{1,24}") || secret.isBlank())
                throw new IllegalArgumentException("Require dedicated loopback test credentials");
        }
        @Override public String toString() { return "Local lab "+name; }
        public static Config environment() {
            return new Config(Integer.parseInt(required("SC_DB_PORT")),required("SC_DB_NAME"),
                    required("SC_DB_USER"),required("SC_DB_PASS"));
        }
        public static String required(String key) {
            String value=System.getenv(key);
            if (value==null || value.isBlank()) throw new IllegalStateException("Missing "+key);
            return value;
        }
    }

    public static final class Access implements AutoCloseable {
        private final HikariDataSource ds;
        final JdbcTemplate sql;
        private final TransactionTemplate tx;
        private Access(Config config,String name,int count) {
            var opts=new HikariConfig();
            opts.setJdbcUrl("jdbc:mysql://127.0.0.1:"+config.port()+"/"+config.name()
                    +"?sslMode=REQUIRED&connectionTimeZone=UTC&forceConnectionTimeZoneToSession=true"
                    +"&characterEncoding=UTF-8&rewriteBatchedStatements=true&connectTimeout=2000"
                    +"&socketTimeout=5000&allowLoadLocalInfile=false&useAffectedRows=false");
            opts.setUsername(config.user());
            opts.setPassword(config.secret());
            opts.setPoolName("sc-"+name);
            opts.setMaximumPoolSize(count);
            opts.setMinimumIdle(1);
            opts.setConnectionTimeout(2200);
            opts.setValidationTimeout(1100);
            opts.setConnectionInitSql("SET SESSION innodb_lock_wait_timeout=2");
            opts.setTransactionIsolation("TRANSACTION_READ_COMMITTED");
            ds=new HikariDataSource(opts);
            sql=new JdbcTemplate(ds);
            tx=new TransactionTemplate(new JdbcTransactionManager(ds));
            tx.setIsolationLevel(TransactionDefinition.ISOLATION_READ_COMMITTED);
            tx.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
            tx.setTimeout(8);
        }

        <T> T call(Supplier<T> action) {
            for (int attempt=0;;attempt++) {
                try { return tx.execute(ignored -> action.get()); }
                catch (TransientDataAccessException rollback) {
                    if (attempt>=2 || Thread.currentThread().isInterrupted()) throw rollback;
                    LockSupport.parkNanos(ThreadLocalRandom.current().nextLong(1_000_000L,15_000_000L));
                }
            }
        }
        @Override public void close() { ds.close(); }
    }

    public final Access metadata, scheduler, pulse;
    public Database(Config config) {
        metadata=new Access(config,"http",8);
        try {
            Flyway migration=Flyway.configure().dataSource(metadata.ds).locations("classpath:db/migration")
                    .cleanDisabled(true).validateMigrationNaming(true).lockRetryCount(40).load();
            migration.migrate();
            migration.validate();
            scheduler=new Access(config,"jobs",6);
            try { pulse=new Access(config,"heartbeat",2); }
            catch (RuntimeException failure) { scheduler.close(); throw failure; }
        } catch (RuntimeException failure) { metadata.close(); throw failure; }
    }

    static <T> T one(List<T> values) {
        if (values.size()!=1) throw Model.missing();
        return values.getFirst();
    }

    static void exactly(int changed) {
        if (changed!=1) throw new Conflict("condition affected "+changed+" rows");
    }
    public static final class Conflict extends RuntimeException {
        public Conflict(String detail) { super(detail); }
    }

    /** Serialized dispatch cursor. Created batches and successful claims join at the current tail. */
    static long cursor(Access db) {
        return db.sql.queryForObject("SELECT turn_no FROM sc_dispatch WHERE lane_id=1 FOR UPDATE",Long.class);
    }
    static long advance(Access db,long old) {
        exactly(db.sql.update("UPDATE sc_dispatch SET turn_no=turn_no+1 WHERE lane_id=1 AND turn_no=?",old));
        return Math.incrementExact(old);
    }
    @Override public void close() { pulse.close(); scheduler.close(); metadata.close(); }
}
