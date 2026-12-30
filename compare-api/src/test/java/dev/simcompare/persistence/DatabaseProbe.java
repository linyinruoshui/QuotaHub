package dev.simcompare.persistence;

import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.TransientDataAccessResourceException;
import org.springframework.transaction.CannotCreateTransactionException;
import java.util.List;

/** A restarted mysqld can accept a new client before Hikari has replaced all its stale connections. */
public final class DatabaseProbe {
    private DatabaseProbe() {}

    /** Read the actual session of each application pool inside its transaction. */
    public static String connections(Database db) {
        var facts=new java.util.StringJoiner("|");
        for (var access:List.of(db.metadata,db.scheduler,db.pulse)) {
            facts.add(access.call(() -> {
                var session=access.sql.queryForObject("""
                    SELECT CONCAT_WS(' ',CONNECTION_ID(),VERSION(),@@server_uuid,DATABASE(),
                        @@session.transaction_isolation,UTC_TIMESTAMP(6))""",String.class);
                var tls=access.sql.queryForMap("SHOW SESSION STATUS LIKE 'Ssl_version'").get("Value");
                return session+" "+tls;
            }));
        }
        return facts.toString();
    }

    public static String readiness(Database db) {
        String uuid=null;
        int connected=0;
        try {
            for (var access:List.of(db.metadata,db.scheduler,db.pulse)) {
                String actual=access.call(() -> access.sql.queryForObject("SELECT @@server_uuid",String.class));
                if (actual==null || (uuid!=null && !actual.equals(uuid)))
                    throw new IllegalStateException("Connection pools point at different servers");
                uuid=actual;
                connected++;
            }
        } catch (CannotCreateTransactionException | DataAccessResourceFailureException |
                 TransientDataAccessResourceException recovering) {
            return "CONNECTING "+connected+" "+recovering.getClass().getSimpleName();
        }
        return "READY "+connected+" "+uuid;
    }
}
