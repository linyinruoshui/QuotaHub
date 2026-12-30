package dev.simcompare.persistence;

import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;

import java.util.*;
import java.util.function.Supplier;

import static dev.simcompare.persistence.Database.*;
import static dev.simcompare.persistence.Model.*;

/** Only the authenticated principal can select an input, job or committed artifact pointer. */
public final class Requests {
    private final Access db;
    private final JdbcTemplate sql;
    private final Checkpoints hooks;

    public Requests(Database database,Checkpoints hooks) {
        this.db=database.metadata;
        this.sql=db.sql;
        this.hooks=hooks;
    }

    public void remember(String owner,FileRef file) {
        exactly(sql.update("""
            INSERT INTO sc_input(file_id,owner_id,object_key,sha256,size_bytes,created_at)
            VALUES(?,?,?,?,?,UTC_TIMESTAMP(6))""",file.id(),owner,file.key(),file.sha(),file.bytes()));
    }

    public Binding batch(String owner,String key,List<Item> items,long maxPair) {
        var hash=new Hash().field("BATCH").field(ALGORITHM).field(SCORING).field(""+items.size());
        var ids=new LinkedHashSet<String>();
        for (var item:items) {
            hash.field(item.experimentId()).field(item.refFileId()).field(item.simFileId())
                    .field(item.tolerance()).field(Integer.toString(item.shardKeys()));
            ids.add(item.refFileId());
            ids.add(item.simFileId());
        }
        // Immutable file metadata. Distinct IDs are material even for byte-identical uploads.
        Map<String,Long> sizes=new HashMap<>();
        var args=new ArrayList<Object>();
        args.add(owner); args.addAll(ids);
        String placeholders=String.join(",",Collections.nCopies(ids.size(),"?"));
        sql.query("SELECT file_id,size_bytes FROM sc_input WHERE owner_id=? AND file_id IN ("+placeholders+")",
                rs -> { sizes.put(rs.getString(1),rs.getLong(2)); },args.toArray());
        if (sizes.size()!=ids.size()) throw missing();
        String batch=id("b");
        var rows=new ArrayList<Object[]>();
        for (var item:items) {
            long pair=Math.addExact(sizes.get(item.refFileId()),sizes.get(item.simFileId()));
            if (pair>maxPair) throw tooLarge();
            rows.add(new Object[]{id("j"),batch,item.experimentId(),item.experimentId().toLowerCase(Locale.ROOT),
                    rows.size(),item.refFileId(),item.simFileId(),pair,item.tolerance(),item.shardKeys(),ALGORITHM});
        }
        return request(owner,"BATCH",key,hash.hex(),() -> {
            long turn=advance(db,cursor(db));
            exactly(sql.update("""
                INSERT INTO sc_batch(batch_id,owner_id,total,status,created_at,last_turn)
                VALUES(?,?,?,'PENDING',UTC_TIMESTAMP(6),?)""",batch,owner,items.size(),turn));
            int[] result=sql.batchUpdate("""
                INSERT INTO sc_job(job_id,batch_id,kind,experiment_id,initial_key,item_no,ref_id,sim_id,pair_bytes,
                    tolerance_text,shard_keys,algorithm_rev,state,stage,eligible_at,created_at)
                VALUES(?,?,'INITIAL',?,?,?,?,?,?,?,?,?,'READY','READ',UTC_TIMESTAMP(6),UTC_TIMESTAMP(6))""",rows);
            if (result.length!=rows.size() || Arrays.stream(result).anyMatch(n -> n!=1 && n!=java.sql.Statement.SUCCESS_NO_INFO))
                throw new IllegalStateException("Incomplete job insert");
            // The cursor is held until this transaction commits. Allocate the
            // immutable prefix in input order, even for equal DB timestamps.
            int inserted=sql.update("""
                INSERT INTO sc_event(job_id,epoch,event_name,created_at)
                SELECT job_id,0,'ENQUEUED',created_at FROM sc_job
                WHERE batch_id=? AND kind='INITIAL' ORDER BY item_no""",batch);
            if (inserted!=rows.size()) throw new IllegalStateException("Incomplete queue prefix");
            return new Binding(batch,true);
        });
    }

    public Binding rescore(String owner,String key,String snapshot,String tolerance) {
        var src=snapshot(owner,snapshot);
        var hash=new Hash().field("RESCORE").field(SCORING).field(snapshot).field(tolerance).hex();
        String rule=rule(tolerance);
        return request(owner,"RESCORE",key,hash,() -> {
            var reports=sql.queryForList("SELECT report_id FROM sc_report WHERE snapshot_id=? AND rule_hash=?",
                    String.class,snapshot,rule);
            if (!reports.isEmpty()) return new Binding(one(reports),false);
            String job=id("j"), report=id("r");
            // Serialize with the fair cursor only while adding work. A terminal group rejoins at the tail.
            long turn=cursor(db);
            String batch=one(sql.queryForList("""
                SELECT j.batch_id FROM sc_snapshot s JOIN sc_job j ON s.job_id=j.job_id
                JOIN sc_batch b ON b.batch_id=j.batch_id WHERE s.snapshot_id=? AND b.owner_id=?""",
                    String.class,snapshot,owner));
            if (sql.queryForList("""
                SELECT job_id FROM sc_job WHERE batch_id=? AND
                  (state IN ('READY','RETRY_WAIT') OR
                   (state IN ('LEASED','RUNNING') AND lease_until<=UTC_TIMESTAMP(6))) LIMIT 1""",
                    String.class,batch).isEmpty()) {
                exactly(sql.update("UPDATE sc_batch SET last_turn=? WHERE batch_id=?",advance(db,turn),batch));
            }
            exactly(sql.update("""
                INSERT INTO sc_job(job_id,batch_id,kind,experiment_id,item_no,source_snapshot,pair_bytes,tolerance_text,
                    shard_keys,algorithm_rev,state,stage,eligible_at,created_at)
                SELECT ?,j.batch_id,'RESCORE',j.experiment_id,j.item_no,s.snapshot_id,?,?,j.shard_keys,j.algorithm_rev,
                    'READY','SCORE',UTC_TIMESTAMP(6),UTC_TIMESTAMP(6)
                FROM sc_snapshot s JOIN sc_job j ON j.job_id=s.job_id WHERE s.snapshot_id=?""",
                    job,src.size(),tolerance,snapshot));
            insertReport(sql,report,snapshot,job,rule);
            // Idempotent hits create no arrival. A rolled-back race may leave a gap,
            // never a committed sequence ahead of an older member of this batch.
            exactly(sql.update("""
                INSERT INTO sc_event(job_id,epoch,event_name,created_at)
                VALUES(?,0,'ENQUEUED',UTC_TIMESTAMP(6))""",job));
            return new Binding(report,true);
        });
    }

    static void insertReport(JdbcTemplate sql,String id,String snapshot,String job,String rule) {
        exactly(sql.update("""
            INSERT INTO sc_report(report_id,snapshot_id,job_id,rule_hash,status)
            VALUES(?,?,?,?,'PENDING')""",id,snapshot,job,rule));
    }

    private Binding request(String owner,String op,String key,String hash,Supplier<Binding> create) {
        for (int round=0;;round++) {
            try {
                Binding result=db.call(() -> {
                    Binding prior=lookup(owner,op,key,hash);
                    if (prior!=null) return prior;
                    Binding value=create.get();
                    exactly(sql.update("""
                        INSERT INTO sc_request(owner_id,operation,idem_key,payload_hash,resource_id,created_at)
                        VALUES(?,?,?,?,?,UTC_TIMESTAMP(6))""",owner,op,key,hash,value.id()));
                    hooks.hit(op+"_BEFORE_COMMIT",value.id());
                    return value;
                });
                if (result.created()) hooks.hit(op+"_COMMITTED",result.id());
                return result;
            } catch (DuplicateKeyException raced) {
                // Both duplicate request and duplicate rule roll back the complete candidate resource.
                Binding winner=db.call(() -> lookup(owner,op,key,hash));
                if (winner!=null) return winner;
                if (round>=3) throw raced;
                // A different key won the rule uniqueness race. Repeat to bind this key to that winner.
            }
        }
    }

    private Binding lookup(String owner,String op,String key,String hash) {
        var old=sql.query("""
            SELECT payload_hash,resource_id FROM sc_request
            WHERE owner_id=? AND operation=? AND idem_key=?""",(r,n) -> {
                if (!hash.equals(r.getString(1))) throw new Fault(409,"KEY_CONFLICT");
                return new Binding(r.getString(2),false);
            },owner,op,key);
        return old.isEmpty()?null:one(old);
    }

    private static final String ITEM="""
        SELECT j.experiment_id,j.state,j.code,j.planned,j.merged,COALESCE(s.snapshot_id,j.source_snapshot),
            r.report_id,j.job_id,b.status,b.total
        FROM sc_job j JOIN sc_batch b ON j.batch_id=b.batch_id
        LEFT JOIN sc_snapshot s ON s.job_id=j.job_id LEFT JOIN sc_report r ON r.job_id=j.job_id
        WHERE b.owner_id=? AND """;
    private static final RowMapper<ItemView> ITEM_ROW=(rs,n) ->
            new ItemView(rs.getString(1),external(rs.getString(2)),rs.getString(3),rs.getInt(4),rs.getInt(5),
                    rs.getString(6),rs.getString(7),rs.getString(8));

    public BatchView batch(String owner,String id) {
        return sql.query(ITEM+" j.batch_id=? AND j.kind='INITIAL' ORDER BY j.item_no",rs -> {
            var rows=new ArrayList<ItemView>();
            if (!rs.next()) throw missing();
            String state=rs.getString(9);
            int total=rs.getInt(10);
            do { rows.add(ITEM_ROW.mapRow(rs,rows.size())); } while (rs.next());
            if (total!=rows.size()) throw new IllegalStateException("Batch cardinality");
            return new BatchView(id,state,List.copyOf(rows));
        },owner,id);
    }

    public ItemView job(String owner,String id) {
        return one(sql.query(ITEM+" j.job_id=?",ITEM_ROW,owner,id));
    }

    public Pointer snapshot(String owner,String snapshot) {
        return one(sql.query("""
            SELECT s.object_key,s.manifest_hash,s.size_bytes FROM sc_snapshot s
            JOIN sc_job j ON j.job_id=s.job_id JOIN sc_batch b ON b.batch_id=j.batch_id
            WHERE s.snapshot_id=? AND b.owner_id=?""",
                (r,n) -> new Pointer(snapshot,r.getString(1),r.getString(2),r.getLong(3)),snapshot,owner));
    }

    private static final String REPORT="""
        SELECT r.status,r.snapshot_id,j.tolerance_text,r.object_key,r.manifest_hash,j.state
        FROM sc_report r JOIN sc_job j ON j.job_id=r.job_id JOIN sc_batch b ON b.batch_id=j.batch_id
        JOIN sc_snapshot s ON r.snapshot_id=s.snapshot_id JOIN sc_job p ON p.job_id=s.job_id
        WHERE r.report_id=? AND b.owner_id=? AND p.batch_id=j.batch_id
        AND (j.job_id=p.job_id OR j.source_snapshot=s.snapshot_id)""";

    public ReportView report(String owner,String id) {
        return one(sql.query(REPORT,(r,n) -> new ReportView(id,external(r.getString(1).equals("PENDING") ?
                r.getString(6):r.getString(1)),r.getString(2),r.getString(3)),id,owner));
    }

    public Pointer result(String owner,String id) {
        return one(sql.query(REPORT,(r,n) -> {
            if (!"SUCCEEDED".equals(r.getString(1)) || !"SUCCEEDED".equals(r.getString(6)))
                throw new Fault(409,"REPORT_NOT_READY");
            return new Pointer(id,r.getString(4),r.getString(5),-1);
        },id,owner));
    }
}
