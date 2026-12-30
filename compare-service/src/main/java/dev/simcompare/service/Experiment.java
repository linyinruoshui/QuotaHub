package dev.simcompare.service;

import dev.simcompare.domain.AlignmentSnapshot;
import dev.simcompare.domain.Report;
import dev.simcompare.input.CsvInput;
import dev.simcompare.input.Fields;
import dev.simcompare.scoring.Scorer;
import dev.simcompare.storage.ReportStore;
import dev.simcompare.storage.SnapshotStore;

import java.io.IOException;
import java.nio.file.Path;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.io.UncheckedIOException;
import java.util.UUID;
import java.util.List;

/**
 * Only the coordinator advances the stage. Workers read immutable inputs for the current stage.
 * In ALIGN, all siblings share the read-only series and return independent Part instances.
 */
final class Experiment {
    final BatchPlan.Job spec;
    final Path folder;
    final int shardSize;
    int planned, merged, outstanding;
    String failure, diagnostic;
    boolean success;
    Stage current=Stage.READ;
    volatile boolean stopped;
    private boolean writing;
    private Sharding.Inputs inputs;
    private Sharding.Ledger ledger;
    private String refHash, simHash;
    private AlignmentSnapshot snapshot;
    private SnapshotStore.Verified verified;
    private Report report;
    private Path prepared;
    private Path stage() {
        return folder.getParent().getParent().resolveSibling(".pending-"+UUID.randomUUID());
    }

    // Only the coordinator can install the completed directory. A late worker can never
    // claim the published name. The staging directory and the result share a filesystem.
    private Path publish(String name) {
        try {
            for (Path path:List.of(folder.getParent(),folder)) {
                if (Files.notExists(path,LinkOption.NOFOLLOW_LINKS)) Files.createDirectory(path);
                if (!Files.isDirectory(path,LinkOption.NOFOLLOW_LINKS)
                        || !path.toRealPath().equals(path.toAbsolutePath().normalize())) throw new IOException("Redirected output");
            }
            Path target=Files.move(prepared,folder.resolve(name));
            prepared=null;
            return target;
        } catch (IOException failure) { throw new UncheckedIOException(failure); }
    }

    private void discard() {
        if (prepared==null || !Files.isDirectory(prepared,LinkOption.NOFOLLOW_LINKS)) return;
        try {
            for (var name:List.of("manifest.properties","aligned.csv","report.properties","channels.csv","issues.csv","summary.csv"))
                Files.deleteIfExists(prepared.resolve(name));
            Files.delete(prepared);
            prepared=null;
        } catch (IOException failure) {
            System.getLogger(getClass().getName()).log(System.Logger.Level.WARNING,"Unpublished staging directory retained",failure);
        }
    }

    Experiment(BatchPlan.Job spec, Path results, int shardSize) {
        this.spec=spec;
        folder=results.resolve(spec.key().batch()).resolve(spec.key().experiment());
        this.shardSize=shardSize;
    }

    /** A stop cannot grant a new write. A grant already in progress is explicitly accounted for. */
    synchronized boolean authorizeWrite() {
        if (stopped || writing) return false;
        writing=true;
        return true;
    }

    synchronized void endWrite() { writing=false; }

    synchronized void stop(String reason, String detail) {
        if (stopped || success) return;
        failure=reason;
        diagnostic=detail + (writing ? " | publication already authorized" : "");
        stopped=true;
    }

    Object execute(Task task) throws Exception {
        return switch (task.stage) {
            case READ -> {
                if (Math.addExact(BatchPlan.currentSize(spec.reference()),BatchPlan.currentSize(spec.simulation())) != spec.bytes()) {
                    throw new IOException("Input size changed after admission");
                }
                yield new Sharding.Inputs(CsvInput.read(spec.reference(),"ref"),CsvInput.read(spec.simulation(),"sim"));
            }
            case PLAN -> Sharding.plan(spec.key(),inputs,shardSize);
            case ALIGN -> Sharding.align(task.shard,inputs);
            case MERGE -> ledger.merge(inputs);
            case SNAPSHOT -> {
                Path path = stage();
                SnapshotStore.save(path,snapshot,refHash,simHash);
                prepared=path;
                yield SnapshotStore.load(path);
            }
            case SCORE -> Scorer.score(verified.snapshot(),Fields.tolerance(spec.tolerance()));
            case REPORT -> {
                Path path=stage();
                ReportStore.save(path,verified,report);
                prepared=path;
                yield null;
            }
        };
    }

    interface Next {
        void ready(Stage stage, Sharding.Shard shard);
    }

    @SuppressWarnings("unchecked")
    void advance(Task task, Object result, Next next) {
        if (stopped || success) throw new IllegalStateException("Terminal experiment");
        switch (task.stage) {
            case READ -> {
                inputs=(Sharding.Inputs)result;
                refHash=inputs.reference().sha256();
                simHash=inputs.simulation().sha256();
                next.ready(Stage.PLAN,null);
            }
            case PLAN -> {
                var plan=(List<Sharding.Shard>)result;
                ledger=new Sharding.Ledger(plan);
                planned=plan.size();
                for (var shard : plan) next.ready(Stage.ALIGN,shard);
            }
            case ALIGN -> {
                ledger.accept(task.shard.id().slot(),(Sharding.Part)result);
                if (ledger.complete()) next.ready(Stage.MERGE,null);
            }
            case MERGE -> {
                snapshot=(AlignmentSnapshot)result;
                merged=ledger.received();
                if (planned==0 || planned!=merged) throw new IllegalStateException("Incomplete merge");
                ledger=null;
                inputs=null;
                next.ready(Stage.SNAPSHOT,null);
            }
            case SNAPSHOT -> {
                var saved=(SnapshotStore.Verified)result;
                verified=new SnapshotStore.Verified(publish("snap"),saved.snapshot(),saved.refHash(),
                        saved.simHash(),saved.alignedHash());
                snapshot=null;
                next.ready(Stage.SCORE,null);
            }
            case SCORE -> {
                report=(Report)result;
                next.ready(Stage.REPORT,null);
            }
            case REPORT -> { publish("report"); success=true; }
        }
    }

    static String failure(Stage stage, Throwable error) {
        if (error instanceof IllegalArgumentException) {
            if (stage==Stage.READ || stage==Stage.PLAN) return "ALIGN_ERROR";
            if (stage==Stage.SCORE && error.getMessage()!=null && error.getMessage().contains("[TOLERANCE]")) {
                return "SCORE_ERROR";
            }
        }
        return "SYSTEM_ERROR";
    }

    void releaseData() {
        discard();
        inputs=null;
        ledger=null;
        snapshot=null;
        verified=null;
        report=null;
    }
}
