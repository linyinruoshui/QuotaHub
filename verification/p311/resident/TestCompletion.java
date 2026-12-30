package dev.simcompare.persistence;

import dev.simcompare.persistence.Work.Policy;
import dev.simcompare.persistence.Work.Ticket;
import java.util.List;

/** No file writes. Complete synthetic ALIGN and REPORT work through the same job fence as the server. */
public final class TestCompletion extends Fenced {
    public TestCompletion(Database db, Policy policy) {
        super(db.scheduler, policy, Checkpoints.NONE);
    }

    public void finish(List<Ticket> slices, Ticket report) {
        valid(report.lease(), () -> {
            for (var slice : slices) change(slice, "RUNNING", "OK", null);
            change(report, "RUNNING", "OK", null);
            terminal(report.lease(), "OK", report.id(), false);
            return null;
        });
    }
}
