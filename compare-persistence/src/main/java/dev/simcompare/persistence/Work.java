package dev.simcompare.persistence;

import java.util.List;

import static dev.simcompare.persistence.Model.*;

/** An epoch identifies a lease. A ticket identifies one physical execute call. */
public final class Work {
    private Work() {}
    public record Policy(int leaseMillis,int heartbeatMillis,int jobSeconds,int maxRecoveries,int maxFailures) {
        public Policy {
            if (leaseMillis<800 || leaseMillis>300000 || heartbeatMillis<100 || heartbeatMillis*2L>=leaseMillis
                    || jobSeconds<5 || jobSeconds>14400 || maxRecoveries<0 || maxRecoveries>8
                    || maxFailures<0 || maxFailures>8) throw new IllegalArgumentException("Invalid lease policy");
        }
    }
    public record Lease(String id,String batch,String name,String kind,long epoch,String owner,long turn,
                        long bytes,String tolerance,int k,int failures,String version,String hash,int planned,
                        FileRef ref,FileRef sim,Pointer snapshot,String report) {}
    public record Picked(Lease lease,String immediateFailure) {}
    public record Ticket(Lease lease,String stage,int slot,String id,int attempt,int rejected) {}
    public record Reservation(Ticket ticket,long waitMicros) {}
    public record Slot(int index,String channel,int ordinal,String framesHash,String winner,String key,String sha) {}
    public record Plan(String hash,List<Slot> slots) {
        public Plan { slots=List.copyOf(slots); }
    }
    public record ObjectRef(String key,String hash,long bytes) {}
    public record Slice(Ticket source,String framesHash,ObjectRef object) {}
    public static final class Stale extends RuntimeException {
        public Stale(String cause) { super(cause); }
    }
    public static final class Integrity extends RuntimeException {
        public Integrity(String cause) { super(cause); }
    }
}
