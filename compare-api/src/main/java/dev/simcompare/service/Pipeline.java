package dev.simcompare.service;

import dev.simcompare.persistence.Work.*;
import java.util.function.BiConsumer;

/**
 * A single lease owns one workflow. execute runs on the selected lane. Commit, resolve and
 * advance are serialized by the resident. Only execute touches the object store.
 */
interface Pipeline {
    interface Factory { Pipeline begin(Lease lease); }
    String first();
    Object execute(Ticket ticket) throws Exception;
    void commit(Ticket ticket,Object result);
    boolean confirmed(Ticket ticket,Object result);
    void advance(Ticket ticket,Object result,BiConsumer<String,Integer> ready);
    static String pool(String stage) {
        return switch (stage) {
            case "RESTORE","RESTORE_PARTS","FLUSH" -> "io";
            default -> Stage.valueOf(stage).pool;
        };
    }
}
