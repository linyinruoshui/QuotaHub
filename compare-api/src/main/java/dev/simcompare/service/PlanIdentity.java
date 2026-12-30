package dev.simcompare.service;

import dev.simcompare.persistence.Model;
import dev.simcompare.persistence.Work.*;
import java.util.*;

final class PlanIdentity {
    private PlanIdentity() {}
    static Plan seal(Lease l,List<Sharding.Shard> shards,List<Slot> persisted) {
        if (shards.size()>8192) throw new IllegalArgumentException("shard limit");
        if (!Model.ALGORITHM.equals(l.version())) throw new Integrity("algorithm version");
        if (l.hash()!=null && (persisted.size()!=shards.size() || l.planned()!=shards.size()))
            throw new Integrity("plan length");
        var hash=new Model.Hash().field(l.version()).field(l.ref().sha()).field(l.sim().sha())
                .field(""+l.k()).field(""+shards.size());
        var slots=new ArrayList<Slot>();
        for (var shard:shards) {
            var id=shard.id();
            var frames=new Model.Hash().field("frames-1");
            for (long frame:shard.frames()) frames.field(Long.toString(frame));
            String frameHash=frames.hex();
            hash.field(id.channel()).field(""+id.ordinal()).field(""+id.slot()).field(frameHash);
            if (l.hash()==null) slots.add(new Slot(id.slot(),id.channel(),id.ordinal(),frameHash,null,null,null));
            else {
                var old=persisted.get(id.slot());
                if (old.index()!=id.slot() || old.ordinal()!=id.ordinal() || !id.channel().equals(old.channel())
                        || !frameHash.equals(old.framesHash())) throw new Integrity("slot hash");
                slots.add(old);
            }
        }
        String result=hash.hex();
        if (l.hash()!=null && !result.equals(l.hash())) throw new Integrity("plan hash");
        return new Plan(result,slots);
    }
}
