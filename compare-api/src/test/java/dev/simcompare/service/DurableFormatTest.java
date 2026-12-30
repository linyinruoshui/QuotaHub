package dev.simcompare.service;

import dev.simcompare.domain.AlignedPoint;
import dev.simcompare.domain.PointKey;
import dev.simcompare.input.CsvInput;
import dev.simcompare.persistence.Database;
import dev.simcompare.persistence.Model;
import dev.simcompare.persistence.Model.FileRef;
import dev.simcompare.persistence.Work.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;

import static org.junit.jupiter.api.Assertions.*;

class DurableFormatTest {
    private static final BatchPlan.Key JOB=new BatchPlan.Key("Batch","One");
    private static final Sharding.Identity ID=new Sharding.Identity(JOB,"T",0,0);
    private static final long HIGH=PointKey.MAX_FRAME;
    private static final Sharding.Shard SHARD=new Sharding.Shard(ID,List.of(0L,3L,HIGH));
    private static final String HASH=Model.sha(new byte[]{1,2,3});
    private static final Sharding.Part PART=new Sharding.Part(ID,List.of(
            new AlignedPoint(new PointKey("T",0),new BigDecimal("0.000"),null),
            new AlignedPoint(new PointKey("T",3),null,new BigDecimal("123.000000000000001")),
            new AlignedPoint(new PointKey("T",HIGH),new BigDecimal("-999999999999999999999999999999.999999999999999"),
                    new BigDecimal("1.000"))));

    @Test void binaryRecordPreservesNullableSidesAndScale() throws Exception {
        var data=PartCodec.encode(HASH,PART);
        var restored=PartCodec.decode(HASH,SHARD,data);
        assertEquals(PART,restored);
        assertEquals(3,restored.points().getFirst().reference().scale());
        assertArrayEquals(data,PartCodec.encode(HASH,restored));
        assertEquals(HIGH,restored.points().getLast().key().frame());
    }
    @Test void binaryIdentityRejectsTruncationTrailingBytesAndWrongPlan() throws Exception {
        var bytes=PartCodec.encode(HASH,PART);
        for (int end=0;end<bytes.length;end++) {
            var cut=Arrays.copyOf(bytes,end);
            assertThrows(Integrity.class,() -> PartCodec.decode(HASH,SHARD,cut));
        }
        assertThrows(Integrity.class,() -> PartCodec.decode("wrong",SHARD,bytes));
        assertThrows(Integrity.class,() -> PartCodec.decode(HASH,SHARD,Arrays.copyOf(bytes,bytes.length+1)));
        assertThrows(Integrity.class,() -> PartCodec.decode(HASH,new Sharding.Shard(ID,List.of(0L,2L,HIGH)),bytes));
        bytes[0]^=1;
        assertThrows(Integrity.class,() -> PartCodec.decode(HASH,SHARD,bytes));
    }
    private Lease lease(String hash,int count,int size) {
        var input=new FileRef("id","key",HASH,120);
        return new Lease("j","Batch","One","INITIAL",1,"p",1,240,"0.10",size,0,Model.ALGORITHM,hash,count,
                input,input,null,null);
    }
    @Test void planRequiresEveryFrameOrdinalAndInputVersion() {
        var plan=PlanIdentity.seal(lease(null,0,3),List.of(SHARD),List.of());
        var source=lease(plan.hash(),1,3);
        assertEquals(plan,PlanIdentity.seal(source,List.of(SHARD),plan.slots()));
        assertThrows(Integrity.class,() -> PlanIdentity.seal(source,List.of(SHARD),List.of()));
        assertThrows(Integrity.class,() -> PlanIdentity.seal(lease(plan.hash(),1,4),List.of(SHARD),plan.slots()));
        var bad=new Sharding.Shard(ID,List.of(0L,2L,HIGH));
        assertThrows(Integrity.class,() -> PlanIdentity.seal(source,List.of(bad),plan.slots()));
        var ordinal=new Sharding.Shard(new Sharding.Identity(JOB,"T",1,0),SHARD.frames());
        assertThrows(Integrity.class,() -> PlanIdentity.seal(source,List.of(ordinal),plan.slots()));
        assertThrows(IllegalArgumentException.class,() ->
                PlanIdentity.seal(source,Collections.nCopies(8193,SHARD),plan.slots()));
    }
    @Test void ledgerChecksValuesIncludingScaleEvenWithValidKeySet() {
        var ref=new CsvInput.Series(Map.of("A",Map.of(1L,new BigDecimal("8.0"))),HASH);
        var data=new Sharding.Inputs(ref,ref);
        var shard=Sharding.plan(JOB,data,1).getFirst();
        var ledger=new Sharding.Ledger(List.of(shard));
        var change=new AlignedPoint(new PointKey("A",1),new BigDecimal("8"),new BigDecimal("8.0"));
        ledger.accept(0,new Sharding.Part(shard.id(),List.of(change)));
        assertThrows(IllegalStateException.class,() -> ledger.merge(data));
    }
    @Test void storageRejectsEscapesAndSameLengthMutation(@TempDir Path path) throws Exception {
        Files.writeString(path.resolve(".scope"),"scp3testing");
        var store=new ObjectStore(path,"scp3testing");
        var file=store.upload("channel,frame,value\r\nA,1,2.00\r\n".getBytes(java.nio.charset.StandardCharsets.UTF_8));
        assertEquals(new BigDecimal("2.00"),store.input(file,"ref").channels().get("A").get(1L));
        Files.writeString(path.resolve(file.key()),"channel,frame,value\r\nA,1,3.00\r\n");
        assertThrows(ObjectStore.Corrupt.class,() -> store.input(file,"ref"));
        for (String key:List.of("in/../foo","obj/../../foo","/absolute","in/q%5Cname","obj/c:path","in\\test"))
            assertThrows(ObjectStore.Corrupt.class,() -> store.part(key,HASH));
        assertThrows(java.io.IOException.class,() -> new ObjectStore(path,"foreign"));
    }
    @Test void canonicalFieldsHaveLengthOrderPrecisionAndVersion() {
        assertNotEquals(Model.rule("0.10"),Model.rule("0.1"));
        assertNotEquals(new Model.Hash().field("ab").field("c").hex(),new Model.Hash().field("a").field("bc").hex());
        assertNotEquals(new Model.Hash().field("a").field("b").hex(),new Model.Hash().field("b").field("a").hex());
        assertNotEquals(Model.rule("0.10"),new Model.Hash().field("score-2").field("0.10").hex());
    }
    @Test void dedicatedLocalDatabaseAndControlBudgetsAreRequired() {
        assertThrows(IllegalArgumentException.class,() -> new Database.Config(3306,"scp3x","sc_test","unused"));
        assertThrows(IllegalArgumentException.class,() -> new Database.Config(54321,"other","sc_test","unused"));
        assertThrows(IllegalArgumentException.class,() -> new Policy(5000,3000,3600,3,3));
        assertThrows(IllegalArgumentException.class,() -> new Policy(5000,1000,0,3,3));
    }
}
