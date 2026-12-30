package dev.simcompare.service;

import dev.simcompare.domain.AlignedPoint;
import dev.simcompare.domain.PointKey;
import dev.simcompare.input.Fields;
import dev.simcompare.persistence.Work.Integrity;

import java.io.*;
import java.math.BigDecimal;
import java.util.ArrayList;

/** SCP1: big-endian, explicit identity, exact frame, nullable canonical plain decimal (scale retained). */
final class PartCodec {
    private static final int MAGIC=0x53435031;
    private PartCodec() {}

    static byte[] encode(String plan,Sharding.Part part) throws IOException {
        var bytes=new ByteArrayOutputStream();
        try (var out=new DataOutputStream(bytes)) {
            out.writeInt(MAGIC);
            out.writeUTF(plan);
            var id=part.id();
            out.writeUTF(id.job().batch()); out.writeUTF(id.job().experiment());
            out.writeUTF(id.channel()); out.writeInt(id.ordinal()); out.writeInt(id.slot());
            out.writeInt(part.points().size());
            for (var point:part.points()) {
                if (!point.key().channel().equals(id.channel())) throw new Integrity("channel");
                out.writeLong(point.key().frame());
                writeDecimal(out,point.reference()); writeDecimal(out,point.simulation());
            }
        }
        return bytes.toByteArray();
    }
    private static void writeDecimal(DataOutputStream out,BigDecimal value) throws IOException {
        out.writeBoolean(value!=null);
        if (value!=null) out.writeUTF(value.toPlainString());
    }
    private static BigDecimal decimal(DataInputStream input) throws IOException {
        int marker=input.readUnsignedByte();
        if (marker==0) return null;
        if (marker!=1) throw new Integrity("decimal marker");
        String raw=input.readUTF();
        var value=Fields.value(raw);
        if (!raw.equals(value.toPlainString())) throw new Integrity("decimal spelling");
        return value;
    }

    static Sharding.Part decode(String plan,Sharding.Shard shard,byte[] bytes) {
        var id=shard.id();
        try (var in=new DataInputStream(new ByteArrayInputStream(bytes))) {
            if (in.readInt()!=MAGIC || !in.readUTF().equals(plan) ||
                    !in.readUTF().equals(id.job().batch()) || !in.readUTF().equals(id.job().experiment()) ||
                    !in.readUTF().equals(id.channel()) || in.readInt()!=id.ordinal() || in.readInt()!=id.slot()
                    || in.readInt()!=shard.frames().size()) throw new Integrity("part identity");
            var points=new ArrayList<AlignedPoint>();
            for (long expected:shard.frames()) {
                long frame=in.readLong();
                if (frame!=expected) throw new Integrity("frame identity");
                points.add(new AlignedPoint(new PointKey(id.channel(),frame),decimal(in),decimal(in)));
            }
            if (in.read()!=-1) throw new Integrity("trailing bytes");
            return new Sharding.Part(id,points);
        } catch (IOException | IllegalArgumentException invalid) {
            throw new Integrity("invalid part encoding");
        }
    }
}
