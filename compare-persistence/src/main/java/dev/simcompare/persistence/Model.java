package dev.simcompare.persistence;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;

/** IDs and column-shaped values shared by short transactions and the process-local owner. */
public final class Model {
    private Model() {}
    public static final String ALGORITHM="align-1";
    public static final String SCORING="score-1";

    public static String id(String prefix) { return prefix+"_"+UUID.randomUUID().toString().replace("-",""); }
    public static String rule(String tolerance) { return new Hash().field(SCORING).field(tolerance).hex(); }
    public static String sha(byte[] bytes) { return HexFormat.of().formatHex(digest().digest(bytes)); }

    private static MessageDigest digest() {
        try { return MessageDigest.getInstance("SHA-256"); }
        catch (NoSuchAlgorithmException impossible) { throw new IllegalStateException(impossible); }
    }

    /** Each canonical field is UTF-8 with an unsigned big-endian 32-bit length. */
    public static final class Hash {
        private final MessageDigest digest=digest();
        public Hash field(String value) {
            byte[] bytes=value.getBytes(StandardCharsets.UTF_8);
            digest.update(ByteBuffer.allocate(4).putInt(bytes.length).array());
            digest.update(bytes);
            return this;
        }
        public String hex() { return HexFormat.of().formatHex(digest.digest()); }
    }

    public record FileRef(String id,String key,String sha,long bytes) {}
    public record Item(String experimentId,String refFileId,String simFileId,String tolerance,int shardKeys) {}
    public record Binding(String id,boolean created) {}
    public record Pointer(String id,String key,String digest,long size) {}
    public record ItemView(String experimentId,String status,String code,int planned,int merged,
                           String snapshotId,String reportId,String jobId) {}
    public record BatchView(String batchId,String status,List<ItemView> items) {}
    public record ReportView(String reportId,String status,String snapshotId,String tolerance) {}

    public static final class Fault extends RuntimeException {
        public final int status;
        public Fault(int status,String code) { super(code); this.status=status; }
    }
    public static Fault bad() { return new Fault(400,"INVALID_REQUEST"); }
    public static Fault missing() { return new Fault(404,"NOT_FOUND"); }
    public static Fault tooLarge() { return new Fault(413,"LIMIT_EXCEEDED"); }
    public static String external(String state) {
        return switch(state) { case "READY" -> "PENDING"; case "LEASED" -> "RUNNING"; default -> state; };
    }
}
