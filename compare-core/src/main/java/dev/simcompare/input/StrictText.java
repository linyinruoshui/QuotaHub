package dev.simcompare.input;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.DigestInputStream;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.function.BiConsumer;

/** Hash the exact bytes being parsed, including line endings and the final newline if present. */
public final class StrictText {
    private static final int MAX_LINE_CHARS = 256; // longer than the widest permitted detail row

    private StrictText() {}

    public static MessageDigest sha256() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    }

    public static String read(Path file, String source, BiConsumer<Long, String> consumer) throws IOException {
        if (!Files.isRegularFile(file)) {
            throw new IllegalArgumentException("[INPUT_FILE] " + source + " must be a regular file");
        }
        var digest = sha256();
        long number = 1;
        try (var bytes = new DigestInputStream(Files.newInputStream(file), digest);
             var reader = new BufferedReader(new InputStreamReader(bytes, StandardCharsets.UTF_8.newDecoder()))) {
            var line = new StringBuilder();
            int ch;
            while ((ch = reader.read()) != -1) {
                if (ch == '\r') {
                    if (reader.read() != '\n') {
                        throw new IllegalArgumentException("[LINE_ENDING] bare CR is not supported");
                    }
                    ch = '\n';
                }
                if (ch == '\n') {
                    if (line.isEmpty()) throw new IllegalArgumentException("[BLANK_LINE] empty row");
                    consumer.accept(number, line.toString());
                    number++;
                    line.setLength(0);
                } else {
                    if (ch == '\uFEFF') throw new IllegalArgumentException("[BOM] UTF-8 without BOM required");
                    if (line.length() == MAX_LINE_CHARS) {
                        throw new IllegalArgumentException("[ROW_LENGTH] row exceeds supported format");
                    }
                    line.append((char) ch);
                }
            }
            if (!line.isEmpty()) consumer.accept(number, line.toString());
            else if (number == 1) throw new IllegalArgumentException("[HEADER] empty file");
        } catch (CharacterCodingException e) {
            throw new IllegalArgumentException(source + " [UTF8] malformed UTF-8 input", e);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException(source + " line " + number + " " + e.getMessage(), e);
        }
        return HexFormat.of().formatHex(digest.digest());
    }
}
