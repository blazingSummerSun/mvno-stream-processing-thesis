package com.example.mvno.common.run;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import org.roaringbitmap.longlong.Roaring64Bitmap;
import tools.jackson.databind.SerializationFeature;
import tools.jackson.databind.json.JsonMapper;

/**
 * Files that generator and collector exchange through the run directory {@code results/<scenario>/<variant>/<run>/}.
 * Order: the generator writes {@code run-plan.json} before t0, {@code valid-ids.bin} and then {@code expected.json}
 * at the end; every file is written atomically (temp file + rename), so a reader never sees a partial file.
 */
public final class RunFiles {

    public static final String RUN_PLAN = "run-plan.json";
    public static final String EXPECTED = "expected.json";
    public static final String VALID_IDS = "valid-ids.bin";

    static final JsonMapper MAPPER = JsonMapper.builder().enable(SerializationFeature.INDENT_OUTPUT).build();

    private RunFiles() {
    }

    public static void writeJson(Path file, Object value) {
        write(file, MAPPER.writeValueAsBytes(value));
    }

    public static <T> T readJson(Path file, Class<T> type) {
        try {
            return MAPPER.readValue(Files.readAllBytes(file), type);
        } catch (IOException e) {
            throw new UncheckedIOException("Cannot read " + file, e);
        }
    }

    /** {@code valid-ids.bin}: the serialized bitmap of the valid traffic event ids. */
    public static void writeValidIds(Path file, Roaring64Bitmap ids) {
        ids.runOptimize();
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(bytes)) {
            ids.serialize(out);
        } catch (IOException e) {
            throw new UncheckedIOException("Cannot serialize valid ids", e);
        }
        write(file, bytes.toByteArray());
    }

    public static Roaring64Bitmap readValidIds(Path file) {
        Roaring64Bitmap ids = new Roaring64Bitmap();
        try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(Files.readAllBytes(file)))) {
            ids.deserialize(in);
        } catch (IOException e) {
            throw new UncheckedIOException("Cannot read " + file, e);
        }
        return ids;
    }

    /** Writes {@code bytes} to a temp file in the same directory and renames it to {@code file}. */
    public static void write(Path file, byte[] bytes) {
        try {
            Path dir = file.toAbsolutePath().getParent();
            Files.createDirectories(dir);
            Path tmp = Files.createTempFile(dir, file.getFileName().toString(), ".tmp");
            Files.write(tmp, bytes);
            Files.move(tmp, file, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } catch (IOException e) {
            throw new UncheckedIOException("Cannot write " + file, e);
        }
    }
}
