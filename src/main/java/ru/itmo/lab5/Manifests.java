package ru.itmo.lab5;

import org.apache.avro.file.DataFileReader;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericRecord;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

final class Manifests {
    private Manifests() {
    }

    static Set<Path> inspect(Metadata metadata) throws IOException {
        Set<Path> active = new TreeSet<>();
        System.out.println("Manifest List: " + metadata.manifestList().getFileName());
        try (var list = open(metadata.manifestList())) {
            for (GenericRecord manifest : list) {
                Path file = Metadata.localPath(manifest.get("manifest_path").toString());
                System.out.printf("Manifest: %s  added_snapshot_id=%s%n",
                        file.getFileName(), manifest.get("added_snapshot_id"));
                readEntries(file, metadata.fields(), active);
            }
        }
        return active;
    }

    private static void readEntries(Path file, List<Metadata.Field> fields, Set<Path> active) throws IOException {
        try (var entries = open(file)) {
            for (GenericRecord entry : entries) {
                int status = (int) entry.get("status");
                String label = switch (status) {
                    case 0 -> "EXISTING";
                    case 1 -> "ADDED";
                    case 2 -> "DELETED";
                    default -> throw new IOException("Неизвестный статус записи " + status);
                };
                GenericRecord data = (GenericRecord) entry.get("data_file");
                Path path = Metadata.localPath(data.get("file_path").toString());
                if (status != 2) {
                    active.add(path);
                }
                System.out.printf("  %d %-8s  rows=%s  %s%n",
                        status, label, data.get("record_count"), path.getFileName());
                printBounds(data, fields);
            }
        }
    }

    private static DataFileReader<GenericRecord> open(Path path) throws IOException {
        return new DataFileReader<>(path.toFile(), new GenericDatumReader<>());
    }

    private static void printBounds(GenericRecord data, List<Metadata.Field> fields) {
        var lower = boundsById(data.get("lower_bounds"));
        var upper = boundsById(data.get("upper_bounds"));
        String format = "    %-3s %-14s %-8s %-15s %s%n";
        System.out.printf(format, "ID", "column", "type", "lower_bounds", "upper_bounds");
        for (var field : fields) {
            System.out.printf(format, field.id(), field.name(), field.type(),
                    decode(lower.get(field.id()), field.type()), decode(upper.get(field.id()), field.type()));
        }
    }

    // В Avro карта с целочисленными ключами хранится как массив пар key/value.
    private static Map<Integer, ByteBuffer> boundsById(Object bounds) {
        if (bounds == null) {
            return Map.of();
        }
        Map<Integer, ByteBuffer> result = new HashMap<>();
        for (Object item : (Collection<?>) bounds) {
            GenericRecord pair = (GenericRecord) item;
            result.put((Integer) pair.get("key"), (ByteBuffer) pair.get("value"));
        }
        return result;
    }

    private static String decode(ByteBuffer bytes, String type) {
        if (bytes == null) {
            return "—";
        }
        ByteBuffer value = bytes.duplicate().order(ByteOrder.LITTLE_ENDIAN);
        return switch (type) {
            case "int" -> Integer.toString(value.getInt());
            case "string" -> StandardCharsets.UTF_8.decode(value).toString();
            case "date" -> LocalDate.ofEpochDay(value.getInt()).toString();
            case "double" -> Double.toString(value.getDouble());
            default -> throw new IllegalArgumentException("Неизвестный тип границы: " + type);
        };
    }
}
