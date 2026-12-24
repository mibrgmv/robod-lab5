package ru.itmo.lab5;

import org.apache.avro.file.DataFileReader;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericRecord;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Path;
import java.util.Collection;
import java.util.Set;
import java.util.TreeSet;

final class Manifests {
    private Manifests() {
    }

    static Set<Path> inspect(Metadata metadata) throws IOException {
        int amountId = metadata.fields().get("amount");
        Set<Path> active = new TreeSet<>();
        System.out.println("Manifest List: " + metadata.manifestList().getFileName());
        System.out.printf("data_file.lower_bounds[%d] .. upper_bounds[%d] (amount)%n", amountId, amountId);
        try (var list = open(metadata.manifestList())) {
            for (GenericRecord manifest : list) {
                Path file = Metadata.localPath(manifest.get("manifest_path").toString());
                System.out.printf("Manifest: %s  added_snapshot_id=%s%n",
                        file.getFileName(), manifest.get("added_snapshot_id"));
                readEntries(file, amountId, active);
            }
        }
        return active;
    }

    private static void readEntries(Path file, int amountId, Set<Path> active) throws IOException {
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
                System.out.printf("  %d %-8s  rows=%s  amount=[%s, %s]  %s%n",
                        status, label, data.get("record_count"),
                        bound(data.get("lower_bounds"), amountId),
                        bound(data.get("upper_bounds"), amountId), path.getFileName());
            }
        }
    }

    private static DataFileReader<GenericRecord> open(Path path) throws IOException {
        return new DataFileReader<>(path.toFile(), new GenericDatumReader<>());
    }

    // В Avro карта с целочисленными ключами хранится как массив пар key/value.
    private static Double bound(Object bounds, int fieldId) {
        if (bounds == null) {
            return null;
        }
        for (Object item : (Collection<?>) bounds) {
            GenericRecord pair = (GenericRecord) item;
            if ((int) pair.get("key") == fieldId) {
                ByteBuffer bytes = (ByteBuffer) pair.get("value");
                return bytes.duplicate().order(ByteOrder.LITTLE_ENDIAN).getDouble();
            }
        }
        return null;
    }
}
