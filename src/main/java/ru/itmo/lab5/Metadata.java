package ru.itmo.lab5;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

record Metadata(Path json, int schemaId, List<Field> fields, long snapshotId, Path manifestList) {
    record Field(int id, String name, String type) {}

    private static final ObjectMapper JSON = new ObjectMapper();

    static Metadata read(Path table) throws IOException {
        Path dir = table.resolve("metadata");
        // Один процесс читает каталог сразу после своего коммита.
        int version = Integer.parseInt(Files.readString(dir.resolve("version-hint.text")).trim());
        Path file = dir.resolve("v" + version + ".metadata.json");
        JsonNode root = JSON.readTree(file.toFile());
        int schemaId = root.required("current-schema-id").asInt();
        JsonNode schema = find(root.required("schemas"), "schema-id", schemaId);
        List<Field> fields = new ArrayList<>();
        for (JsonNode field : schema.required("fields")) {
            fields.add(new Field(field.required("id").asInt(), field.required("name").asText(),
                    field.required("type").asText()));
        }

        long snapshotId = root.path("current-snapshot-id").asLong(-1);
        Path list = null;
        if (snapshotId != -1) {
            JsonNode snapshot = find(root.required("snapshots"), "snapshot-id", snapshotId);
            list = localPath(snapshot.required("manifest-list").asText());
        }
        return new Metadata(file, schemaId, List.copyOf(fields), snapshotId, list);
    }

    private static JsonNode find(JsonNode nodes, String key, long id) throws IOException {
        for (JsonNode node : nodes) {
            if (node.required(key).asLong() == id) {
                return node;
            }
        }
        throw new IOException("В metadata.json нет записи " + key + "=" + id);
    }

    static Path localPath(String path) {
        return path.startsWith("file:") ? Path.of(URI.create(path)) : Path.of(path);
    }

    void print() {
        String columns = fields.stream()
                .map(field -> field.name() + "#" + field.id())
                .collect(Collectors.joining(", "));
        System.out.printf("%s  snapshot=%s  schema=%d  [%s]%n",
                json.getFileName(), snapshotId == -1 ? "—" : snapshotId, schemaId, columns);
    }
}
