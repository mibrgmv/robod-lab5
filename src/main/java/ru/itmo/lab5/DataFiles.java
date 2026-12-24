package ru.itmo.lab5;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;

record DataFiles(Set<Path> physical, Set<Path> active) {
    static DataFiles read(Path table, Metadata metadata) throws IOException {
        try (var files = Files.walk(table.resolve("data"))) {
            Set<Path> physical = files.filter(path -> path.toString().endsWith(".parquet"))
                    .collect(Collectors.toCollection(TreeSet::new));
            return new DataFiles(physical, Manifests.inspect(metadata));
        }
    }

    void compareWith(DataFiles before, Path table) {
        System.out.println("Parquet до -> после DELETE (1 = присутствует, 0 = отсутствует)");
        Set<Path> paths = new TreeSet<>(before.physical);
        paths.addAll(physical);
        for (Path file : paths) {
            System.out.printf("  диск %d -> %d   snapshot %d -> %d   %s%n",
                    before.physical.contains(file) ? 1 : 0, physical.contains(file) ? 1 : 0,
                    before.active.contains(file) ? 1 : 0, active.contains(file) ? 1 : 0,
                    table.relativize(file));
        }
    }
}
