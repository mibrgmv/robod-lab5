package ru.itmo.lab5;

import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.List;

public final class App {
    private final Orders orders;
    private final Path table;
    private final BufferedReader input;

    private App(SparkSession spark, Path table, boolean interactive) {
        this.orders = new Orders(spark);
        this.table = table;
        this.input = interactive ? new BufferedReader(new InputStreamReader(System.in)) : null;
    }

    public static void main(String[] args) throws IOException {
        if (args.length > 1 || (args.length == 1 && !args[0].equals("--auto"))) {
            throw new IllegalArgumentException("Допустимый аргумент: --auto");
        }
        String run = LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss-SSS"));
        Path base = Files.createDirectories(Path.of("warehouse").toAbsolutePath());
        Path warehouse = Files.createDirectory(base.resolve(run));
        Path table = warehouse.resolve("lab/orders");
        System.out.println("Таблица: " + table);

        try (SparkSession spark = SparkSession.builder()
                .appName("Iceberg orders")
                .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
                .config("spark.sql.catalog.lake", "org.apache.iceberg.spark.SparkCatalog")
                .config("spark.sql.catalog.lake.type", "hadoop")
                .config("spark.sql.catalog.lake.warehouse", warehouse.toUri().toString())
                .config("spark.sql.catalog.lake.cache-enabled", "false")
                .config("spark.sql.shuffle.partitions", "1")
                .config("spark.ui.enabled", "false")
                .config("spark.ui.showConsoleProgress", "false")
                .getOrCreate()) {
            new App(spark, table, args.length == 0).run();
        }
    }

    private void run() throws IOException {
        System.out.println("\n=== 1. CREATE TABLE и первый INSERT ===");
        orders.create();
        inspect("CREATE");
        orders.insertInitial();
        Metadata first = inspect("S1");
        var initial = orders.current();
        initial.show(false);
        List<Row> firstRows = initial.collectAsList();
        Manifests.inspect(first);
        pause();

        System.out.println("\n=== 2. Новая партиция и эволюция схемы ===");
        orders.append();
        Metadata second = inspect("S2");
        List<Row> secondRows = orders.current().collectAsList();
        orders.addStatus();
        Metadata added = inspect("ADD COLUMN status");
        orders.renameProduct();
        Metadata renamed = inspect("RENAME product -> product_name");
        orders.current().show(false);
        if (added.snapshotId() != second.snapshotId() || renamed.snapshotId() != second.snapshotId()) {
            throw new IllegalStateException("После ALTER изменился snapshot");
        }
        pause();

        System.out.println("\n=== 3. DELETE FROM lake.lab.orders WHERE id = 2 ===");
        System.out.println("До DELETE");
        DataFiles before = DataFiles.read(table, renamed);
        orders.deleteMouse();
        Metadata third = inspect("S3");
        DataFiles after = DataFiles.read(table, third);
        after.compareWith(before, table);
        orders.current().show(false);
        pause();

        System.out.println("\n=== 4. История и Time Travel к S1 ===");
        orders.history();
        orders.snapshotDetails();
        var historical = orders.at(first.snapshotId());
        historical.show(false);
        if (!initial.schema().sameType(historical.schema()) || !firstRows.equals(historical.collectAsList())) {
            throw new IllegalStateException("Данные или схема не совпадают с S1");
        }
        pause();

        rollback(second, secondRows);
    }

    private void rollback(Metadata second, List<Row> secondRows) throws IOException {
        System.out.println("\n=== 5. Возврат к S2 ===");
        orders.rollback(second.snapshotId());
        Metadata rolledBack = inspect("После процедуры");
        if (rolledBack.snapshotId() != second.snapshotId()) {
            throw new IllegalStateException("Текущий snapshot не совпал с S2");
        }
        orders.restoreColumns();
        Metadata restored = inspect("После восстановления колонок");
        var result = orders.current();
        result.show(false);
        if (!secondRows.equals(result.collectAsList()) || !second.fields().equals(restored.fields())
                || restored.snapshotId() != second.snapshotId()) {
            throw new IllegalStateException("Итоговое состояние отличается от S2");
        }
        System.out.println("S2: совпали snapshot ID, имена и ID полей, все " + secondRows.size() + " строк.");
        orders.history();
    }

    private Metadata inspect(String operation) throws IOException {
        System.out.print(operation + "  ");
        Metadata metadata = Metadata.read(table);
        metadata.print();
        return metadata;
    }

    private void pause() throws IOException {
        if (input != null) {
            System.out.print("\nEnter — следующий этап ");
            System.out.flush();
            if (input.readLine() == null) {
                throw new IOException("Нет интерактивного ввода. Для запуска без пауз доступен --auto.");
            }
        }
    }
}
