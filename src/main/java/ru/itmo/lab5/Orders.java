package ru.itmo.lab5;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

import java.util.List;

final class Orders {
    private final SparkSession spark;

    Orders(SparkSession spark) {
        this.spark = spark;
    }

    void create() {
        spark.sql("CREATE NAMESPACE lake.lab");
        spark.sql("""
                CREATE TABLE lake.lab.orders (
                    id INT, product STRING, order_date DATE, amount DOUBLE
                ) USING iceberg
                PARTITIONED BY (order_date)
                TBLPROPERTIES (
                    'format-version' = '2',
                    'write.format.default' = 'parquet',
                    'write.delete.mode' = 'copy-on-write',
                    'write.distribution-mode' = 'hash',
                    'write.metadata.metrics.default' = 'full'
                )
                """);
    }

    void insertInitial() {
        spark.sql("""
                INSERT INTO lake.lab.orders VALUES
                    (1, 'Laptop',     DATE '2026-01-10', 1500.0D),
                    (2, 'Mouse',      DATE '2026-01-10',   25.0D),
                    (3, 'Keyboard',   DATE '2026-01-10',   90.0D),
                    (4, 'Monitor',    DATE '2026-01-11',  450.0D),
                    (5, 'Headphones', DATE '2026-01-11',  120.0D),
                    (6, 'Webcam',     DATE '2026-01-11',   75.0D)
                """);
    }

    void append() {
        spark.sql("""
                INSERT INTO lake.lab.orders VALUES
                    (7, 'Dock',    DATE '2026-01-12', 110.0D),
                    (8, 'Charger', DATE '2026-01-12',  45.0D),
                    (9, 'Cable',   DATE '2026-01-12',  15.0D)
                """);
    }

    void addStatus() {
        spark.sql("ALTER TABLE lake.lab.orders ADD COLUMN status STRING");
    }

    void renameProduct() {
        spark.sql("ALTER TABLE lake.lab.orders RENAME COLUMN product TO product_name");
    }

    void deleteMouse() {
        spark.sql("DELETE FROM lake.lab.orders WHERE id = 2");
    }

    Dataset<Row> current() {
        return spark.sql("SELECT * FROM lake.lab.orders ORDER BY id");
    }

    Dataset<Row> at(long snapshot) {
        String query = "SELECT * FROM lake.lab.orders VERSION AS OF " + snapshot + " ORDER BY id";
        System.out.println(query);
        return spark.sql(query);
    }

    void history() {
        spark.sql("""
                SELECT made_current_at, snapshot_id, parent_id, is_current_ancestor
                FROM lake.lab.orders.history ORDER BY made_current_at
                """).show(false);
    }

    void snapshotDetails() {
        spark.sql("""
                SELECT committed_at, snapshot_id, operation, summary['total-records'] AS rows_total
                FROM lake.lab.orders.snapshots ORDER BY committed_at
                """).show(false);
        spark.sql("""
                SELECT substring_index(file, '/', -1) AS metadata, latest_snapshot_id, latest_schema_id
                FROM lake.lab.orders.metadata_log_entries ORDER BY timestamp
                """).show(false);
    }

    void rollback(long snapshot) {
        String call = "CALL lake.system.rollback_to_snapshot('lab.orders', " + snapshot + ")";
        System.out.println(call);
        spark.sql(call).show(false);
    }

    // Откат указателя на снимок и возврат структуры колонок — отдельные операции.
    void restoreColumns() {
        List<String> columns = List.of(current().columns());
        if (columns.contains("product_name")) {
            String rename = "ALTER TABLE lake.lab.orders RENAME COLUMN product_name TO product";
            System.out.println(rename);
            spark.sql(rename);
        }
        if (columns.contains("status")) {
            String drop = "ALTER TABLE lake.lab.orders DROP COLUMN status";
            System.out.println(drop);
            spark.sql(drop);
        }
    }
}
