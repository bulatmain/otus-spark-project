package ru.sbrf.baikal.hbase.load.task.read.hbase.rows;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.spark.sql.*;
import ru.sbrf.baikal.hbase.load.api.TaskExecutor;
import ru.sbrf.baikal.hbase.load.common.ClockSupplier;
import ru.sbrf.baikal.hbase.load.common.KeyValueColumnNames;
import ru.sbrf.baikal.hbase.load.execution.ExecutionContext;
import ru.sbrf.baikal.hbase.load.task.RequestMeta;

import java.net.URI;
import java.time.Clock;
import java.time.Instant;

import static org.apache.spark.sql.functions.*;

@Slf4j
@RequiredArgsConstructor
public class ReadHBaseRowsTaskExecutor implements TaskExecutor<ReadHBaseRowsTask> {
    private final ClockSupplier clockSupplier;
    private final ExecutionContext executionContext;
    private final KVReaderProvider<RequestMeta> readerProvider;

    @Override
    public void execute(ReadHBaseRowsTask task) {
        TaskExecutor executor = new TaskExecutor(task);
        executor.calcStats();
        log.info("Task for reading {} hbase table completed", task.getHBaseTable());
    }

    @Override
    public Class<ReadHBaseRowsTask> getTaskClass() {
        return ReadHBaseRowsTask.class;
    }

    @RequiredArgsConstructor
    private class TaskExecutor {
        private static final String STATS_DIR_PREFIX = "read-stats-";

        private final ReadHBaseRowsTask task;

        public void calcStats() {
            Dataset<String> keys = fetchKeysAndShuffle();
            Dataset<RequestMeta> requestMeta = readData(keys);
            mayBeSaveStats(requestMeta);
        }

        @SuppressWarnings("resource")
        private Dataset<String> fetchKeysAndShuffle() {
            String randomSortKey = "random_sort_key";
            return executionContext.sparkSession()
                    .table(task.getHiveTable())
                    .repartition(task.getPartitionsCount())
                    .withColumn(randomSortKey, rand())
                    .sortWithinPartitions(randomSortKey)
                    .select(KeyValueColumnNames.KEY)
                    .as(Encoders.STRING());
        }

        private Dataset<RequestMeta> readData(Dataset<String> keys) {
            String tableName = task.getHBaseTable();
            KVReader<RequestMeta> reader = readerProvider.provide(tableName);
            return keys
                    .mapPartitions(reader, Encoders.bean(RequestMeta.class));
        }

        private void mayBeSaveStats(Dataset<RequestMeta> df) {
            try {
                Clock clock = clockSupplier.get();
                Instant timestamp = clock.instant();
                String suffix = STATS_DIR_PREFIX + timestamp.toEpochMilli();
                URI statsPath = task.getStatsPath().resolve(suffix);
                df.write()
                        .mode("overwrite")
                        .option("header", "true")
                        .csv(statsPath.toString());
            } catch (Exception e) {
                log.warn("Error: failed to save statistics for reading {} task at {}:",
                        task.getHBaseTable(),
                        task.getStatsPath(),
                        e);
            }
        }
    }
}