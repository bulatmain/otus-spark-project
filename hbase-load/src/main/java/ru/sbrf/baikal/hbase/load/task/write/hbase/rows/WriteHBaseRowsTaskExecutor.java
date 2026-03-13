package ru.sbrf.baikal.hbase.load.task.write.hbase.rows;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import ru.sbrf.baikal.hbase.load.api.TaskExecutor;
import ru.sbrf.baikal.hbase.load.common.ClockSupplier;
import ru.sbrf.baikal.hbase.load.execution.ExecutionContext;
import ru.sbrf.baikal.hbase.load.task.RequestMeta;

import java.net.URI;
import java.time.Clock;
import java.time.Instant;

@Slf4j
@RequiredArgsConstructor
public class WriteHBaseRowsTaskExecutor implements TaskExecutor<WriteHBaseRowsTask> {
    private final ClockSupplier clockSupplier;
    private final ExecutionContext executionContext;
    private final KVWriterProvider<RequestMeta> writerProvider;

    @Override
    public void execute(WriteHBaseRowsTask task) {
        TaskExecutor executor = new TaskExecutor(task);
        executor.execute();
        log.info("Task for writing to {} hbase table completed", task.getHBaseTable());
    }

    @Override
    public Class<WriteHBaseRowsTask> getTaskClass() {
        return WriteHBaseRowsTask.class;
    }

    @RequiredArgsConstructor
    private class TaskExecutor {
        private static final String STATS_DIR_PREFIX = "write-stats-";

        private final WriteHBaseRowsTask task;

        public void execute() {
            Dataset<Row> df = readDataFromHive();
            Dataset<RequestMeta> requestMeta = writeData(df);
            saveStats(requestMeta);
        }

        @SuppressWarnings("resource")
        private Dataset<Row> readDataFromHive() {
            return executionContext.sparkSession()
                    .table(task.getHiveTable());
        }

        private Dataset<RequestMeta> writeData(Dataset<Row> df) {
            KVWriter<RequestMeta> writer = writerProvider.provide(task.getHBaseTable(),
                    task.getHBaseColumnFamily(),
                    task.getHBaseColumnName());
            return df
                    .repartition(task.getPartitionsCount())
                    .mapPartitions(writer, Encoders.bean(RequestMeta.class));
        }

        private void saveStats(Dataset<RequestMeta> df) {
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
