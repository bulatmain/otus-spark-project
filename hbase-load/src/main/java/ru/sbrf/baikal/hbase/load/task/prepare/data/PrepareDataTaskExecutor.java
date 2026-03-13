package ru.sbrf.baikal.hbase.load.task.prepare.data;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.*;
import org.apache.spark.SparkContext;
import org.apache.spark.sql.AnalysisException;
import org.apache.spark.sql.SaveMode;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.catalyst.TableIdentifier;
import ru.sbrf.baikal.hbase.load.api.TaskExecutor;
import ru.sbrf.baikal.hbase.load.common.ClockSupplier;
import ru.sbrf.baikal.hbase.load.common.KeyValueColumnNames;
import ru.sbrf.baikal.hbase.load.execution.ExecutionContext;
import scala.Option;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;

@Slf4j
@RequiredArgsConstructor
public class PrepareDataTaskExecutor implements TaskExecutor<PrepareDataTask> {
    private final ClockSupplier clockSupplier;
    private final ExecutionContext executionContext;

    @Override
    public void execute(PrepareDataTask task) {
        TaskExecutor executor = new TaskExecutor(task, executionContext.sparkSession());
        Clock clock = clockSupplier.get();
        Instant start = clock.instant();
        executor.execute();
        Instant finish = clock.instant();
        Duration duration = Duration.between(start, finish);
        log.info("Copied parquets of {} to {} in {}",
                task.getSourceTable(),
                task.getTargetTable(),
                duration);
    }

    @Override
    public Class<PrepareDataTask> getTaskClass() {
        return PrepareDataTask.class;
    }

    @RequiredArgsConstructor
    private static class TaskExecutor {
        private final PrepareDataTask task;
        private final SparkSession sparkSession;

        public void execute() {
            try {
                List<Path> parquets = selectParquets();
                copyParquets(parquets);
            }  catch (UncheckedIOException e) {
                log.warn("Error: failed to copy data for test", e);
                throw e;
            } catch (IOException e) {
                log.warn("Error: failed to copy data for test", e);
                throw new UncheckedIOException(e);
            }
        }

        private List<Path> selectParquets() throws IOException {
            Path source = getTableLocation(task.getSourceTable());
            try (FileSystem fs = getUncachedFileSystem(source)) {
                log.info("Selecting parquet files (should end with \".parquet\")");
                return getPathStream(fs, source)
                        .filter(p -> {
                            boolean isParquet = p.getName().endsWith(".parquet");
                            if (!isParquet) {
                                log.warn("Skipping {}", p);
                            }
                            return isParquet;
                        })
                        .limit(task.getLimit())
                        .collect(Collectors.toList());
            }
        }

        private Stream<Path> getPathStream(FileSystem fs, Path source) throws IOException {
            RemoteIterator<LocatedFileStatus> iterator = fs.listFiles(source, true);
            PathIterator pathIterator = new PathIterator(iterator);
            Iterable<Path> iterable = () -> pathIterator;
            return StreamSupport.stream(iterable.spliterator(), false);
        }

        private Path getTableLocation(String tableName) {
            try {
                String[] parts = tableName.split("\\.");
                if (parts.length < 2) {
                    throw new IllegalStateException("Error: " + tableName + " is not in <database>.<table> format!");
                }
                String database = parts[0];
                String table = parts[1];
                TableIdentifier tableIdentifier = new TableIdentifier(table, Option.apply(database));
                URI locationURI = sparkSession
                        .sessionState()
                        .catalog()
                        .getTableMetadata(tableIdentifier)
                        .location();
                return new Path(locationURI);
            } catch (AnalysisException e) {
                log.warn("Error: there is no such table as {}", tableName, e);
                throw new IllegalStateException(e);
            }
        }

        private FileSystem getUncachedFileSystem(Path location) throws IOException {
            Configuration conf = Optional.of(sparkSession)
                    .map(SparkSession::sparkContext)
                    .map(SparkContext::hadoopConfiguration)
                    .map(Configuration::new)
                    .orElseGet(Configuration::new);
            String disableCache = String.format("fs.%s.impl.disable.cache", location.toUri().getScheme());
            conf.set(disableCache, "true");
            return location.getFileSystem(conf);
        }

        private void copyParquets(List<Path> files) {
            if (files.isEmpty()) {
                throw new IllegalStateException("Error: no parquets were selected for copying");
            }
            String[] parquets = files.stream()
                    .map(Path::toString)
                    .toArray(String[]::new);
            String targetLocation = task.getTargetLocation().toString();
            String targetTable = task.getTargetTable();
            List<String> logLimited = Arrays.stream(parquets)
                    .limit(10)
                    .collect(Collectors.toList());
            log.info("Copying {} parquets to table {} with location {}: \n{}\n...",
                    parquets.length,
                    targetTable,
                    targetLocation,
                    String.join("\n", logLimited));
            sparkSession
                    .read()
                    .parquet(parquets)
                    .coalesce(parquets.length)
                    .withColumnRenamed(task.getKeyColumn(), KeyValueColumnNames.KEY)
                    .withColumnRenamed(task.getValueColumn(), KeyValueColumnNames.VALUE)
                    .select(KeyValueColumnNames.KEY, KeyValueColumnNames.VALUE)
                    .sortWithinPartitions(KeyValueColumnNames.KEY, KeyValueColumnNames.VALUE)
                    .write()
                    .option("path", targetLocation)
                    .option("parquet.block.size", 256L * 1024L * 1024L)
                    .mode(SaveMode.Overwrite)
                    .saveAsTable(targetTable);
        }

        @RequiredArgsConstructor
        private static class PathIterator implements Iterator<Path> {
            private final RemoteIterator<LocatedFileStatus> it;

            @Override
            public boolean hasNext() {
                try {
                    return it.hasNext();
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            }

            @Override
            @SuppressWarnings("java:S2272")
            public Path next() {
                try {

                    return it.next().getPath();
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            }
        }
    }
}