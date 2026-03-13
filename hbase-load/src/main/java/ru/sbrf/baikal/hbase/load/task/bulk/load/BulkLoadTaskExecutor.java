package ru.sbrf.baikal.hbase.load.task.bulk.load;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.ConnectionFactory;
import org.apache.hadoop.hbase.client.RegionLocator;
import org.apache.hadoop.hbase.client.Table;
import org.apache.hadoop.hbase.io.ImmutableBytesWritable;
import org.apache.hadoop.hbase.mapreduce.HFileOutputFormat2;
import org.apache.hadoop.hbase.tool.BulkLoadHFiles;
import org.apache.hadoop.mapreduce.Job;
import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaPairRDD;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import ru.sbrf.baikal.hbase.load.api.TaskExecutor;
import ru.sbrf.baikal.hbase.load.common.ClockSupplier;
import ru.sbrf.baikal.hbase.load.execution.ExecutionContext;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;

@Slf4j
@RequiredArgsConstructor
public class BulkLoadTaskExecutor implements TaskExecutor<BulkLoadTask> {
    private final ClockSupplier clockSupplier;
    private final ExecutionContext executionContext;

    @Override
    public void execute(BulkLoadTask task) {
        TaskExecutor executor = new TaskExecutor(task);
        executor.execute();
    }

    @Override
    public Class<BulkLoadTask> getTaskClass() {
        return BulkLoadTask.class;
    }

    private class TaskExecutor {
        private static final String STAGE_DIR_PREFIX = "hfiles-generated-";

        private final BulkLoadTask task;
        private final TableName tableName;
        private final Configuration conf;

        private TaskExecutor(BulkLoadTask task) {
            this.task = task;
            this.tableName = TableName.valueOf(task.getHBaseTable());
            this.conf = HBaseConfiguration.create();
        }

        public void execute() {
            checkSparkConfig();
            Clock clock = clockSupplier.get();
            Instant start = clock.instant();
            Dataset<Row> df = readDataFromHive();
            JavaPairRDD<ImmutableBytesWritable, KeyValue> rdd = convertToKvFormat(df);
            generateAndLoadHFiles(rdd);
            Instant finish = clock.instant();
            Duration duration = Duration.between(start, finish);
            log.info("Execution of {} completed in {}", task, duration);
        }

        private void checkSparkConfig() {
            SparkConf sparkConf = executionContext.sparkContext().getConf();
            if (!"org.apache.spark.serializer.KryoSerializer".equals(sparkConf.get("spark.serializer"))) {
                throw new IllegalStateException("Error: property \"spark.serializer\" should be set to " +
                        "\"org.apache.spark.serializer.KryoSerializer\"");
            }
            String serializedClassesPropValue = sparkConf.get("spark.kryo.classesToRegister");
            List<String> serializedClasses = Arrays.stream(serializedClassesPropValue.split(","))
                    .filter(StringUtils::isNotBlank)
                    .collect(Collectors.toList());
            if (!serializedClasses.contains("org.apache.hadoop.hbase.io.ImmutableBytesWritable") ||
                    !serializedClasses.contains("org.apache.hadoop.hbase.KeyValue")) {
                throw new IllegalStateException("Error: property \"spark.kryo.classesToRegister\" should contain " +
                        "\"org.apache.hadoop.hbase.io.ImmutableBytesWritable\"," +
                        "\"org.apache.hadoop.hbase.KeyValue\"");
            }
        }

        @SuppressWarnings("resource")
        private Dataset<Row> readDataFromHive() {
            return executionContext.sparkSession()
                    .table(task.getHiveTable());
        }

        private JavaPairRDD<ImmutableBytesWritable, KeyValue> convertToKvFormat(Dataset<Row> data) {
            RowToKVRecordConverter converter = new RowToKVRecordConverter(task);
            return data.javaRDD()
                    .repartition(task.getPartitionsCount())
                    .mapToPair(converter)
                    .sortByKey();
        }

        private void generateAndLoadHFiles(JavaPairRDD<ImmutableBytesWritable, KeyValue> rdd) {
            Clock clock = clockSupplier.get();
            Instant timestamp = clock.instant();
            String suffix = STAGE_DIR_PREFIX + timestamp.toEpochMilli();
            URI stageUri = task.getHFilePath().resolve(suffix);
            generateHFiles(rdd, stageUri);
            loadHFiles(stageUri);
            deleteStage(stageUri);
        }

        private void generateHFiles(JavaPairRDD<ImmutableBytesWritable, KeyValue> rdd, URI uri) {
            try (Connection connection = ConnectionFactory.createConnection(conf);
                 Table table = connection.getTable(tableName);
                 RegionLocator regionLocator = connection.getRegionLocator(tableName)) {
                Job job = Job.getInstance(conf);
                HFileOutputFormat2.configureIncrementalLoad(job, table, regionLocator);
                Configuration jobConf = job.getConfiguration();
                rdd.saveAsNewAPIHadoopFile(uri.toString(),
                        ImmutableBytesWritable.class,
                        KeyValue.class,
                        HFileOutputFormat2.class,
                        jobConf);
            } catch (IOException e) {
                log.warn("Error: failed to generate HFiles for task {}", task, e);
                throw new UncheckedIOException(e);
            }
        }

        private void loadHFiles(URI uri) {
            BulkLoadHFiles bulkLoadHFiles = BulkLoadHFiles.create(conf);
            try {
                bulkLoadHFiles.bulkLoad(tableName, new Path(uri));
            } catch (IOException e) {
                log.warn("Error: failed to load HFiles for task {}", task, e);
                throw new UncheckedIOException(e);
            }
        }

        private void deleteStage(URI uri) {
            Configuration hadoopConf = new Configuration(conf);
            String disableCache = String.format("fs.%s.impl.disable.cache", uri.getScheme());
            hadoopConf.set(disableCache, "true");
            Path path = new Path(uri);
            try (FileSystem fs = path.getFileSystem(hadoopConf)) {
                if (fs.exists(path)) {
                    fs.delete(path, true);
                }
            } catch (IOException e) {
                log.warn("Error: could not delete stage for HFiles {}", path, e);
                throw new UncheckedIOException(e);
            }
        }
    }
}