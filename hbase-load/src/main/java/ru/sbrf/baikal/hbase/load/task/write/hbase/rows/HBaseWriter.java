package ru.sbrf.baikal.hbase.load.task.write.hbase.rows;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.*;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.spark.sql.Row;
import ru.sbrf.baikal.hbase.load.common.ClockSupplier;
import ru.sbrf.baikal.hbase.load.common.KeyValueColumnNames;
import ru.sbrf.baikal.hbase.load.task.RequestMeta;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Iterator;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.StreamSupport;

@Slf4j
@RequiredArgsConstructor
public class HBaseWriter implements KVWriter<RequestMeta> {
    private final ClockSupplier clockSupplier;
    private final String tableName;
    private final String columnFamily;
    private final String columnName;

    @Override
    public Iterator<RequestMeta> call(Iterator<Row> kv) throws Exception {
        Iterable<Row> keys = () -> kv;
        Clock clock = clockSupplier.get();
        Configuration conf = HBaseConfiguration.create();
        try (Connection connection = ConnectionFactory.createConnection(conf);
             Table table = connection.getTable(TableName.valueOf(tableName))) {
            List<RequestMeta> requests = StreamSupport.stream(keys.spliterator(), false)
                    .map(row -> request(clock, table, row))
                    .collect(Collectors.toList());
            return requests.iterator();
        }
    }

    private RequestMeta request(Clock clock, Table table, Row row) {
        Instant start = clock.instant();
        String key = row.getAs(KeyValueColumnNames.KEY);
        String value = row.getAs(KeyValueColumnNames.VALUE);
        byte[] keyBytes = Bytes.toBytes(key);
        byte[] valueBytes = Bytes.toBytes(value);
        Integer recordSize = keyBytes.length + valueBytes.length;
        RequestMeta.RequestMetaBuilder builder = RequestMeta.builder()
                .table(tableName)
                .key(key)
                .recordSize(recordSize)
                .timestamp(start);
        try {
            Put put = new Put(keyBytes);
            put.addColumn(Bytes.toBytes(columnFamily),
                    Bytes.toBytes(columnName),
                    valueBytes);
            table.put(put);
            Instant finish = clock.instant();
            Long requestDurationMs = Duration.between(start, finish).toMillis();
            return builder
                    .success(true)
                    .requestDurationMs(requestDurationMs)
                    .build();

        } catch (Exception e) {
            log.warn("Failed to write row for {} key:", key, e);
            return builder
                    .success(false)
                    .build();
        }
    }
}