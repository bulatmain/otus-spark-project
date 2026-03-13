package ru.sbrf.baikal.hbase.load.task.read.hbase.rows;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.*;
import org.apache.hadoop.hbase.util.Bytes;
import ru.sbrf.baikal.hbase.load.common.ClockSupplier;
import ru.sbrf.baikal.hbase.load.task.RequestMeta;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.StreamSupport;

@Slf4j
@RequiredArgsConstructor
public class HBaseReader implements KVReader<RequestMeta> {
    private final ClockSupplier clockSupplier;
    private final String tableName;

    @Override
    public Iterator<RequestMeta> call(Iterator<String> keysIterator) throws Exception {
        Iterable<String> keys = () -> keysIterator;
        Clock clock = clockSupplier.get();
        Configuration conf = HBaseConfiguration.create();
        try (Connection connection = ConnectionFactory.createConnection(conf);
             Table table = connection.getTable(TableName.valueOf(tableName))) {
            List<RequestMeta> requests = StreamSupport.stream(keys.spliterator(), false)
                    .map(key -> request(clock, table, key))
                    .collect(Collectors.toList());
            return requests.iterator();
        }
    }

    @SuppressWarnings("unused")
    private RequestMeta request(Clock clock, Table table, String key) {
        Instant start = clock.instant();
        RequestMeta.RequestMetaBuilder builder = RequestMeta.builder()
                .table(tableName)
                .key(key)
                .timestamp(start);
        try {
            Get get = new Get(Bytes.toBytes(key));
            Result result = table.get(get);
            Instant finish = clock.instant();
            Integer totalSize = Arrays.stream(result.rawCells())
                    .mapToInt(cell -> cell.getRowLength() + cell.getValueLength())
                    .sum();
            Long requestDurationMs = Duration.between(start, finish).toMillis();
            return builder
                    .success(true)
                    .requestDurationMs(requestDurationMs)
                    .recordSize(totalSize)
                    .build();
        } catch (Exception e) {
            log.warn("Failed to fetch row for {} key:", key, e);
            return builder
                    .success(false)
                    .build();
        }
    }

}