package ru.sbrf.baikal.hbase.load.task.bulk.load;

import lombok.RequiredArgsConstructor;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.io.ImmutableBytesWritable;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.spark.api.java.function.PairFunction;
import org.apache.spark.sql.Row;
import scala.Tuple2;

@RequiredArgsConstructor
public class RowToKVRecordConverter implements PairFunction<Row, ImmutableBytesWritable, KeyValue> {
    private final BulkLoadTask task;

    @Override
    public Tuple2<ImmutableBytesWritable, KeyValue> call(Row row) {
        byte[] rowkey = Bytes.toBytes(row.<String>getAs("key"));
        ImmutableBytesWritable key = new ImmutableBytesWritable(rowkey);
        byte[] value = Bytes.toBytes(row.<String>getAs("value"));
        KeyValue kv = new KeyValue(rowkey,
                Bytes.toBytes(task.getHBaseColumnFamily()),
                Bytes.toBytes(task.getHBaseColumnName()),
                value);
        return new Tuple2<>(key, kv);
    }
}