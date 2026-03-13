package ru.sbrf.baikal.hbase.load.task.write.hbase.rows;

import java.io.Serializable;

public interface KVWriterProvider<T> extends Serializable {
    KVWriter<T> provide(String table, String columnFamily, String columnName);
}
