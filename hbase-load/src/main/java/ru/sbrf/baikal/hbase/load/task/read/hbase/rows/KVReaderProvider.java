package ru.sbrf.baikal.hbase.load.task.read.hbase.rows;

import java.io.Serializable;

public interface KVReaderProvider<T> extends Serializable {
    KVReader<T> provide(String table);
}