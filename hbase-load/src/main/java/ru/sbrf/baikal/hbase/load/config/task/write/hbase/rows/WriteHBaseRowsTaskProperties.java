package ru.sbrf.baikal.hbase.load.config.task.write.hbase.rows;

import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;

@Data
@ConfigurationProperties("plan.tasks.write-hbase-rows")
public class WriteHBaseRowsTaskProperties {
    private boolean enabled;
    private String hbaseTable;
    private String hbaseColumnFamily;
    private String hbaseColumnName;
    private String hiveTable;
    private String hiveKeyColumn;
    private String hiveValueColumn;
    private int limit;
    private int partitionsCount;
    private String statsPath;
}
