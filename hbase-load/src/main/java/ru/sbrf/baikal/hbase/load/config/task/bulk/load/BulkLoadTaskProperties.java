package ru.sbrf.baikal.hbase.load.config.task.bulk.load;

import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;

@Data
@ConfigurationProperties("plan.tasks.bulk-load")
public class BulkLoadTaskProperties {
    private boolean enabled;
    private String hbaseTable;
    private String hbaseColumnFamily;
    private String hbaseColumnName;
    private String hiveTable;
    private String hiveKeyColumn;
    private String hiveValueColumn;
    private int limit;
    private int partitionsCount;
    private String hfilePath;
}
