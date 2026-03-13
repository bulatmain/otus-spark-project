package ru.sbrf.baikal.hbase.load.config.task.read.hbase.rows;

import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;

@Data
@ConfigurationProperties("plan.tasks.read-hbase-rows")
public class ReadHBaseRowsTaskProperties {
    private boolean enabled;
    private String hbaseTable;
    private String hiveTable;
    private String hiveColumn;
    private Long limit;
    private Integer partitionsCount;
    private String statsPath;
}