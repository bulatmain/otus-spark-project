package ru.sbrf.baikal.hbase.load.config.task.prepare.data;

import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;

@Data
@ConfigurationProperties("plan.tasks.prepare-data")
public class PrepareDataProperties {
    private String sourceTable;
    private String keyColumn;
    private String valueColumn;
    private int limit;
    private String targetLocation;
    private String targetTable;
}
