package ru.sbrf.baikal.hbase.load.config.task.bulk.load;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import ru.sbrf.baikal.hbase.load.common.ClockSupplier;
import ru.sbrf.baikal.hbase.load.config.PropToTaskMapConfigurator;
import ru.sbrf.baikal.hbase.load.execution.ExecutionContext;
import ru.sbrf.baikal.hbase.load.task.bulk.load.BulkLoadTask;
import ru.sbrf.baikal.hbase.load.task.bulk.load.BulkLoadTaskExecutor;

import java.net.URI;

@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties(BulkLoadTaskProperties.class)
@ConditionalOnProperty(value = "plan.tasks.bulk-load.enabled", havingValue = "true")
public class BulkLoadTaskConfiguration {
    @Bean
    public PropToTaskMapConfigurator bulkLoadTaskMapEntry() {
        return map -> {
            map.put("bulk-load", BulkLoadTask.class);
            return map;
        };
    }

    @Bean
    public BulkLoadTask bulkLoadTask(BulkLoadTaskProperties properties) {
        URI hFilePath = URI.create(properties.getHfilePath());
        return BulkLoadTask.builder()
                .hBaseTable(properties.getHbaseTable())
                .hBaseColumnFamily(properties.getHbaseColumnFamily())
                .hBaseColumnName(properties.getHbaseColumnName())
                .hiveTable(properties.getHiveTable())
                .partitionsCount(properties.getPartitionsCount())
                .hFilePath(hFilePath)
                .build();
    }

    @Bean
    public BulkLoadTaskExecutor bulkLoadTaskExecutor(ExecutionContext executionContext,
                                                     ClockSupplier clockSupplier) {
        return new BulkLoadTaskExecutor(clockSupplier, executionContext);
    }
}