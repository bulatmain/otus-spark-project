package ru.sbrf.baikal.hbase.load.config.task.prepare.data;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import ru.sbrf.baikal.hbase.load.common.ClockSupplier;
import ru.sbrf.baikal.hbase.load.config.PropToTaskMapConfigurator;
import ru.sbrf.baikal.hbase.load.execution.ExecutionContext;
import ru.sbrf.baikal.hbase.load.task.prepare.data.PrepareDataTask;
import ru.sbrf.baikal.hbase.load.task.prepare.data.PrepareDataTaskExecutor;

import java.net.URI;

@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties(PrepareDataProperties.class)
@ConditionalOnProperty(value = "plan.tasks.prepare-data.enabled", havingValue = "true")
public class PrepareDataTaskConfiguration {
    @Bean
    public PropToTaskMapConfigurator prepareDataTaskMapEntry() {
        return map -> {
            map.put("prepare-data", PrepareDataTask.class);
            return map;
        };
    }

    @Bean
    public PrepareDataTask prepareDataTask(PrepareDataProperties properties) {
        URI targetLocation = URI.create(properties.getTargetLocation());
        return PrepareDataTask.builder()
                .sourceTable(properties.getSourceTable())
                .keyColumn(properties.getKeyColumn())
                .valueColumn(properties.getValueColumn())
                .limit(properties.getLimit())
                .targetLocation(targetLocation)
                .targetTable(properties.getTargetTable())
                .build();
    }

    @Bean
    public PrepareDataTaskExecutor prepareDataTaskExecutor(ClockSupplier clockSupplier,
                                                           ExecutionContext executionContext) {
        return new PrepareDataTaskExecutor(clockSupplier, executionContext);
    }
}
