package ru.sbrf.baikal.hbase.load.config;

import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.concurrent.CustomizableThreadFactory;
import ru.sbrf.baikal.hbase.load.api.*;
import ru.sbrf.baikal.hbase.load.task.parallel.MultiTaskExecutor;

import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadFactory;

@Slf4j
@Configuration(proxyBeanMethods = false)
public class PlanExecutorConfiguration {
    @Bean
    public OrderedPlanExecutor orderedPlanExecutor(ComposedTaskExecutor executor) {
        return OrderedPlanExecutor.withComposedTaskExecutor(executor);
    }

    @Bean
    public ComposedTaskExecutor composedTaskExecutor(List<TaskExecutor<? extends Task>> executors,
                                                     @Qualifier("orderedPlanExecutorService") ExecutorService executorService) {
        if (executors.isEmpty()) {
            log.warn("No executors were provided!");
        }
        ComposedTaskExecutor.Builder builder = ComposedTaskExecutor.builder()
                .executors(executors);
        MultiTaskExecutor multiTaskExecutor = MultiTaskExecutor.builder()
                .executorService(executorService)
                .executor(builder.build())
                .build();
        return builder
                .executor(multiTaskExecutor)
                .build();
    }

    @Bean(name = "orderedPlanExecutorService")
    public ExecutorService executorService() {
        ThreadFactory threadFactory = new CustomizableThreadFactory("ordered-plan-execution-");
        return Executors.newCachedThreadPool(threadFactory);
    }
}