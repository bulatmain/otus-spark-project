package ru.sbrf.baikal.hbase.load.config;

import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import ru.sbrf.baikal.hbase.load.api.OrderedPlan;
import ru.sbrf.baikal.hbase.load.api.Task;
import ru.sbrf.baikal.hbase.load.task.parallel.MultiTask;

import java.util.*;
import java.util.stream.Collectors;

@Slf4j
@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties(OrderProperties.class)
public class PlanConfiguration {

    @Bean
    public OrderedPlan orderedPlan(List<Task> tasks,
                                   OrderProperties orderProperties,
                                   Map<String, Class<? extends Task>> orderPropertyMap) {
        tasks.forEach(task -> log.info("Registered {} task", task.getClass()));
        List<Task> orderedTasks = orderProperties.getOrder()
                .stream()
                .map(alias -> mapAliasToTask(tasks, orderPropertyMap, alias))
                .collect(Collectors.toList());
        return OrderedPlan.builder()
                .tasks(orderedTasks)
                .build();
    }

    @Bean
    public Map<String, Class<? extends Task>> orderPropertyMap(List<PropToTaskMapConfigurator> configurators) {
        Map<String, Class<? extends Task>> map = new HashMap<>();
        for (PropToTaskMapConfigurator configurator : configurators) {
            map = configurator.configure(map);
        }
        map.forEach((alias, type) -> log.info("Registered {} alias for {} task type", alias, type));
        return map;
    }

    private static Task mapAliasToTask(List<Task> tasks,
                                       Map<String, Class<? extends Task>> orderPropertyMap,
                                       String alias) {
        List<String> aliasParts = Arrays.stream(alias.split("&&"))
                .filter(StringUtils::isNotBlank)
                .map(String::trim)
                .collect(Collectors.toList());
        int unknownAliasesCount = aliasParts.stream()
                .filter(a -> !orderPropertyMap.containsKey(a))
                .mapToInt(a -> {
                    log.warn("Error: unknown task alias in plan.order property list: {}", a);
                    return 1;
                })
                .reduce(Integer::sum)
                .orElse(0);
        if (0 < unknownAliasesCount) {
            throw new IllegalStateException("Error: unknown task aliases in plan.order property list: " + alias);
        }
        List<Class<? extends Task>> taskTypes = aliasParts.stream()
                .map(orderPropertyMap::get)
                .collect(Collectors.toList());
        if (taskTypes.size() == 1) {
            Class<? extends Task> type = taskTypes.get(0);
            return mapClassToTask(tasks, type);
        } else {
            List<Task> multiTaskTasks = taskTypes.stream()
                    .map(type -> mapClassToTask(tasks, type))
                    .collect(Collectors.toList());
            return new MultiTask(multiTaskTasks);
        }
    }

    private static Task mapClassToTask(List<Task> tasks, Class<? extends Task> type) {
        return tasks.stream()
                .filter(t -> type.equals(t.getClass()))
                .findFirst()
                .orElseThrow(() -> new IllegalStateException("Error: not found corresponding task for type " + type));
    }
}