package ru.sbrf.baikal.hbase.load.api;

import lombok.AccessLevel;
import lombok.NoArgsConstructor;
import lombok.RequiredArgsConstructor;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * Can execute multiple types of tasks using specified executors.
 * If multiple executors were specified for a particular tasks -
 *      the last one would be used for execution.
 * Use {@code ComposedTaskExecutor.Builder} class for instance construction.
 */
@RequiredArgsConstructor(access = AccessLevel.PRIVATE)
public class ComposedTaskExecutor implements TaskExecutor<Task> {
    private final Map<Class<? extends Task>, TaskExecutor<? extends Task>> executors;

    /**
     * For given task calls executor corresponding to it's class.
     * If no such executor found - throws {@code IllegalArgumentException}.
     * @param task Load test task.
     * @throws IllegalArgumentException if it has no corresponding executor.
     */
    @Override
    @SuppressWarnings("unchecked")
    public void execute(Task task) {
        Class<? extends Task> clazz = task.getClass();
        if (executors.containsKey(clazz)) {
            TaskExecutor<? extends Task> executor = executors.get(clazz);
            executor.getClass()
                    .cast(executor)
                    .execute(clazz.cast(task));
        } else {
            throw new IllegalArgumentException("No executor for task of " + clazz.getName() + " class");
        }
    }

    @Override
    public Class<Task> getTaskClass() {
        return Task.class;
    }

    public <T extends Task> boolean canExecute(T scenario) {
        return executors.containsKey(scenario.getClass());
    }

    public static Builder builder() {
        return new Builder();
    }

    @NoArgsConstructor(access = AccessLevel.PRIVATE)
    public static class Builder {
        private final List<TaskExecutor<? extends Task>> executors = new ArrayList<>();

        public Builder executors(List<TaskExecutor<? extends Task>> executors) {
            this.executors.addAll(executors);
            return this;
        }

        public Builder executor(TaskExecutor<? extends Task> executor) {
            this.executors.add(executor);
            return this;
        }

        /**
         * Builds {@code ComposedTaskExecutor} with given executors.
         * If multiple executors were specified for a particular task class -
         *      last one would be used for execution.
         * @return {@code ComposedTaskExecutor} instance.
         */
        public ComposedTaskExecutor build() {
            Map<Class<? extends Task>, TaskExecutor<? extends Task>> map = executors.stream()
                    .collect(Collectors.toMap(TaskExecutor::getTaskClass,
                            Function.identity(),
                            (a, b) -> b));
            return new ComposedTaskExecutor(map);
        }
    }
}