package ru.sbrf.baikal.hbase.load.api;

import lombok.AccessLevel;
import lombok.NoArgsConstructor;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

import java.util.List;

/**
 * Executes plans in appropriate order.
 * If multiple executors were specified for a particular task class -
 *      last one would be used for execution.
 * Use {@code OrderedPlanExecutor.Builder} for instance construction.
 */
@Slf4j
@RequiredArgsConstructor(access = AccessLevel.PRIVATE)
public class OrderedPlanExecutor {
    private final ComposedTaskExecutor executor;

    public static OrderedPlanExecutor withComposedTaskExecutor(ComposedTaskExecutor executor) {
        return new OrderedPlanExecutor(executor);
    }

    /**
     * Executes the given plan in appropriate order.
     * @throws IllegalArgumentException if given plan has illegal tasks.
     * @throws IllegalStateException if execution of some task failed with exception
     */
    public void execute(OrderedPlan plan) {
        if (!canExecute(plan)) {
            log.warn("There is illegal scenarios in {}, there will be no execution", plan);
            throw new IllegalArgumentException("Can not execute plan");
        }
        for (Task task : plan) {
            try {
                executor.execute(task);
            } catch (Exception e) {
                log.warn("Error! Exception occurred while task {} execution", task, e);
                throw new IllegalStateException("Failed plan execution", e);
            }
        }
    }

    public boolean canExecute(OrderedPlan plan) {
        boolean hasIllegalScenarios = false;
        for (Task task : plan) {
            if (!executor.canExecute(task)) {
                log.warn("Can not execute task {}", task);
                hasIllegalScenarios = true;
            }
        }
        return !hasIllegalScenarios;
    }

    public static Builder builder() {
        return new Builder();
    }

    @NoArgsConstructor(access = AccessLevel.PRIVATE)
    public static class Builder {
        private final ComposedTaskExecutor.Builder composedScenarioExecutorBuilder = ComposedTaskExecutor.builder();

        public Builder executors(List<TaskExecutor<? extends Task>> executors) {
            composedScenarioExecutorBuilder.executors(executors);
            return this;
        }

        public Builder executor(TaskExecutor<? extends Task> executor) {
            composedScenarioExecutorBuilder.executor(executor);
            return this;
        }

        /**
         * Builds {@code OrderedPlanExecutor} with given executors.
         * If multiple executors were specified for a particular task class -
         *      last one would be used for execution.
         * @return {@code OrderedPlanExecutor} instance.
         */
        public OrderedPlanExecutor build() {
            ComposedTaskExecutor composedScenarioExecutor = composedScenarioExecutorBuilder.build();
            return new OrderedPlanExecutor(composedScenarioExecutor);
        }
    }
}