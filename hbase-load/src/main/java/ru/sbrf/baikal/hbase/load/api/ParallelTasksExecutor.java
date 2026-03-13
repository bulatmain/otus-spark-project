package ru.sbrf.baikal.hbase.load.api;

import com.google.common.util.concurrent.UncheckedExecutionException;
import lombok.AccessLevel;
import lombok.Builder;
import lombok.RequiredArgsConstructor;
import lombok.experimental.SuperBuilder;
import lombok.extern.slf4j.Slf4j;

import java.time.Duration;
import java.util.concurrent.*;

@Slf4j
@SuperBuilder
@RequiredArgsConstructor(access = AccessLevel.PROTECTED)
public abstract class ParallelTasksExecutor<T extends ParallelTasks> implements TaskExecutor<T> {
    private final ExecutorService executorService;
    private final ComposedTaskExecutor executor;
    @Builder.Default
    private final Duration timeout = Duration.ZERO; // NOSONAR

    @Override
    public void execute(ParallelTasks tasks) {
        if (tasks.size() <= 0) {
            log.warn("Provided no tasks for parallel execution, skipping");
            return;
        }
        CompletableFuture<Void> allOf = CompletableFuture.allOf(tasks.stream()
                .map(this::supplyTask)
                .toArray(CompletableFuture[]::new));
        if (Duration.ZERO.equals(timeout)) {
            allOf.join();
        } else {
            handleTimeout(tasks, allOf);
        }
    }

    private CompletableFuture<Void> supplyTask(Task task) {
        return CompletableFuture.runAsync(() -> {
            try {
                executor.execute(task);
            } catch (Exception e) {
                log.warn("Error: failed to execute task {}:", task, e);
                throw e;
            }
        }, executorService);
    }

    private void handleTimeout(ParallelTasks tasks, CompletableFuture<Void> allOf) {
        try {
            allOf.get(timeout.toMillis(), TimeUnit.MILLISECONDS);
        } catch (ExecutionException e) {
            throw new UncheckedExecutionException(e);
        } catch (InterruptedException e) {
            log.warn("Thread executing {} task interrupted", tasks);
            Thread.currentThread().interrupt();
            throw new UncheckedExecutionException(e);
        } catch (TimeoutException e) {
            log.warn("Timeout of {} task execution exceeded", tasks);
            throw new UncheckedExecutionException(e);
        }
    }
}