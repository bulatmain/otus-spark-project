package ru.sbrf.baikal.hbase.load.api;

import lombok.*;

import java.util.Iterator;
import java.util.List;

/**
 * Plan of tasks execution.
 * Assumes sequential execution.
 */
@Builder
@RequiredArgsConstructor(access = AccessLevel.PRIVATE)
public class OrderedPlan implements Iterable<Task> {
    @Singular
    private final List<Task> tasks;

    @NonNull
    @Override
    public Iterator<Task> iterator() {
        return tasks.iterator();
    }

    public Integer size() {
        return tasks.size();
    }
}