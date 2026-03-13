package ru.sbrf.baikal.hbase.load.api;

import lombok.AccessLevel;
import lombok.Builder;
import lombok.RequiredArgsConstructor;
import lombok.Singular;
import org.jetbrains.annotations.NotNull;

import java.util.Collection;
import java.util.Iterator;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;

@Builder
@RequiredArgsConstructor(access = AccessLevel.PROTECTED)
public class ParallelTasks implements Task, Iterable<Task> {
    @Singular
    private final Collection<Task> tasks;

    @Override
    public @NotNull Iterator<Task> iterator() {
        return tasks.iterator();
    }

    public Stream<Task> stream() {
        return StreamSupport.stream(spliterator(), false);
    }

    public long size() {
        return tasks.size();
    }
}