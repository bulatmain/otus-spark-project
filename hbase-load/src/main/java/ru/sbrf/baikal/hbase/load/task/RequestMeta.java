package ru.sbrf.baikal.hbase.load.task;

import lombok.Builder;
import lombok.Getter;
import lombok.RequiredArgsConstructor;

import java.time.Instant;

@Getter
@Builder
@RequiredArgsConstructor
public class RequestMeta {
    private final String table;
    private final String key;
    private final Boolean success;
    private final Instant timestamp;
    private final Long requestDurationMs;
    private final Integer recordSize;
}