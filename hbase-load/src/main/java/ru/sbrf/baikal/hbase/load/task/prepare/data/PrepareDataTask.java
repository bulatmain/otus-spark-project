package ru.sbrf.baikal.hbase.load.task.prepare.data;

import lombok.*;
import ru.sbrf.baikal.hbase.load.api.Task;

import java.net.URI;

@Getter
@Builder
@RequiredArgsConstructor(access = AccessLevel.PRIVATE)
public class PrepareDataTask implements Task {
    @NonNull
    private final String sourceTable;
    @NonNull
    private final String keyColumn;
    @NonNull
    private final String valueColumn;
    private final int limit;
    @NonNull
    private final URI targetLocation;
    @NonNull
    private final String targetTable;

    public static class PrepareDataTaskBuilder {
        public PrepareDataTask.PrepareDataTaskBuilder limit(int limit) {
            if (limit < 1) {
                throw new IllegalArgumentException("Error: limit should be a natural number");
            }
            this.limit = limit;
            return this;
        }
    }
}
