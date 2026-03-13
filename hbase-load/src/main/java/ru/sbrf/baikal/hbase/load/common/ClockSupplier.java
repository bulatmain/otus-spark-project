package ru.sbrf.baikal.hbase.load.common;

import java.io.Serializable;
import java.time.Clock;
import java.util.function.Supplier;

public interface ClockSupplier extends Supplier<Clock>, Serializable {
}
