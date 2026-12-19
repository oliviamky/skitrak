package util;

import com.sun.management.OperatingSystemMXBean;

import java.io.IOException;
import java.lang.management.GarbageCollectorMXBean;
import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.Path;

/** Cumulative JVM counters for the existing periodic samples. */
public final class JvmResources {
    private JvmResources() { }

    public static String counters() {
        return " processCpuNanos=" + ManagementFactory.getPlatformMXBean(OperatingSystemMXBean.class)
                .getProcessCpuTime()
                + " gcCount=" + ManagementFactory.getGarbageCollectorMXBeans().stream()
                .mapToLong(GarbageCollectorMXBean::getCollectionCount).filter(count -> count >= 0).reduce(Long::sum).orElse(-1)
                + " gcTimeMs=" + ManagementFactory.getGarbageCollectorMXBeans().stream()
                .mapToLong(GarbageCollectorMXBean::getCollectionTime).filter(time -> time >= 0).reduce(Long::sum).orElse(-1);
    }

    public static long rssBytes() {
        try (var lines = Files.lines(Path.of("/proc/self/status"))) {
            return lines.filter(line -> line.startsWith("VmRSS:"))
                    .mapToLong(line -> Long.parseLong(line.split("\\s+")[1]) * 1024).findFirst().orElse(-1);
        } catch (IOException | NumberFormatException e) {
            return -1;
        }
    }
}
