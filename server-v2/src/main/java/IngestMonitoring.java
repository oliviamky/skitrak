import com.sun.management.OperatingSystemMXBean;

import javax.management.JMException;
import javax.management.MBeanServer;
import javax.management.ObjectName;
import javax.servlet.ServletContextEvent;
import javax.servlet.ServletContextListener;
import javax.servlet.annotation.WebListener;
import java.io.IOException;
import java.lang.management.GarbageCollectorMXBean;
import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.logging.Logger;

@WebListener
public class IngestMonitoring implements ServletContextListener {
    private static final Logger LOG = Logger.getLogger(IngestMonitoring.class.getName());
    private ScheduledExecutorService sampler;

    @Override
    public void contextInitialized(ServletContextEvent event) {
        sampler = Executors.newSingleThreadScheduledExecutor(task -> {
            Thread thread = new Thread(task, "ingest-monitoring");
            thread.setDaemon(true);
            return thread;
        });
        sampler.scheduleWithFixedDelay(IngestMonitoring::sample, 0, 5, TimeUnit.SECONDS);
    }

    @Override
    public void contextDestroyed(ServletContextEvent event) {
        if (sampler != null) sampler.shutdownNow();
    }

    private static void sample() {
        Runtime vm = Runtime.getRuntime();
        long committedBytes = vm.totalMemory();
        long gcCount = ManagementFactory.getGarbageCollectorMXBeans().stream()
                .mapToLong(GarbageCollectorMXBean::getCollectionCount).filter(count -> count >= 0).reduce(Long::sum).orElse(-1);
        long gcTimeMs = ManagementFactory.getGarbageCollectorMXBeans().stream()
                .mapToLong(GarbageCollectorMXBean::getCollectionTime).filter(time -> time >= 0).reduce(Long::sum).orElse(-1);
        long cpuNanos = ManagementFactory.getPlatformMXBean(OperatingSystemMXBean.class).getProcessCpuTime();
        LOG.info("INGEST_RESOURCES ts=" + System.currentTimeMillis() + " processCpuNanos=" + cpuNanos
                + " rssBytes=" + rssBytes() + " heapUsedBytes=" + (committedBytes - vm.freeMemory())
                + " heapCommittedBytes=" + committedBytes + " heapMaxBytes=" + vm.maxMemory()
                + " gcCount=" + gcCount + " gcTimeMs=" + gcTimeMs
                + " tomcatBusyThreads=" + connectorTotal("currentThreadsBusy")
                + " tomcatActiveConnections=" + connectorTotal("connectionCount"));
    }

    private static long connectorTotal(String attribute) {
        MBeanServer mbeans = ManagementFactory.getPlatformMBeanServer();
        long total = 0;
        boolean found = false;
        try {
            for (ObjectName pool : mbeans.queryNames(new ObjectName("*:type=ThreadPool,*"), null)) {
                String name = pool.getKeyProperty("name");
                if (name == null || !name.replace("\"", "").startsWith("http")) continue;
                Object value = mbeans.getAttribute(pool, attribute);
                if (!(value instanceof Number) || ((Number) value).longValue() < 0) return -1;
                total += ((Number) value).longValue();
                found = true;
            }
        } catch (JMException e) {
            return -1;
        }
        return found ? total : -1;
    }

    private static long rssBytes() {
        try (var lines = Files.lines(Path.of("/proc/self/status"))) {
            return lines.filter(line -> line.startsWith("VmRSS:"))
                    .mapToLong(line -> Long.parseLong(line.split("\\s+")[1]) * 1024).findFirst().orElse(-1);
        } catch (IOException | NumberFormatException e) {
            return -1;
        }
    }
}
