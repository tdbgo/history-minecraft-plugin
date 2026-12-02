package kr.playcity.history;

import org.bstats.MetricsBase;
import org.bstats.bukkit.Metrics;
import org.bukkit.plugin.Plugin;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.lang.reflect.Proxy;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.ScheduledThreadPoolExecutor;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class HistoryMetricsTest {
    @TempDir Path plugins;

    @Test
    void unregisteredIdSkipsClientConstruction() {
        assertNull(HistoryPlugin.startMetrics(null, 0));
        assertNull(HistoryPlugin.startMetrics(null, -1));
    }

    @Test
    void registeredClientHonorsServerWideOptOut() throws Exception {
        Path config = Files.createDirectories(plugins.resolve("bStats")).resolve("config.yml");
        String optedOut = "enabled: false\nserverUuid: 'a3059afa-c290-477d-a1be-6490b90e0412'\n";
        Files.writeString(config, optedOut);
        Plugin plugin = (Plugin) Proxy.newProxyInstance(Plugin.class.getClassLoader(), new Class<?>[]{Plugin.class},
            (proxy, method, args) -> {
                if (method.getName().equals("getDataFolder")) {
                    return plugins.resolve("History").toFile();
                }
                throw new AssertionError("Unexpected Bukkit call: " + method.getName());
            });

        // The unit test classpath contains the original library. The distribution uses Shadow relocation.
        String previous = System.setProperty("bstats.relocatecheck", "false");
        try {
            Metrics metrics = HistoryPlugin.startMetrics(plugin, HistoryPlugin.BSTATS_PROJECT_ID);
            try {
                var base = Metrics.class.getDeclaredField("metricsBase");
                base.setAccessible(true);
                var scheduler = MetricsBase.class.getDeclaredField("scheduler");
                scheduler.setAccessible(true);
                var executor = (ScheduledThreadPoolExecutor) scheduler.get(base.get(metrics));
                assertTrue(executor.getQueue().isEmpty(), "An opted-out server must not schedule submissions");
                assertEquals(optedOut, Files.readString(config));
            } finally {
                metrics.shutdown();
            }
        } finally {
            if (previous == null) {
                System.clearProperty("bstats.relocatecheck");
            } else {
                System.setProperty("bstats.relocatecheck", previous);
            }
        }
    }
}
