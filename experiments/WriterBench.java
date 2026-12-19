import com.mongodb.client.*;
import com.mongodb.WriteConcern;
import model.QueueMessage;
import org.bson.Document;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;

/** Experiment: local MongoBatchWriter benchmark. args: mongoUri total indexMode(2|1) [dupReplay]
 *  Run with -Dskitrak.writeMode=upsert|insert. Default package so it can reach the package-private writer. */
public class WriterBench {
    static long mongodCpuTicks(long pid) throws Exception {
        String[] f = Files.readString(Path.of("/proc/" + pid + "/stat")).split("\\)")[1].trim().split(" ");
        return Long.parseLong(f[11]) + Long.parseLong(f[12]); // utime+stime
    }
    static QueueMessage msg(UUID id, int i, int vertical) {
        QueueMessage m = new QueueMessage(id.toString(), String.valueOf(1 + i % 10), "1",
                String.valueOf(1 + (int) ((i * 7919L) % 100000)), String.valueOf(1 + i % 40), vertical, i % 360 + 1,
                "2026-01-01T00:00:00Z", "ec1");
        return m;
    }
    public static void main(String[] a) throws Exception {
        String uri = a[0]; int total = Integer.parseInt(a[1]); int idxMode = Integer.parseInt(a[2]);
        long pid = Long.parseLong(a[3]); boolean dup = a.length > 4;
        try (MongoClient c = MongoClients.create(uri + "/?maxPoolSize=20")) {
            MongoDatabase db = c.getDatabase("bench"); db.drop();
            db.createCollection("swipes");
            MongoCollection<Document> col = db.getCollection("swipes").withWriteConcern(WriteConcern.JOURNALED);
            col.createIndex(new Document("skierID", 1), new com.mongodb.client.model.IndexOptions().name("idx_skier"));
            if (idxMode == 2) col.createIndex(new Document("timestamp", 1).append("skierID", 1),
                    new com.mongodb.client.model.IndexOptions().name("idx_timestamp_skier"));
            MongoBatchWriter w = new MongoBatchWriter(col, 1000, 500, 50000, 4);
            UUID[] ids = new UUID[total]; for (int i = 0; i < total; i++) ids[i] = UUID.randomUUID();
            Semaphore sem = new Semaphore(40000); long peakQ = 0;
            long cpu0 = mongodCpuTicks(pid), t0 = System.nanoTime();
            for (int i = 0; i < total; i++) {
                sem.acquire();
                w.submit(msg(ids[i], i, 10), new Date()).whenComplete((v, e) -> { sem.release(); if (e != null) System.out.println("ERR " + e); });
            }
            sem.acquire(40000);
            double s = (System.nanoTime() - t0) / 1e9; double cpu = (mongodCpuTicks(pid) - cpu0) / 100.0;
            System.out.printf("mode=%s idx=%d total=%d wall=%.1fs throughput=%.0f/s mongodCPU=%.1fs (avg %.0f%% of a core, %.2f cpu-ms/event)%n",
                    System.getProperty("skitrak.writeMode", "upsert"), idxMode, total, s, total / s, cpu, 100 * cpu / s, cpu * 1000 / total);
            System.out.println(w.timingSummary()); System.out.println(w.summary());
            System.out.println("count=" + col.countDocuments());
            if (dup) { // idempotency: replay 20k same ids (same payload) and 100 with conflicting vertical
                int ok = 0, conflict = 0, other = 0; List<CompletableFuture<Void>> fs = new ArrayList<>();
                for (int i = 0; i < 20000; i++) fs.add(w.submit(msg(ids[i], i, 10), new Date()));
                for (int i = 20000; i < 20100; i++) fs.add(w.submit(msg(ids[i], i, 99), new Date()));
                for (var f : fs) try { f.get(); ok++; } catch (ExecutionException e) {
                    if (e.getCause() instanceof EventPayloadConflictException) conflict++; else { other++; System.out.println(e.getCause()); } }
                System.out.println("replay ok=" + ok + " conflict=" + conflict + " other=" + other + " count=" + col.countDocuments());
            }
            w.stop();
        }
    }
}
