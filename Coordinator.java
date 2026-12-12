import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.apache.zookeeper.*;
import org.apache.zookeeper.data.Stat;

public class Coordinator {
    private static final int TIMEOUT = 10000;
    private static final List<org.apache.zookeeper.data.ACL> ACL = ZooDefs.Ids.OPEN_ACL_UNSAFE;
    private static final Comparator<Pair> ORDER =
        Comparator.comparing(Pair::first).thenComparing(Pair::second);

    record Pair(String first, String second) {}

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private static String text(byte[] b) {
        return new String(b, StandardCharsets.UTF_8);
    }

    private static void log(String message) {
        System.out.println(Instant.now() + " " + message);
        System.out.flush();
    }

    private static ZooKeeper connect(String hosts) throws Exception {
        CountDownLatch ready = new CountDownLatch(1);
        ZooKeeper zk = new ZooKeeper(hosts, TIMEOUT, event -> {
            if (event.getState() == Watcher.Event.KeeperState.SyncConnected) ready.countDown();
        });
        if (!ready.await(4, TimeUnit.SECONDS)) {
            zk.close(1000);
            throw new IOException("No session: ZooKeeper connection timed out");
        }
        return zk;
    }

    private static void create(ZooKeeper zk, String path, String data) throws Exception {
        zk.create(path, bytes(data), ACL, CreateMode.PERSISTENT);
    }

    private static int elect(ZooKeeper zk, String root, String id) throws Exception {
        boolean reported = false;
        while (true) {
            CountDownLatch changed = new CountDownLatch(1);
            if (zk.exists(root + "/leader", event -> changed.countDown()) != null) {
                if (!reported) log(id + " STANDBY");
                reported = true;
                changed.await(1, TimeUnit.SECONDS);
                continue;
            }
            Stat epoch = new Stat();
            zk.getData(root + "/epoch", false, epoch);
            int next = epoch.getVersion() + 1;
            try {
                zk.multi(List.of(
                    Op.create(root + "/leader", bytes(id), ACL, CreateMode.EPHEMERAL),
                    Op.setData(root + "/epoch", bytes(Integer.toString(next)), epoch.getVersion())
                ));
                log(id + " LEADER epoch=" + next + " session_ms=" + zk.getSessionTimeout());
                return next;
            } catch (KeeperException.NodeExistsException | KeeperException.BadVersionException ignored) {
                // Another candidate won the race. Read the current lease again.
            }
        }
    }

    private static void merge(Map<Pair, Integer> counts, String payload) {
        for (String line : payload.split("\\n")) {
            if (line.isEmpty()) continue;
            String[] fields = line.split("\\t");
            counts.merge(new Pair(fields[0], fields[1]), Integer.parseInt(fields[2]), Integer::sum);
        }
    }

    private static String checkpoint(int next, Map<Pair, Integer> counts) {
        StringBuilder payload = new StringBuilder().append(next).append('\n');
        counts.forEach((key, value) -> payload.append(key.first).append('\t')
            .append(key.second).append('\t').append(value).append('\n'));
        return payload.toString();
    }

    private static byte[] result(Map<Pair, Integer> counts) {
        StringBuilder csv = new StringBuilder("size,first,second,third,frequency\r\n");
        counts.forEach((key, value) -> csv.append("2,").append(key.first).append(',')
            .append(key.second).append(",,").append(value).append("\r\n"));
        return bytes(csv.toString());
    }

    private static void run(String[] args) throws Exception {
        String hosts = args[1], root = args[2], id = args[3];
        boolean fencing = "1".equals(System.getenv("FENCING"));
        int epoch;
        Map<Pair, Integer> counts = new TreeMap<>(ORDER);
        try (ZooKeeper zk = connect(hosts)) {
            epoch = elect(zk, root, id);
            String snapshot = text(zk.getData(root + "/checkpoint", false, null));
            int separator = snapshot.indexOf('\n');
            int next = Integer.parseInt(snapshot.substring(0, separator));
            int from = next;
            merge(counts, snapshot.substring(separator + 1));
            log(id + " RESTORE next_chunk=" + next + " pairs=" + counts.size());
            Process worker = new ProcessBuilder(args[4], "-u", args[5], args[6], args[7])
                .redirectError(ProcessBuilder.Redirect.INHERIT).start();
            boolean leaseLost = false;
            try (BufferedWriter input = worker.outputWriter(StandardCharsets.UTF_8);
                 BufferedReader output = worker.inputReader(StandardCharsets.UTF_8)) {
                while (true) {
                    input.write(Integer.toString(next));
                    input.newLine();
                    input.flush();
                    String line = output.readLine();
                    if ("EOF".equals(line)) break;
                    if (line == null || !line.startsWith("BATCH ")) {
                        throw new IOException("Unexpected mapper output: " + line);
                    }
                    merge(counts, text(Base64.getDecoder().decode(line.substring(6))));
                    next++;
                    if (!leaseLost) {
                        try {
                            zk.multi(List.of(Op.check(root + "/epoch", epoch),
                                Op.setData(root + "/checkpoint", bytes(checkpoint(next, counts)), -1)));
                            if (next == 5) log(id + " PAUSE_POINT next_chunk=5");
                        } catch (KeeperException.SessionExpiredException |
                                 KeeperException.ConnectionLossException |
                                 KeeperException.BadVersionException e) {
                            leaseLost = true;
                            log(id + " CHECKPOINT_DISABLED " + e.code());
                        }
                    }
                    if ("A".equals(id) && next == 5) {
                        Path resume = Path.of(args[8]);
                        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(25);
                        while (!Files.exists(resume)) {
                            if (System.nanoTime() > deadline) throw new IOException("Pause controller timed out");
                            Thread.sleep(25);
                        }
                    }
                }
            } finally {
                if (worker.isAlive()) worker.destroy();
            }
            log(id + " COMPUTED chunks=" + (next - from) + " next_chunk=" + next
                + " pairs=" + counts.size() + " total=" + counts.values().stream().mapToInt(Integer::intValue).sum());
        }

        // A separate writer session models the receiving side after the lease expires.
        try (ZooKeeper writer = connect(hosts)) {
            byte[] csv = result(counts);
            String name = root + "/results/" + id;
            List<Op> transaction = new ArrayList<>();
            if (fencing) transaction.add(Op.check(root + "/epoch", epoch));
            transaction.add(Op.create(name, csv, ACL, CreateMode.PERSISTENT));
            transaction.add(Op.setData(root + "/pointer", bytes(id + ":" + epoch), -1));
            try {
                writer.multi(transaction);
                log(id + " записал результат epoch=" + epoch);
            } catch (KeeperException.BadVersionException e) {
                if (!fencing) throw e;
                log(id + " BadVersionError: " + e.getClass().getSimpleName() + " epoch=" + epoch);
            }
        }
    }

    public static void main(String[] args) throws Exception {
        String action = args[0], hosts = args[1], root = args[2];
        if ("run".equals(action)) {
            run(args);
            return;
        }
        try (ZooKeeper zk = connect(hosts)) {
            switch (action) {
                case "probe" -> {
                    create(zk, root, "ok");
                    if (!"ok".equals(text(zk.getData(root, false, null)))) {
                        throw new IOException("Probe payload mismatch");
                    }
                    log("PROBE_WRITE_READ ok " + root);
                }
                case "init" -> {
                    create(zk, root, "");
                    create(zk, root + "/epoch", "0");
                    create(zk, root + "/checkpoint", "0\n");
                    create(zk, root + "/results", "");
                    create(zk, root + "/pointer", "");
                }
                case "inspect" -> {
                    Stat pointer = new Stat();
                    String value = text(zk.getData(root + "/pointer", false, pointer));
                    List<String> children = zk.getChildren(root + "/results", false);
                    Collections.sort(children);
                    byte[] expected = Files.readAllBytes(Path.of(args[3]));
                    log("POINTER version=" + pointer.getVersion() + " value=" + value
                        + " results=" + String.join(",", children));
                    for (String child : children) {
                        byte[] csv = zk.getData(root + "/results/" + child, false, null);
                        if (!Arrays.equals(expected, csv)) throw new IOException("Lab 3 mismatch: " + child);
                        Files.write(Path.of(args[4], "skills-2-" + child + ".csv"), csv);
                        log("MATCH lab3/skills-2.csv writer=" + child + " bytes=" + csv.length);
                    }
                }
                default -> throw new IllegalArgumentException(action);
            }
        }
    }
}
