package org.apache.hadoop.hdfs.server.blockmanagement;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.nio.file.Files;
import java.nio.file.Paths;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.net.NetworkTopology;
import org.apache.hadoop.net.Node;
import org.apache.hadoop.fs.StorageType;
import org.apache.hadoop.hdfs.protocol.BlockStoragePolicy;
import org.apache.hadoop.hdfs.AddBlockFlag;

/**
 * ANODE Performance-Aware Block Placement Policy
 * ================================================
 * Verma et al. (2025) — Stage 2: Adaptive Data Placement
 *
 * Implements paper equations:
 *   Eq.5  Pi  = Ci / ΣCj          (selection probability)
 *   Eq.4  BAi = Pi * Btotal        (block quota — DETERMINISTIC COUNTER)
 *
 * Weight source: ~/wordcount.xml
 *   Line 1 — "worker1:0.6,worker2:1.0,..."   (normalised capacity weights)
 *   Line 2 — "16"                              (expected total blocks Btotal)
 *
 * Selection algorithm:
 *   1. For each new file (srcPath), reset the per-node block counters.
 *   2. Compute BAi = round(Pi * Btotal) per node.
 *   3. For every chooseTarget() call, pick a node whose counter < BAi.
 *      Use CDF sampling (Eq.5) but skip nodes that have met their quota.
 *   4. If all nodes are at quota (edge case), fall back to pure probabilistic.
 *
 * Optional line 3 of the weights file: "local" (locality-first mode).
 *   When the writer is itself a datanode (a map or reduce task writing its
 *   output) and that node still has quota left, or every quota is used up, the
 *   block stays on the writer, as default HDFS does. Only writes that would push
 *   a node past its quota are redirected. Without "local", every block is
 *   redirected by the quota draw, which sends most task output over the network.
 *
 * Thread safety: selectTargetNode is fully synchronized.
 *
 * FIX v2: hostname->DatanodeDescriptor lookup uses NetworkTopology.getLeaves()
 * instead of host2datanodeMap.getDataNodeByHostName() which was returning null
 * because datanodes register by IP not hostname in some configurations.
 */
public class PerformanceAwareBlockPlacementPolicy extends BlockPlacementPolicyDefault {

    private Configuration conf;
    private NetworkTopology savedTopology;

    // ── Deterministic counter state ─────────────────────────────────────────
    // All access to these three fields is guarded by synchronized(this).
    private final Map<String, AtomicInteger> blockCounters = new HashMap<>();
    private volatile Map<String, Integer> blockQuotas = new HashMap<>();
    private volatile String trackedWorkload = null;

    public PerformanceAwareBlockPlacementPolicy() {
        super();
    }

    @Override
    public void initialize(Configuration conf, FSClusterStats stats,
                           NetworkTopology topology, Host2NodesMap host2nodesMap) {
        this.conf = conf;
        this.savedTopology = topology;
        super.initialize(conf, stats, topology, host2nodesMap);
        System.out.println("ANODE: PerformanceAwareBlockPlacementPolicy v2 initialized — Synchronized Deterministic Counter active.");
    }

    // ── Internal helpers ────────────────────────────────────────────────────

    /**
     * Reads ~/wordcount.xml and returns a two-element array:
     *   [0] = weights string ("worker1:0.6,worker2:1.0,...")
     *   [1] = Btotal string  ("16")
     */
    private String getWorkloadContext(String srcPath) {
        if (srcPath == null) return "wordcount";
        String lowerSrc = srcPath.toLowerCase();
        if (lowerSrc.contains("sort") && !lowerSrc.contains("tera")) return "sort";
        if (lowerSrc.contains("tera")) return "terasort";
        if (lowerSrc.contains("kmeans")) return "kmeans";
        if (lowerSrc.contains("bayes")) return "bayes";
        if (lowerSrc.contains("sleep")) return "sleep";
        return "wordcount";
    }

    private String[] readWeightFile(String srcPath) {
        try {
            String workloadContext = getWorkloadContext(srcPath);
            
            System.out.println("ANODE: Mapped srcPath '" + srcPath + "' -> " + workloadContext + ".xml");

            List<String> lines = Files.readAllLines(Paths.get("/home/hadoop/" + workloadContext + ".xml"));
            String weightsLine = lines.size() > 0 ? lines.get(0).trim() : "";
            String btotalLine  = lines.size() > 1 ? lines.get(1).trim() : "16";
            String modeLine    = lines.size() > 2 ? lines.get(2).trim() : "";
            return new String[]{weightsLine, btotalLine, modeLine};
        } catch (Exception e) {
            return new String[]{"", "16", ""};
        }
    }

    /**
     * Parses the weights string into a LinkedHashMap (preserves insertion order
     * for stable CDF traversal on every call).
     */
    private LinkedHashMap<String, Double> parseWeights(String weightsStr) {
        LinkedHashMap<String, Double> map = new LinkedHashMap<>();
        if (weightsStr == null || weightsStr.isEmpty()) return map;
        for (String pair : weightsStr.split(",")) {
            String[] parts = pair.trim().split(":");
            if (parts.length == 2) {
                try {
                    map.put(parts[0].trim(), Double.parseDouble(parts[1].trim()));
                } catch (NumberFormatException ignored) {}
            }
        }
        return map;
    }

    /**
     * Find a DatanodeDescriptor by hostname using NetworkTopology.getLeaves().
     * This is more reliable than host2datanodeMap.getDataNodeByHostName() because
     * datanodes register by IP in some configurations causing hostname lookup to fail.
     *
     * Matches on: short hostname, FQDN, or IP address.
     */
    private DatanodeDescriptor findDatanodeByName(String targetName) {
        // First try the fast path via host2datanodeMap (hostname lookup)
        if (host2datanodeMap != null) {
            DatanodeDescriptor desc = host2datanodeMap.getDataNodeByHostName(targetName);
            if (desc != null) {
                return desc;
            }
            // Also try IP lookup directly
            desc = host2datanodeMap.getDatanodeByHost(targetName);
            if (desc != null) {
                return desc;
            }
        }

        // Fallback: traverse NetworkTopology leaves
        if (savedTopology != null) {
            try {
                List<Node> leaves = savedTopology.getLeaves("/");
                for (Node node : leaves) {
                    if (node instanceof DatanodeDescriptor) {
                        DatanodeDescriptor dn = (DatanodeDescriptor) node;
                        String hostName = dn.getHostName();
                        String ipAddr   = dn.getIpAddr();
                        // Match on short hostname, full hostname, or IP
                        if (targetName.equals(hostName)
                                || (hostName != null && hostName.startsWith(targetName + "."))
                                || targetName.equals(ipAddr)
                                || (hostName != null && hostName.equals(targetName))) {
                            System.out.println("ANODE: Resolved " + targetName
                                    + " -> " + hostName + " (" + ipAddr + ") via topology");
                            return dn;
                        }
                    }
                }
            } catch (Exception e) {
                System.out.println("ANODE: Topology traversal failed: " + e.getMessage());
            }
        }

        System.out.println("ANODE: WARN - could not resolve DatanodeDescriptor for: " + targetName);
        return null;
    }

    /**
     * Resets the per-node block counters and computes quotas (BAi) for a new file.
     * MUST be called under synchronized(this).
     */
    private void resetForNewFile(String workload, LinkedHashMap<String, Double> weights,
                                 int btotal) {
        double totalWeight = weights.values().stream().mapToDouble(Double::doubleValue).sum();

        Map<String, Integer> quotas = new LinkedHashMap<>();
        int    quotaSum  = 0;
        String maxNode   = null;
        double maxWeight = -1;

        for (Map.Entry<String, Double> e : weights.entrySet()) {
            String node   = e.getKey();
            double w      = e.getValue();
            // Eq.4: BAi = (Ci / ΣCj) * Btotal   — round to nearest integer
            int    quota  = (int) Math.round((w / totalWeight) * btotal);
            quotas.put(node, quota);
            quotaSum += quota;
            if (w > maxWeight) { maxWeight = w; maxNode = node; }
        }

        // Fix rounding drift: assign leftover/excess to the highest-capacity node
        int drift = btotal - quotaSum;
        if (maxNode != null && Math.abs(drift) <= 2) {
            quotas.merge(maxNode, drift, Integer::sum);
        }

        // Atomic swap
        this.blockQuotas = quotas;
        blockCounters.clear();
        for (String node : weights.keySet()) {
            blockCounters.put(node, new AtomicInteger(0));
        }
        this.trackedWorkload = workload;

        // Log the quota table
        System.out.println("ANODE: New workload detected — " + workload + "  Btotal=" + btotal);
        for (Map.Entry<String, Integer> q : quotas.entrySet()) {
            double pi = weights.getOrDefault(q.getKey(), 0.0) / totalWeight;
            System.out.printf("ANODE:   %-20s  Pi=%.3f  BAi=%d blocks%n",
                    q.getKey(), pi, q.getValue());
        }
    }

    /**
     * Core ANODE selection: picks a node using CDF sampling (Eq.5) while
     * respecting the deterministic quota BAi (Eq.4).
     *
     * SYNCHRONIZED: ensures thread-safe counter tracking — no race conditions.
     * Returns the target hostname, or null if no eligible node found.
     */
    private synchronized String selectTargetNode(String srcPath,
                                                  LinkedHashMap<String, Double> weights,
                                                  int btotal) {
        String workload = getWorkloadContext(srcPath);
        // ── Reset counters if we've seen a new workload ──────────────────────────
        if (!workload.equals(trackedWorkload)) {
            resetForNewFile(workload, weights, btotal);
        }

        double totalWeight = weights.values().stream().mapToDouble(Double::doubleValue).sum();
        if (totalWeight <= 0) return null;

        // ── Pass 1: CDF sampling, skipping quota-exhausted nodes ─────────────
        //    Build a filtered CDF from only nodes with remaining quota.
        LinkedHashMap<String, Double> eligible = new LinkedHashMap<>();
        double eligibleTotal = 0.0;
        for (Map.Entry<String, Double> e : weights.entrySet()) {
            String node    = e.getKey();
            Integer quota  = blockQuotas.get(node);
            AtomicInteger cnt = blockCounters.get(node);
            if (quota == null || cnt == null) continue;
            if (cnt.get() < quota) {
                eligible.put(node, e.getValue());
                eligibleTotal += e.getValue();
            }
        }

        LinkedHashMap<String, Double> cdfSource    = eligible.isEmpty() ? weights : eligible;
        double                        cdfTotalUsed = eligible.isEmpty() ? totalWeight : eligibleTotal;

        // ── CDF draw (Eq.5) ──────────────────────────────────────────────────
        double rand       = Math.random() * cdfTotalUsed;
        double cumulative = 0.0;
        String selected   = null;

        for (Map.Entry<String, Double> e : cdfSource.entrySet()) {
            cumulative += e.getValue();
            if (rand <= cumulative) {
                selected = e.getKey();
                break;
            }
        }

        if (selected == null) {
            // Safety: take the last key in iteration order
            for (String k : cdfSource.keySet()) selected = k;
        }

        // Increment counter for chosen node (inside synchronized block — no TOCTOU)
        if (selected != null) {
            AtomicInteger cnt = blockCounters.get(selected);
            if (cnt != null) {
                int newCount = cnt.incrementAndGet();
                if (!eligible.isEmpty()) {
                    System.out.printf("ANODE: Deterministic -> %s  (count=%d / quota=%d)%n",
                            selected, newCount, blockQuotas.getOrDefault(selected, -1));
                } else {
                    System.out.printf("ANODE: Probabilistic fallback -> %s  (all quotas met)%n",
                            selected);
                }
            }
        }

        return selected;
    }

    /**
     * Locality-first mode: keep the block on the writer if the writer is a
     * datanode with quota left, or if every quota is used up. Returns true when
     * the block stays local; false falls through to the normal quota draw.
     */
    private synchronized boolean keepLocalIfAllowed(String srcPath, Node writer,
                                                    LinkedHashMap<String, Double> weights,
                                                    int btotal) {
        if (!(writer instanceof DatanodeDescriptor)) return false;
        String host = ((DatanodeDescriptor) writer).getHostName();
        if (host == null) return false;
        String key = null;
        for (String k : weights.keySet()) {
            if (host.equals(k) || host.startsWith(k + ".")) { key = k; break; }
        }
        if (key == null) return false;
        String workload = getWorkloadContext(srcPath);
        if (!workload.equals(trackedWorkload)) {
            resetForNewFile(workload, weights, btotal);
        }
        boolean allUsed = true;
        for (Map.Entry<String, Integer> q : blockQuotas.entrySet()) {
            AtomicInteger c = blockCounters.get(q.getKey());
            if (c != null && c.get() < q.getValue()) { allUsed = false; break; }
        }
        AtomicInteger cnt = blockCounters.get(key);
        Integer quota = blockQuotas.get(key);
        if (cnt == null || quota == null) return false;
        if (allUsed || cnt.get() < quota) {
            int n = cnt.incrementAndGet();
            System.out.printf("ANODE: Local -> %s  (count=%d / quota=%d)%n", key, n, quota);
            return true;
        }
        return false;
    }

    // ── Main override: Writer Spoofing ───────────────────────────────────────

    /**
     * Hadoop's own bookkeeping files (job staging jars, job history, aggregated
     * logs) are not workload data. Without this check they map to the default
     * "wordcount" context and reset the block counters in the middle of a job,
     * so the quotas were not enforced for data written by MapReduce jobs.
     */
    private static boolean isSystemPath(String srcPath) {
        if (srcPath == null) return false;
        return srcPath.startsWith("/tmp/")
                || srcPath.contains("/.staging")
                || srcPath.contains("/mr-history")
                || srcPath.contains("/jobhistory");
    }

    private Node spoofWriter(String srcPath, Node originalWriter) {
        if (isSystemPath(srcPath)) return originalWriter;
        try {
            String[] fileData   = readWeightFile(srcPath);
            String   weightsStr = fileData[0];
            int      btotal     = 16; // default
            try { btotal = Integer.parseInt(fileData[1]); } catch (NumberFormatException e) {}

            // Skip if no meaningful weights are set (vanilla mode)
            if (weightsStr.isEmpty()
                    || weightsStr.equals("default")
                    || allWeightsEqual(weightsStr)) {
                return originalWriter;
            }

            LinkedHashMap<String, Double> weights = parseWeights(weightsStr);
            if (weights.isEmpty()) return originalWriter;

            boolean localFirst = fileData.length > 2 && "local".equalsIgnoreCase(fileData[2]);
            if (localFirst && keepLocalIfAllowed(srcPath, originalWriter, weights, btotal)) {
                return originalWriter;
            }

            String target = selectTargetNode(srcPath, weights, btotal);

            if (target != null) {
                DatanodeDescriptor desc = findDatanodeByName(target);
                if (desc != null) return desc;
                // findDatanodeByName already logged the warning
            }
        } catch (Exception e) {
            System.out.println("ANODE: spoofWriter error: " + e.getMessage());
        }
        return originalWriter;
    }

    /** Returns true if all weights in the CSV string are equal (vanilla/reset state). */
    private boolean allWeightsEqual(String weightsStr) {
        try {
            double first = -1;
            for (String pair : weightsStr.split(",")) {
                double v = Double.parseDouble(pair.trim().split(":")[1].trim());
                if (first < 0) { first = v; continue; }
                if (Math.abs(v - first) > 1e-6) return false;
            }
            return true;
        } catch (Exception e) {
            return false;
        }
    }

    // ── chooseTarget overrides ───────────────────────────────────────────────

    @Override
    public DatanodeStorageInfo[] chooseTarget(String srcPath, int numOfReplicas, Node writer,
                                              List<DatanodeStorageInfo> chosenNodes,
                                              boolean returnChosenNodes,
                                              Set<Node> excludedNodes, long blocksize,
                                              BlockStoragePolicy storagePolicy,
                                              EnumSet<AddBlockFlag> flags) {
        Node newWriter = spoofWriter(srcPath, writer);
        return super.chooseTarget(srcPath, numOfReplicas, newWriter, chosenNodes,
                returnChosenNodes, excludedNodes, blocksize, storagePolicy, flags);
    }

    @Override
    public DatanodeStorageInfo[] chooseTarget(String srcPath, int numOfReplicas, Node writer,
                                              List<DatanodeStorageInfo> chosenNodes,
                                              boolean returnChosenNodes,
                                              Set<Node> excludedNodes, long blocksize,
                                              BlockStoragePolicy storagePolicy,
                                              EnumSet<AddBlockFlag> flags,
                                              EnumMap<StorageType, Integer> storageTypes) {
        Node newWriter = spoofWriter(srcPath, writer);
        return super.chooseTarget(srcPath, numOfReplicas, newWriter, chosenNodes,
                returnChosenNodes, excludedNodes, blocksize, storagePolicy, flags, storageTypes);
    }
}
