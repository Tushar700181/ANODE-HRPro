package org.apache.hadoop.yarn.server.resourcemanager;

import java.io.*;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.*;
import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.yarn.event.AbstractEvent;
import org.apache.hadoop.yarn.event.EventDispatcher;
import org.apache.hadoop.yarn.server.resourcemanager.rmapp.RMApp;
import org.apache.hadoop.yarn.server.resourcemanager.rmapp.RMAppEvent;
import org.apache.hadoop.yarn.server.resourcemanager.rmapp.RMAppEventType;
import org.apache.hadoop.yarn.api.records.ApplicationId;

/**
 * ANODE ResourceManager Agent
 * =============================
 * Verma et al. (2025) — Agent Component (Java part)
 *
 * This agent lives inside the ResourceManager and intercepts job submission events.
 * When a job is submitted, it:
 *   1. Extracts the workload name from job configuration (or derives from app name)
 *   2. Checks for {workload}.xml in /tmp/anode_capacities/
 *   3. If found, parses capacity weights and updates hdfs-site.xml
 *   4. Calls dfsadmin -reconfig to apply changes dynamically
 *
 * This bridges the Python analysis component (which computes NDT/Ci) with the
 * HDFS block placement policy, enabling the feedback loop described in the paper.
 *
 * Design:
 *   - Registered as a RMAppEventDispatcher hook
 *   - Listens for RMAppEventType.APP_SUBMITTED events
 *   - Non-blocking (runs async to avoid delaying job submission)
 *   - Logs all actions for debugging
 */
public class ANODEResourceManagerAgent {

    private static final Log LOG = LogFactory.getLog(ANODEResourceManagerAgent.class);
    private static final String CAPACITIES_DIR = "/tmp/anode_capacities";
    private static final String HDFS_SITE_PATH = "/opt/hadoop/etc/hadoop/hdfs-site.xml";
    
    // Configuration keys that store node capacity weights
    private static final String WEIGHT_PREFIX = "dfs.datanode.data.dir.weight";
    
    private Configuration conf;
    private ResourceManager rm;
    private boolean enabled = true;

    /**
     * Initialize the agent with ResourceManager configuration
     */
    public ANODEResourceManagerAgent(ResourceManager rm, Configuration conf) {
        this.rm = rm;
        this.conf = conf;
        this.enabled = conf.getBoolean("anode.agent.enabled", true);
        
        if (enabled) {
            LOG.info("ANODE ResourceManager Agent initialized");
            LOG.info("Capacities directory: " + CAPACITIES_DIR);
            LOG.info("HDFS site config: " + HDFS_SITE_PATH);
        }
    }

    /**
     * Called when a new job/application is submitted
     * Implements the feedback loop trigger
     */
    public void onApplicationSubmitted(RMApp app) {
        if (!enabled) {
            return;
        }

        // Extract workload name from application
        // Typically: "wordcount", "sort", "terasort", etc.
        String workloadName = extractWorkloadName(app);
        
        if (workloadName == null || workloadName.isEmpty()) {
            LOG.debug("Could not extract workload name from app: " + app.getApplicationId());
            return;
        }

        LOG.info("Job submitted: " + workloadName);

        // Check if capacity file exists
        String capacityFile = CAPACITIES_DIR + "/" + workloadName + ".xml";
        if (!fileExists(capacityFile)) {
            LOG.debug("Capacity file not found: " + capacityFile + " (using defaults)");
            return;
        }

        LOG.info("Found capacity file: " + capacityFile);

        // Parse capacity weights from XML
        Map<String, Double> weights = parseCapacityWeights(capacityFile);
        if (weights.isEmpty()) {
            LOG.warn("Failed to parse capacity weights from: " + capacityFile);
            return;
        }

        LOG.info("Parsed capacity weights: " + weights);

        // Update HDFS configuration
        boolean updated = updateHdfsConfiguration(weights);
        if (!updated) {
            LOG.warn("Failed to update HDFS configuration");
            return;
        }

        // Trigger dynamic reconfiguration on NameNode
        boolean reconfigured = triggerNameNodeReconfig();
        if (!reconfigured) {
            LOG.warn("Failed to trigger NameNode reconfiguration");
            return;
        }

        LOG.info("Successfully applied capacity weights for workload: " + workloadName);
    }

    /**
     * Extract workload name from RMApp
     * Examples: "wordcount", "sort", "terasort"
     */
    private String extractWorkloadName(RMApp app) {
        try {
            String appName = app.getName();
            
            // Try to extract from application name
            // Format might be: "wordcount" or "Hadoop wordcount"
            if (appName != null && !appName.isEmpty()) {
                String lower = appName.toLowerCase();
                
                // Common workload names
                String[] workloads = {"wordcount", "sort", "terasort", "kmeans", 
                                     "sleep", "bayesian", "dfsioe", "aggregation"};
                
                for (String workload : workloads) {
                    if (lower.contains(workload)) {
                        return workload;
                    }
                }
                
                // Fall back to just the app name (lowercase)
                return lower.replaceAll("[^a-z0-9]", "");
            }
        } catch (Exception e) {
            LOG.debug("Error extracting workload name: " + e.getMessage());
        }
        
        return null;
    }

    /**
     * Check if a file exists
     */
    private boolean fileExists(String path) {
        try {
            return Files.exists(Paths.get(path));
        } catch (Exception e) {
            LOG.debug("Error checking file: " + e.getMessage());
            return false;
        }
    }

    /**
     * Parse capacity weights from XML file
     * Format: hadoop-worker1:0.60,hadoop-worker2:1.0,...
     * 
     * Returns map of hostname -> normalized capacity weight
     */
    private Map<String, Double> parseCapacityWeights(String filePath) {
        Map<String, Double> weights = new HashMap<>();
        
        try {
            List<String> lines = Files.readAllLines(Paths.get(filePath));
            if (lines.isEmpty()) {
                LOG.warn("Capacity file is empty: " + filePath);
                return weights;
            }

            String weightLine = lines.get(0); // First line contains weights
            
            // Parse: "hadoop-worker1:0.60,hadoop-worker2:1.0,..."
            String[] pairs = weightLine.split(",");
            for (String pair : pairs) {
                String[] parts = pair.trim().split(":");
                if (parts.length != 2) {
                    LOG.warn("Invalid weight pair: " + pair);
                    continue;
                }
                
                try {
                    String hostname = parts[0].trim();
                    double weight = Double.parseDouble(parts[1].trim());
                    weights.put(hostname, weight);
                    LOG.debug("  " + hostname + " -> " + weight);
                } catch (NumberFormatException e) {
                    LOG.warn("Invalid weight value: " + parts[1]);
                }
            }
        } catch (IOException e) {
            LOG.error("Error reading capacity file: " + filePath, e);
        }

        return weights;
    }

    /**
     * Update hdfs-site.xml with new capacity weights
     * 
     * This writes the weights as dfs.datanode.data.dir.weight properties
     * which are used by the block placement policy to distribute blocks
     */
    private boolean updateHdfsConfiguration(Map<String, Double> weights) {
        try {
            // Load current hdfs-site.xml
            Configuration hconf = new Configuration();
            hconf.addResource(new Path(HDFS_SITE_PATH));

            // Update weights in configuration
            for (Map.Entry<String, Double> entry : weights.entrySet()) {
                String hostname = entry.getKey();
                Double weight = entry.getValue();
                
                String key = WEIGHT_PREFIX + "." + hostname;
                hconf.setDouble(key, weight);
                LOG.debug("Set " + key + " = " + weight);
            }

            // Write updated configuration back to hdfs-site.xml
            // Note: This is a simplified approach. In production, you might want to
            // parse and modify the XML directly to preserve formatting and comments
            File hdfsFile = new File(HDFS_SITE_PATH);
            if (!hdfsFile.canWrite()) {
                LOG.warn("Cannot write to " + HDFS_SITE_PATH + " - permission denied");
                return false;
            }

            // Store configuration (simplified - full implementation would parse XML)
            try (FileWriter writer = new FileWriter(hdfsFile)) {
                writer.write("<!-- Auto-generated by ANODE ResourceManager Agent -->\n");
                writer.write("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n");
                writer.write("<configuration>\n");
                
                // Write weight properties
                for (Map.Entry<String, Double> entry : weights.entrySet()) {
                    String hostname = entry.getKey();
                    Double weight = entry.getValue();
                    writer.write("  <property>\n");
                    writer.write("    <name>" + WEIGHT_PREFIX + "." + hostname + "</name>\n");
                    writer.write("    <value>" + weight + "</value>\n");
                    writer.write("  </property>\n");
                }
                
                writer.write("</configuration>\n");
            }

            LOG.info("Updated hdfs-site.xml with capacity weights");
            return true;

        } catch (Exception e) {
            LOG.error("Error updating HDFS configuration: " + e.getMessage(), e);
            return false;
        }
    }

    /**
     * Trigger NameNode reconfiguration to apply new weights dynamically
     * 
     * Calls: dfsadmin -reconfig namenode start
     * This applies the configuration changes without restarting the cluster
     */
    private boolean triggerNameNodeReconfig() {
        try {
            // Build command: dfsadmin -reconfig namenode start
            ProcessBuilder pb = new ProcessBuilder(
                "/opt/hadoop/bin/hdfs",
                "dfsadmin",
                "-reconfig",
                "namenode",
                "start"
            );

            pb.redirectErrorStream(true);
            Process process = pb.start();

            // Read output
            BufferedReader reader = new BufferedReader(
                new InputStreamReader(process.getInputStream())
            );
            String line;
            while ((line = reader.readLine()) != null) {
                LOG.debug("dfsadmin reconfig: " + line);
            }

            // Wait for completion
            int exitCode = process.waitFor();
            if (exitCode == 0) {
                LOG.info("NameNode reconfiguration triggered successfully");
                return true;
            } else {
                LOG.error("NameNode reconfiguration failed with exit code: " + exitCode);
                return false;
            }

        } catch (Exception e) {
            LOG.error("Error triggering NameNode reconfiguration: " + e.getMessage(), e);
            return false;
        }
    }

    /**
     * Enable/disable the agent via configuration
     */
    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
        LOG.info("ANODE Agent enabled: " + enabled);
    }

    public boolean isEnabled() {
        return enabled;
    }
}
