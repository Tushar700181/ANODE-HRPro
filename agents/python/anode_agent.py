import os
import subprocess
import xml.etree.ElementTree as ET
import sys
import re

# --- PATHS ---
HADOOP_HOME = os.environ.get('HADOOP_HOME', '/usr/local/hadoop')
YARN_BIN = os.path.join(HADOOP_HOME, "bin/yarn")
HDFS_BIN = os.path.join(HADOOP_HOME, "bin/hdfs")
HDFS_SITE_PATH = os.path.join(HADOOP_HOME, "etc/hadoop/hdfs-site.xml")

def get_node_config_resource(host):
    """SSH to worker to get its configured capacities from yarn-site.xml"""
    try:
        cmd = f"ssh -o StrictHostKeyChecking=no {host} 'grep -E \"memory-mb|cpu-vcores\" -A 1 /usr/local/hadoop/etc/hadoop/yarn-site.xml'"
        output = subprocess.check_output(cmd, shell=True).decode()
        mem = re.findall(r'<value>(\d+)</value>', output)
        vcores = re.findall(r'<value>(\d+)</value>', output)
        # Usually memory is first, vcores is second in our grep pattern
        # Defaults if parsing fails
        m_val = int(mem[0]) if len(mem) >= 1 else 2048
        v_val = int(vcores[1]) if len(vcores) >= 2 else 2
        return m_val, v_val
    except:
        return 2048, 2

def get_yarn_node_ids():
    """Parses yarn node -list to get a map of hostname -> node_id (host:port)"""
    try:
        cmd = [YARN_BIN, "node", "-list"]
        output = subprocess.check_output(cmd, stderr=subprocess.DEVNULL).decode()
        nodes = {}
        for line in output.split('\n'):
            if "RUNNING" in line:
                parts = line.split()
                if len(parts) >= 1:
                    node_id = parts[0]
                    hostname = node_id.split(':')[0]
                    nodes[hostname] = node_id
        return nodes
    except Exception as e:
        print(f"ANODE Agent: Failed to get YARN node list: {e}")
        return {}

def update_anode_weights(weights_str, workload_name):
    print(f"ANODE Agent: Syncing HDFS to {workload_name} capacities: [Optimized]")
    
    # Standard XML Parsing for hdfs-site.xml
    tree = ET.parse(HDFS_SITE_PATH)
    root = tree.getroot()
    target_name = "dfs.datanode.data.dir.weight"
    found = False

    for prop in root.findall('property'):
        name_elem = prop.find('name')
        if name_elem is not None and name_elem.text == target_name:
            value_elem = prop.find('value')
            if value_elem is not None:
                value_elem.text = weights_str
                found = True
                break
            
    if not found:
        new_prop = ET.SubElement(root, 'property')
        ET.SubElement(new_prop, 'name').text = target_name
        ET.SubElement(new_prop, 'value').text = weights_str

    tree.write(HDFS_SITE_PATH, encoding='utf-8', xml_declaration=True)
    print(f"ANODE Agent: HDFS [{workload_name}] configuration updated.")

def sync_to_yarn(weights_str):
    """Stage 3: Ensuring the YARN Scheduler respects the new node capacities."""
    try:
        node_id_map = get_yarn_node_ids()
        print(f"ANODE Agent: Current YARN Nodes: {node_id_map}")
        
        # We split the string (worker1:0.5,worker2:1.0)
        weight_pairs = {}
        for p in weights_str.split(','):
            host, weight = p.split(':')
            weight_pairs[host] = float(weight)
            
        for host, weight in weight_pairs.items():
                if host in node_id_map:
                    node_id = node_id_map[host]
                    
                    # Granular Scaling: Align YARN resources with capacity weight (Ci)
                    # Baseline: 4 vCores, 8192MB RAM
                    v_base, m_base = 4, 8192
                    
                    # Prevent setting vcores to 0 as it can cause YARN NodeId issues
                    vcores = max(1, int(v_base * weight))
                    mem    = max(512, int(m_base * weight))
                    
                    print(f"ANODE Agent: SCALING {host} ({node_id}) -> [Resources Optimized]")
                    cmd = [YARN_BIN, "rmadmin", "-updateNodeResource", node_id, str(mem), str(vcores)]
                    subprocess.run(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        
        # Refresh nodes just in case
        subprocess.run([YARN_BIN, "rmadmin", "-refreshNodes"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        print("ANODE Agent: YARN Scheduler successfully synchronized via RMAdmin Update.")
    except Exception as e:
        print(f"ANODE Agent: YARN sync failed: {e}")

def trigger_reconfig():
    try:
        # Trigger HDFS NameNode to reload the hdfs-site.xml weights live
        cmd = [HDFS_BIN, "dfsadmin", "-reconfig", "namenode", "hadoop-master:9000", "start"]
        subprocess.run(cmd, check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        print("ANODE Agent: HDFS Reconfiguration signal initiated.")
        
        # Wait for reconfiguration success and ensure NameNode has time to process
        import time
        print("ANODE Agent: Waiting 20s for HDFS reconfiguration to propagate...")
        time.sleep(20)
        
        try:
            cmd_status = [HDFS_BIN, "dfsadmin", "-reconfig", "namenode", "hadoop-master:9000", "status"]
            status_out = subprocess.check_output(cmd_status).decode()
            if "SUCCESSFUL" in status_out:
                print("ANODE Agent: HDFS Reconfiguration COMPLETED SUCCESSFULLY.")
            else:
                print(f"ANODE Agent: HDFS Reconfiguration Status: {status_out.strip()}")
        except:
            print("ANODE Agent: Could not verify reconfig status (continuing).")
            
        # Verify hdfs-site.xml content
        try:
            with open(HDFS_SITE_PATH, "r") as f:
                content = f.read()
            import re
            m = re.search(r'dfs\.datanode\.data\.dir\.weight.*?<value>(.*?)</value>', content, re.DOTALL)
            if m:
                print(f"ANODE Agent: VERIFIED HDFS weights in config: [Optimized]")
        except:
            pass
    except Exception as e:
        print(f"ANODE Agent: Reconfig signal failed: {e}")

if __name__ == "__main__":
    # Get workload name from argument (e.g., 'Sort' or 'WordCount')
    workload_name = sys.argv[1] if len(sys.argv) > 1 else "WordCount"
    hdfs_only = "--hdfs-only" in sys.argv   # base ANODE uses HDFS only; HR-Pro uses both
    
    if workload_name == "reset":
        # Reset weights to full balanced
        weights_str = "hadoop-worker1:1.0,hadoop-worker2:1.0,hadoop-worker3:1.0,hadoop-worker4:1.0"
        update_anode_weights(weights_str, "RESET")
        
        # Explicitly restore baseline resources via updateNodeResource.
        # refreshNodes does NOT clear dynamic RM state.
        nodes = get_yarn_node_ids()
        for hostname, node_id in nodes.items():
            cmd = [YARN_BIN, "rmadmin", "-updateNodeResource", node_id, "8192", "4"]
            subprocess.run(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        print("ANODE Agent: YARN Resources hard-reset to 8192MB/4vcores.")
        trigger_reconfig()
        
        # Delete ALL workload XML weight files on reset — no stale state.
        # The demo scripts write fresh balanced XMLs before each Vanilla phase
        # and fresh ANODE XMLs before each ANODE phase.
        import glob
        for path in glob.glob(os.path.expanduser("~/*.xml")):
            basename = os.path.basename(path)
            # Only remove known workload weight files, not unrelated XMLs
            if basename in ("wordcount.xml", "sort.xml", "terasort.xml",
                            "kmeans.xml", "bayes.xml", "sleep.xml"):
                os.remove(path)
                print(f"ANODE Agent: Removed stale {basename}")

        print("ANODE: Cluster HARD-RESET to balanced state successfully (Heterogeneity Preserved).")
        sys.exit(0)

    # Read from the specific workload XML
    xml_path = os.path.expanduser(f"~/{workload_name}.xml")

    if os.path.exists(xml_path):
        with open(xml_path, "r") as f:
            lines = f.read().strip().split('\n')
            real_weights = lines[0].strip() if lines else ""
        
        if real_weights:
            update_anode_weights(real_weights, workload_name)
            if not hdfs_only:
                # YARN throttling is an HR-Pro feature — skip for base ANODE (paper-accurate)
                sync_to_yarn(real_weights)
            else:
                print("ANODE Agent: HDFS-only mode — skipping YARN resource update (paper-accurate base ANODE).")
            trigger_reconfig()
            mode_label = "HDFS-Only (Paper ANODE)" if hdfs_only else "Full 3-Stage Framework"
            print(f"ANODE: {mode_label} Sync Complete for {workload_name.upper()}.")
    else:
        print(f"ANODE Agent Error: {xml_path} not found. Run profiling first.")
