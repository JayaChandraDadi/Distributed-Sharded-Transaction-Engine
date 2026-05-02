import subprocess
import sys
import time
import json
import os

def start_nodes():
    print("--- Configurable Distributed Banking System ---")
    
    try:
        
        c_input = input("Enter number of Clusters [default: 3]: ").strip()
        n_clusters = int(c_input) if c_input else 3
        
        n_input = input(f"Enter nodes per Cluster [default: 3]: ").strip()
        n_nodes = int(n_input) if n_input else 3
    except ValueError:
        print("Invalid input. Using defaults (3 clusters, 3 nodes).")
        n_clusters = 3
        n_nodes = 3
        
    total_nodes = n_clusters * n_nodes
    print(f"\n-> Configuration: {n_clusters} Clusters x {n_nodes} Nodes = {total_nodes} Total Nodes")
    
    
    
    config_data = {
        "num_clusters": n_clusters,
        "nodes_per_cluster": n_nodes
    }
    with open("cluster_config.json", "w") as f:
        json.dump(config_data, f)
    print("-> Saved cluster_config.json")

    processes = []
    print(f"--- Launching {total_nodes} Nodes ---")
    
    for node_id in range(1, total_nodes + 1):
        cmd = [sys.executable, "Node.py", str(node_id)]
        
        cluster_id = (node_id - 1) // n_nodes
        is_leader = ((node_id - 1) % n_nodes) == 0
        role = "LEADER" if is_leader else "Follower"
        
        p = subprocess.Popen(cmd)
        processes.append(p)
        print(f"Launched Node {node_id} (PID: {p.pid}) [Cluster {cluster_id + 1}: {role}]")
        time.sleep(0.1) 
        
    print("--- All Nodes Running. Press Ctrl+C to stop. ---")
    
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        print("\n--- Stopping Nodes ---")
        for p in processes:
            p.terminate()
        print("--- Cleanup Complete ---")

if __name__ == "__main__":
    start_nodes()