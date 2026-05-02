import json
import os



NUM_CLUSTERS = 3
NODES_PER_CLUSTER = 3


CONFIG_FILE = "cluster_config.json"
if os.path.exists(CONFIG_FILE):
    try:
        with open(CONFIG_FILE, "r") as f:
            data = json.load(f)
            NUM_CLUSTERS = int(data.get("num_clusters", 3))
            NODES_PER_CLUSTER = int(data.get("nodes_per_cluster", 3))
    except Exception as e:
        print(f"[Config] Error loading config file: {e}. Using defaults.")

TOTAL_NODES = NUM_CLUSTERS * NODES_PER_CLUSTER
TOTAL_DATA_ITEMS = 9000  
INITIAL_BALANCE = 10


ITEMS_PER_SHARD = TOTAL_DATA_ITEMS // NUM_CLUSTERS if NUM_CLUSTERS > 0 else 3000

# NETWORK MAPPING

NODE_PORTS = {}
NODE_IDS = {}

base_port = 50050
for i in range(1, TOTAL_NODES + 1):
    node_name = f"n{i}"
    NODE_PORTS[node_name] = base_port + i
    NODE_IDS[node_name] = i


# SHARDING LOGIC

def get_cluster_id(data_item_id):
    """
    Returns the Cluster ID (0-indexed) for a given data item (Client ID).
    Calculates ranges mathematically based on ITEMS_PER_SHARD.
    """
    if data_item_id < 1 or data_item_id > TOTAL_DATA_ITEMS:
        return -1
    
    cid = (data_item_id - 1) // ITEMS_PER_SHARD
    
    
    if cid >= NUM_CLUSTERS:
        cid = NUM_CLUSTERS - 1
        
    return cid

def get_node_cluster(node_id):
    """
    Returns the Cluster ID a node belongs to.
    Calculates based on NODES_PER_CLUSTER.
    """
    if node_id < 1 or node_id > TOTAL_NODES:
        return -1
        
   
    return (node_id - 1) // NODES_PER_CLUSTER

def is_intra_shard(sender_id, receiver_id):
    """
    Returns True if both Sender and Receiver belong to the same cluster.
    """
    return get_cluster_id(sender_id) == get_cluster_id(receiver_id)