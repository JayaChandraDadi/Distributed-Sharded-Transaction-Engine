import grpc
import time
import threading
import sys
import random
import banking_pb2
import banking_pb2_grpc
import config


CONFIG = {
    "num_transactions": 2000,      
    "read_ratio": 0.0,             
    "cross_shard_ratio": 0.0,      
    "skewed": False,               
    "num_threads": 20              
}


HOTSPOT_RANGE = (1, 100)
FULL_RANGE = (1, config.TOTAL_DATA_ITEMS)

def run_benchmark():
    print(f"--- STARTING CONFIGURABLE BENCHMARK ---")
    print(f"   Total Tx: {CONFIG['num_transactions']}")
    print(f"   R/W Ratio: {CONFIG['read_ratio']*100:.0f}% Reads")
    print(f"   Cross-Shard: {CONFIG['cross_shard_ratio']*100:.0f}% (of writes)")
    print(f"   Distribution: {'Skewed (Hotspots)' if CONFIG['skewed'] else 'Uniform'}")
    
    
    port = config.NODE_PORTS.get("n1", 50051)
    channel = grpc.insecure_channel(f'localhost:{port}')
    stub = banking_pb2_grpc.BankingServiceStub(channel)
    
    print(f"Connecting to Entry Node (n1) on port {port}...")
    try:
        stub.PrintBalance(banking_pb2.BalanceRequest(client_id=1), timeout=1.0)
        print("Connection established. Generating workload...")
    except:
        print("ERROR: Could not connect. Ensure servers are running.")
        return

    
    
    workload = []
    for _ in range(CONFIG['num_transactions']):
        workload.append(generate_request())

    
    chunk_size = len(workload) // CONFIG['num_threads']
    threads = []
    
    print("FIRING REQUESTS NOW...")
    start_time = time.time()
    
    for i in range(CONFIG['num_threads']):
        start = i * chunk_size
        end = start + chunk_size if i < CONFIG['num_threads'] - 1 else len(workload)
        chunk = workload[start:end]
        
        t = threading.Thread(target=send_batch, args=(stub, chunk))
        threads.append(t)
        t.start()
        
    for t in threads:
        t.join()
        
    duration = time.time() - start_time
    tps = CONFIG['num_transactions'] / duration
    
    print(f"\n--- RESULTS ---")
    print(f"   Total Time: {duration:.4f} seconds")
    print(f"   Throughput: {tps:.2f} TPS")
    print(f"----------------")

def get_id(skewed):
    """Selects an ID based on distribution."""
    if skewed:
        
        if random.random() < 0.9:
            return random.randint(*HOTSPOT_RANGE)
        else:
            return random.randint(*FULL_RANGE)
    else:
        
        return random.randint(*FULL_RANGE)

def generate_request():
    """Generates a single request based on CONFIG probabilities."""
    # 1. READ vs WRITE
    if random.random() < CONFIG["read_ratio"]:
        
        client_id = get_id(CONFIG["skewed"])
    
        
        return ("BALANCE", client_id)
    else:
        
        s = get_id(CONFIG["skewed"])
        
        # 2. INTRA vs CROSS SHARD
        is_cross = random.random() < CONFIG["cross_shard_ratio"]
        sender_cluster = config.get_cluster_id(s)
        
        if is_cross:
            
            while True:
                r = get_id(CONFIG["skewed"])
                if config.get_cluster_id(r) != sender_cluster:
                    break
            req_type = "CROSS_TRANSFER"
        else:
            
            start_id = (sender_cluster * config.ITEMS_PER_SHARD) + 1
            end_id = (sender_cluster + 1) * config.ITEMS_PER_SHARD
            r = random.randint(start_id, end_id)
            
            if r == s: r = (r % config.ITEMS_PER_SHARD) + start_id
            req_type = "INTRA_TRANSFER"

        
        
        return ("TRANSFER", banking_pb2.TransactionRequest(
            type=req_type, 
            sender_id=s, 
            receiver_id=r, 
            amount=1,
            target_node="LINEARIZABLE" 
        ))

def send_batch(stub, chunk):
    for item in chunk:
        try:
            if item[0] == "BALANCE":
                stub.PrintBalance(banking_pb2.BalanceRequest(client_id=item[1]), timeout=1.0)
            else:
                stub.SubmitTransaction(item[1], timeout=2.0)
        except:
            pass

if __name__ == "__main__":
    # --- CONFIGURATION OVERRIDES FOR TESTING ---

    
    # SCENARIO 1: 80% Writes, 10% Cross-Shard, Uniform
    #CONFIG.update({"num_transactions": 200, "read_ratio": 0.2, "cross_shard_ratio": 0.1, "skewed": False})

    # SCENARIO 2: 80% Writes, 20% Cross-Shard, Skewed
    #CONFIG.update({"num_transactions": 2000, "read_ratio": 0.2, "cross_shard_ratio": 0.2, "skewed": True})

    # SCENARIO 3: 100% Writes, 0% Cross-Shard, Uniform (High Perf)
    CONFIG.update({"num_transactions": 3000, "read_ratio": 0.0, "cross_shard_ratio": 0.0, "skewed": False})

    run_benchmark()