import grpc
import csv
import sys
import time
import re  
from collections import defaultdict
import banking_pb2
import banking_pb2_grpc
import config

def run_test(csv_file):
    print(f"--- Starting Interactive Test from {csv_file} ---")
    print(f"--- Configuration: {config.NUM_CLUSTERS} Clusters, {config.TOTAL_NODES} Total Nodes ---")
    
    
    nodes = {}
    for nid in range(1, config.TOTAL_NODES + 1):
        
        node_key = f"n{nid}"
        if node_key not in config.NODE_PORTS:
            continue
            
        port = config.NODE_PORTS[node_key]
        channel = grpc.insecure_channel(f'localhost:{port}')
        nodes[nid] = banking_pb2_grpc.BankingServiceStub(channel)

    
    test_sets = parse_csv(csv_file)
    
    
    sorted_set_ids = sorted(test_sets.keys())
    if not sorted_set_ids:
        print("No sets found in CSV.")
        return

    for i, set_id in enumerate(sorted_set_ids):
        rows = test_sets[set_id]
        
        print(f"\n=======================================")
        print(f"   EXECUTING SET {set_id}")
        print(f"=======================================")
        
        
        metrics, access_patterns = process_set_transactions(nodes, rows)
        
        run_interactive_menu(nodes, metrics, access_patterns)
        
        
        if i < len(sorted_set_ids) - 1:
            print(f"\n   [System] Flushing Data for Next Set...")
            flush_system(nodes)
        else:
            print(f"\n   [System] Test Complete.")

def parse_csv(csv_file):
    """Reads the CSV and groups rows by Set Number."""
    sets = defaultdict(list)
    current_set = 0
    
    with open(csv_file, mode='r') as file:
        reader = csv.reader(file)
        try:
            header = next(reader)
        except: return sets
        
        for row in reader:
            if not row: continue
            
            if row[0]: 
                try:
                    current_set = int(row[0])
                except ValueError:
                    pass 
            
            sets[current_set].append(row)
    return sets

def process_set_transactions(nodes, rows):
    """Runs all transactions in a list of CSV rows and returns metrics."""
    start_time = time.time()
    tx_count = 0
    latency_sum = 0
    
    
    access_patterns = defaultdict(lambda: [0] * config.NUM_CLUSTERS)

    
    if rows and len(rows[0]) >= 3:
        live_nodes_str = rows[0][2].strip()
        if live_nodes_str and live_nodes_str.startswith("["):
            live_ids = set(map(int, re.findall(r'n(\d+)', live_nodes_str)))
            
            print(f"   [System] Enforcing Live Nodes: {sorted(list(live_ids))}")
            
            for nid in range(1, config.TOTAL_NODES + 1):
                if nid not in nodes: continue
                
                is_alive_target = (nid in live_ids)
                cmd_type = "RECOVER" if is_alive_target else "FAIL"
                
                try:
                    nodes[nid].SubmitTransaction(
                        banking_pb2.TransactionRequest(type=cmd_type), timeout=0.2
                    )
                except: 
                    pass 
            

            print("   [System] Waiting 3s for Leader Election...")
            time.sleep(3.0)
    

    for row in rows:
        cmd_orig = row[1]
        if not cmd_orig: continue 
        cmd = cmd_orig.strip().strip('"')
        
        
        if cmd.startswith("F(") or cmd.startswith("R("):
            target_node_str = cmd[2:-1]
            nid = config.NODE_IDS.get(target_node_str)
            
            if not nid or nid > config.TOTAL_NODES:
                print(f" > Skipping Command: {cmd} (Node not in config)")
                continue

            is_fail = cmd.startswith("F")
            type_str = "FAIL" if is_fail else "RECOVER"
            
            print(f" > Command: {type_str} Node {nid}")
            try: 
                nodes[nid].SubmitTransaction(banking_pb2.TransactionRequest(type=type_str), timeout=1.0)
            except: 
                pass
            continue

        
        clean_cmd = cmd.strip("()")
        parts = [x.strip() for x in clean_cmd.split(',')]
        
        tx_start_time = time.time()
        success = False
        
        
        if len(parts) == 1:
            s = int(parts[0])
            cluster_id = config.get_cluster_id(s)
            
            
            target_nodes = get_cluster_nodes_by_id(cluster_id)
            read_success = False
            
            for t_node in target_nodes:
                if t_node not in nodes: continue
                try:
                    resp = nodes[t_node].PrintBalance(banking_pb2.BalanceRequest(client_id=s), timeout=1.0)
                    if resp.balance != -1: 
                        print(f" > Balance ({s}): {resp.balance}")
                        read_success = True
                        if cluster_id < config.NUM_CLUSTERS:
                            access_patterns[s][cluster_id] += 1
                        break
                except:
                    pass
            
            if not read_success:
                print(f" > Balance ({s}): TIMEOUT/FAIL")

        
        elif len(parts) >= 3:
            s, r, amt = int(parts[0]), int(parts[1]), int(parts[2])
            
            is_intra = config.is_intra_shard(s, r)
            tx_type = "INTRA_TRANSFER" if is_intra else "CROSS_TRANSFER"
            
            consistency = "LINEARIZABLE"
            if len(parts) == 4: 
                consistency = parts[3].strip("'").strip('"')

            req = banking_pb2.TransactionRequest(
                type=tx_type, 
                sender_id=s, 
                receiver_id=r, 
                amount=amt, 
                set_id=1,
                target_node=consistency
            )
            print(f" > Transfer: {s}->{r} ({tx_type})")
            
            
            targets = get_cluster_nodes(s)
            processed = False
            
            
            for attempt in range(20): 
                for nid in targets:
                    if nid not in nodes: continue 
                    
                    try:
                        resp = nodes[nid].SubmitTransaction(req, timeout=2.0)
                        if resp.success:
                            print(f"   -> Success")
                            processed = True
                            success = True
                            
                            s_c, r_c = config.get_cluster_id(s), config.get_cluster_id(r)
                            if s_c != -1 and r_c != -1:
                                if s_c == r_c:
                                    access_patterns[s][s_c] += 1
                                    access_patterns[r][r_c] += 1
                                else:
                                    access_patterns[s][r_c] += 1
                                    access_patterns[r][s_c] += 1
                            break
                        else:
                            retryable = ["Not Leader", "Leader Ballot not initialized.", "Locked", "Sender Locked"]
                            if resp.message not in retryable:
                                print(f"   -> Failed: {resp.message}")
                                processed = True
                                break
                    except: 
                        pass
                if processed: break
                time.sleep(0.5)
            
            if not processed:
                print(f"   -> Transaction Timed Out (No Leader/Quorum Found)")
            
        if success:
            tx_count += 1
            latency_sum += (time.time() - tx_start_time)

    metrics = {
        'duration': time.time() - start_time,
        'count': tx_count,
        'latency': latency_sum
    }
    return metrics, access_patterns

def run_interactive_menu(nodes, metrics, access_patterns):
    """The Professor's Menu"""
    while True:
        print("\n--- MENU (Type command) ---")
        print("1. 'printdb'      : Dump all modified data")
        print("2. 'printview'    : Show Leader Election logs")
        print("3. 'performance'  : Show Performance Metrics")
        print("4. 'printreshard' : Show Optimization Plan")
        print("5. 'printbalance' : Check Balance of specific client")
        print("6. 'next'         : FLUSH and go to Next Set")
        
        try:
            choice = input("Enter command: ").strip().lower()
        except EOFError:
            break
        
        if choice == 'printdb':
            print_db_dump(nodes)
        elif choice == 'printview':
            print_view_logs(nodes)
        elif choice == 'performance':
            print_metrics(metrics)
        elif choice == 'printreshard':
            print_resharding_plan(access_patterns)
        elif choice == 'printbalance':
            run_print_balance_interactive(nodes)
        elif choice == 'next':
            break
        elif choice == 'exit':
            sys.exit(0)
        else:
            print("Unknown command.")

def run_print_balance_interactive(nodes):
    try:
        raw = input("Enter Client ID to check: ").strip()
        client_id = int(raw)
    except ValueError:
        print("Invalid ID.")
        return

    cluster_id = config.get_cluster_id(client_id)
    if cluster_id == -1:
        print("Invalid Client ID range.")
        return
        
    target_nodes = get_cluster_nodes_by_id(cluster_id)
    results = []
    
    for nid in target_nodes:
        if nid not in nodes:
            results.append(f"n{nid} : N/A")
            continue
            
        try:
            resp = nodes[nid].PrintBalance(banking_pb2.BalanceRequest(client_id=client_id), timeout=1.0)
            if resp.balance != -1:
                results.append(f"n{nid} : {resp.balance}")
            else:
                results.append(f"n{nid} : Err")
        except:
            results.append(f"n{nid} : DOWN")
            
    print(f"Output: {', '.join(results)}")

def flush_system(nodes):
    for nid in range(1, config.TOTAL_NODES + 1):
        if nid in nodes:
            try: nodes[nid].SubmitTransaction(banking_pb2.TransactionRequest(type="FLUSH"), timeout=0.5)
            except: pass 
    time.sleep(1)

def get_cluster_nodes(client_id):
    cid = config.get_cluster_id(client_id)
    if cid == -1: return []
    return get_cluster_nodes_by_id(cid)

def get_cluster_nodes_by_id(cluster_id):
    start_node = (cluster_id * config.NODES_PER_CLUSTER) + 1
    return [start_node + i for i in range(config.NODES_PER_CLUSTER)]

def print_metrics(metrics):
    duration = metrics['duration']
    tx_count = metrics['count']
    latency_sum = metrics['latency']
    throughput = tx_count / duration if duration > 0 else 0
    avg_latency = (latency_sum / tx_count) * 1000 if tx_count > 0 else 0
    
    print(f"\n--- Performance Metrics ---")
    print(f"   Total Time:  {duration:.2f}s")
    print(f"   Throughput:  {throughput:.2f} Tx/sec")
    print(f"   Avg Latency: {avg_latency:.2f} ms")

def print_db_dump(nodes):
    print(f"\n--- PrintDB: Modified Data ---")
    for nid in range(1, config.TOTAL_NODES + 1):
        if nid not in nodes: continue
        try:
            resp = nodes[nid].PrintDB(banking_pb2.Empty(), timeout=1.0)
            if resp.entries:
                items = [f"{e.client_id}:{e.balance}" for e in resp.entries]
                items.sort()
                print(f"   Node {nid}: {', '.join(items)}")
        except: pass

def print_view_logs(nodes):
    print(f"\n--- PrintView: Leader Election logs ---")
    found_logs = False
    for nid in range(1, config.TOTAL_NODES + 1):
        if nid not in nodes: continue
        try:
            resp = nodes[nid].PrintView(banking_pb2.Empty(), timeout=1.0)
            if resp.view_log:
                found_logs = True
                print(f"   Node {nid}:")
                for log in resp.view_log:
                    print(f"      {log}")
        except: pass
    
    if not found_logs:
        print("   (No new view messages)")

def print_resharding_plan(access_patterns):
    print(f"\n--- Resharding Optimization Plan ---")
    print("Format: (DataItemID, OldCluster, NewCluster)")
    moves_count = 0
    for client_id in sorted(access_patterns.keys()):
        counts = access_patterns[client_id]
        curr = config.get_cluster_id(client_id)
        if curr == -1: continue
        
        best_c = -1
        max_interactions = -1
        
        for c in range(config.NUM_CLUSTERS):
            if c != curr and counts[c] > max_interactions:
                max_interactions = counts[c]
                best_c = c
        
        if best_c != -1 and max_interactions > counts[curr]:
             print(f"   ({client_id}, C{curr + 1}, C{best_c + 1})")
             moves_count += 1
             
    if moves_count == 0: print("   No moves recommended.")
    else: print(f"   Total proposed moves: {moves_count}")

if __name__ == '__main__':
    if len(sys.argv) > 1:
        run_test(sys.argv[1])
    else:
        run_test('sampletestcases.csv')