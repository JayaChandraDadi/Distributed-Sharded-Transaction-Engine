import grpc
from concurrent import futures
import time
import sys
import threading
import sqlite3
import os
import json 
import random 
import queue 


import banking_pb2
import banking_pb2_grpc
import config



BATCH_INTERVAL = 0.005  
MAX_BATCH_SIZE = 100    



ELECTION_TIMEOUT_MIN = 4.0 
ELECTION_TIMEOUT_MAX = 8.0
HEARTBEAT_INTERVAL = 0.5



class LockManager:
    def __init__(self):
        self.locked_items = set()
        self.lock = threading.Lock()

    def acquire(self, items):
        """
        Attempts to acquire locks for a list of items (Client IDs).
        Returns True if successful, False if any item is already locked.
        """
        if not isinstance(items, list):
            items = [items]
            
        with self.lock:

            for item in items:
                if item in self.locked_items:
                    return False
            
            for item in items:
                self.locked_items.add(item)
            return True

    def release(self, items):
        """Releases locks for the specified items."""
        if not isinstance(items, list):
            items = [items]
            
        with self.lock:
            for item in items:
                self.locked_items.discard(item)

    def clear(self):
        """Clears all locks (used during Flush)."""
        with self.lock:
            self.locked_items.clear()



class BankingNode(banking_pb2_grpc.BankingServiceServicer):
    def __init__(self, node_id):
        self.node_id = node_id
        self.cluster_id = config.get_node_cluster(node_id)
        
        
        node_key = f"n{node_id}"
        if node_key in config.NODE_PORTS:
            self.port = config.NODE_PORTS[node_key]
        else:
            
            self.port = 50050 + node_id

        
        self.cluster_peers = [] 
        self.remote_leaders = {} 
        
       
        self.is_alive = True
        self.db_lock = threading.RLock() 
        
        
        self.db_file = f"node_{self.node_id}.db"
        self.db_conn = self.get_db_connection()
        
        
        self.lock_manager = LockManager()
        
        
        self.is_leader = False 
        self.leader_id = -1
        self.view_log = [] 

        
        self.request_queue = queue.Queue()
        self.batch_stop_event = threading.Event()

        
        self.last_heartbeat_time = time.time()
        self.current_election_timeout = random.uniform(ELECTION_TIMEOUT_MIN, ELECTION_TIMEOUT_MAX)
        self.stop_event = threading.Event()
        
        
        self.initialize_db_schema()
        self.initialize_shard()
        
        is_default_leader = ((self.node_id - 1) % config.NODES_PER_CLUSTER == 0)

        if is_default_leader:
            self.set_paxos_state('current_ballot', 1) 
            self.is_leader = True
            self.leader_id = self.node_id
            self.start_background_threads()
        else:
            self.last_heartbeat_time = time.time() + random.uniform(2.0, 4.0)
            
            self.election_thread = threading.Thread(target=self.run_election_monitor)
            self.election_thread.daemon = True
            self.election_thread.start()

        print(f"[Node {self.node_id}] Started in Cluster {self.cluster_id}. Leader: {self.is_leader} (ID: {self.leader_id})")

    def start_background_threads(self):
        """Starts all background workers including Heartbeat, Election, and Batch Processor."""
        # 1. Heartbeat Thread
        self.heartbeat_thread = threading.Thread(target=self.run_heartbeat_loop)
        self.heartbeat_thread.daemon = True
        self.heartbeat_thread.start()
        
        # 2. Election Monitor
        self.election_thread = threading.Thread(target=self.run_election_monitor)
        self.election_thread.daemon = True
        self.election_thread.start()

        # 3. Batch Processor (Step 3 Bonus)
        self.batch_thread = threading.Thread(target=self.run_batch_processor)
        self.batch_thread.daemon = True
        self.batch_thread.start()

    
    def get_db_connection(self):
        return sqlite3.connect(self.db_file, check_same_thread=False)

    def initialize_db_schema(self):
        with self.db_lock:
            cursor = self.db_conn.cursor() 
            
            
            cursor.execute("PRAGMA synchronous = OFF") 
            cursor.execute("PRAGMA journal_mode = MEMORY") 

            cursor.execute('''
                CREATE TABLE IF NOT EXISTS datastore (
                    client_id INTEGER PRIMARY KEY,
                    balance INTEGER
                )
            ''')
            cursor.execute('''
                CREATE TABLE IF NOT EXISTS paxos_log (
                    seq_num INTEGER PRIMARY KEY,
                    ballot INTEGER,
                    log_type TEXT,
                    tx_type TEXT,
                    tx_sender INTEGER,
                    tx_receiver INTEGER,
                    tx_amount INTEGER,
                    tx_id TEXT
                )
            ''')
            cursor.execute('''
                CREATE TABLE IF NOT EXISTS wal_log (
                    tx_id TEXT,
                    client_id INTEGER,
                    old_balance INTEGER,
                    PRIMARY KEY(tx_id, client_id)
                )
            ''')
            cursor.execute('''
                CREATE TABLE IF NOT EXISTS state (
                    key TEXT PRIMARY KEY,
                    value INTEGER
                )
            ''')
            cursor.execute("INSERT OR IGNORE INTO state (key, value) VALUES ('next_sequence_num', 1)")
            cursor.execute("INSERT OR IGNORE INTO state (key, value) VALUES ('current_ballot', 0)")
            self.db_conn.commit()
    
    def get_paxos_state(self, key):
        with self.db_lock:
            cursor = self.db_conn.cursor()
            cursor.execute("SELECT value FROM state WHERE key = ?", (key,))
            result = cursor.fetchone()
            return result[0] if result else 0

    def set_paxos_state(self, key, value):
        with self.db_lock:
            cursor = self.db_conn.cursor()
            cursor.execute("UPDATE state SET value = ? WHERE key = ?", (value, key))
            self.db_conn.commit()

    def initialize_shard(self):
        with self.db_lock:
            cursor = self.db_conn.cursor() 
            cursor.execute("DELETE FROM datastore")
            cursor.execute("DELETE FROM paxos_log")
            cursor.execute("DELETE FROM wal_log")
            self.lock_manager.clear()
            
            cursor.execute("INSERT OR REPLACE INTO state (key, value) VALUES ('next_sequence_num', 1)")
            
            is_default_leader = ((self.node_id - 1) % config.NODES_PER_CLUSTER == 0)

            if is_default_leader:
                cursor.execute("INSERT OR REPLACE INTO state (key, value) VALUES ('current_ballot', 1)")
                self.is_leader = True
                self.leader_id = self.node_id
            else:
                cursor.execute("INSERT OR REPLACE INTO state (key, value) VALUES ('current_ballot', 0)")
                self.is_leader = False
                self.leader_id = -1
            
            self.view_log = []

            # Dynamic Sharding Calculation
            start_id = (self.cluster_id * config.ITEMS_PER_SHARD) + 1
            end_id = (self.cluster_id + 1) * config.ITEMS_PER_SHARD
            
            if end_id > config.TOTAL_DATA_ITEMS:
                end_id = config.TOTAL_DATA_ITEMS
                
            balance_data = []
            for i in range(start_id, end_id + 1):
                balance_data.append((i, config.INITIAL_BALANCE))
            
            cursor.executemany(
                "INSERT INTO datastore (client_id, balance) VALUES (?, ?)", balance_data
            )
            self.db_conn.commit()

    
   
    def connect_to_peers(self):
        if self.cluster_peers: return
        
        start_node = (self.cluster_id * config.NODES_PER_CLUSTER) + 1
        end_node = start_node + config.NODES_PER_CLUSTER
        
        my_cluster_nodes = list(range(start_node, end_node))
        
        for nid in my_cluster_nodes:
            if nid == self.node_id: continue
            
            port = config.NODE_PORTS.get(f"n{nid}", 50050 + nid)
            channel = grpc.insecure_channel(f'localhost:{port}')
            self.cluster_peers.append((nid, banking_pb2_grpc.BankingServiceStub(channel)))

    def get_remote_leader(self, target_cluster_id):
        if target_cluster_id in self.remote_leaders:
            return self.remote_leaders[target_cluster_id]
        
        target_node = (target_cluster_id * config.NODES_PER_CLUSTER) + 1
        port = config.NODE_PORTS.get(f"n{target_node}", 50050 + target_node)
        
        channel = grpc.insecure_channel(f'localhost:{port}')
        stub = banking_pb2_grpc.BankingServiceStub(channel)
        self.remote_leaders[target_cluster_id] = stub
        return stub
    
    
    
  
    def get_balance(self, client_id):
        with self.db_lock:
            cursor = self.db_conn.cursor()
            cursor.execute("SELECT balance FROM datastore WHERE client_id = ?", (client_id,))
            result = cursor.fetchone()
            return result[0] if result else 0

    def update_balance(self, client_id, amount):
        with self.db_lock:
            cursor = self.db_conn.cursor()
            cursor.execute(
                "UPDATE datastore SET balance = balance + ? WHERE client_id = ?", 
                (amount, client_id)
            )
            self.db_conn.commit()

    def log_wal_entry(self, tx_id, client_id):
        with self.db_lock:
            current_bal = self.get_balance(client_id)
            cursor = self.db_conn.cursor()
            cursor.execute(
                "INSERT OR REPLACE INTO wal_log (tx_id, client_id, old_balance) VALUES (?, ?, ?)",
                (str(tx_id), client_id, current_bal)
            )
            self.db_conn.commit()

    def clear_wal_entry(self, tx_id):
        with self.db_lock:
            cursor = self.db_conn.cursor()
            cursor.execute("DELETE FROM wal_log WHERE tx_id = ?", (str(tx_id),))
            self.db_conn.commit()

    def undo_2pc(self, tx_id):
        with self.db_lock:
            cursor = self.db_conn.cursor()
            cursor.execute("SELECT client_id, old_balance FROM wal_log WHERE tx_id = ?", (str(tx_id),))
            result = cursor.fetchone()
            if result:
                client_id, old_balance = result
                cursor.execute("UPDATE datastore SET balance = ? WHERE client_id = ?", (old_balance, client_id))
                self.db_conn.commit()
                print(f"[Node {self.node_id}] UNDO 2PC: Reverted {client_id} to {old_balance}")
            self.clear_wal_entry(tx_id)
            
    
    # LEADER ELECTION LOGIC
   
    def run_election_monitor(self):
        """Monitor heartbeats and trigger election if leader dies."""
        while not self.stop_event.is_set():
            if not self.is_alive:
                time.sleep(0.1)
                continue
                
            if self.is_leader:
                time.sleep(0.1)
                continue

            # Check timeout
            elapsed = time.time() - self.last_heartbeat_time
            if elapsed > self.current_election_timeout:
                self.start_election()
                # RESET TIMER
                self.last_heartbeat_time = time.time()
                self.current_election_timeout = random.uniform(ELECTION_TIMEOUT_MIN, ELECTION_TIMEOUT_MAX)
            
            time.sleep(0.1)

    def run_heartbeat_loop(self):
        """Leaders run this loop to send heartbeats."""
        while not self.stop_event.is_set():
            if not self.is_alive:
                time.sleep(0.1)
                continue
            
            if self.is_leader:
                self.send_heartbeat()
                time.sleep(HEARTBEAT_INTERVAL)
            else:
                time.sleep(0.1)

    def send_heartbeat(self):
        if not self.is_alive: return 
        self.connect_to_peers()
        current_ballot = self.get_paxos_state('current_ballot')

        paxos_msg = banking_pb2.PaxosMessage(
            type="HEARTBEAT", 
            ballot_num=current_ballot, 
            sender_id=self.node_id,
            value=banking_pb2.TransactionRequest(type="NOOP"),
            log_type="NOOP"
        )
        
        step_down_needed = False
        highest_seen_ballot = current_ballot

        for peer_id, peer_stub in self.cluster_peers:
            try:
                resp = peer_stub.PaxosAccept(paxos_msg, timeout=0.2)
                if not resp.ack:
                    if resp.highest_ballot > highest_seen_ballot:
                        highest_seen_ballot = resp.highest_ballot
                        step_down_needed = True
            except:
                pass
        
        if step_down_needed:
            print(f"[Node {self.node_id}] Stepping down. Seen higher ballot {highest_seen_ballot}")
            with self.db_lock:
                self.set_paxos_state('current_ballot', highest_seen_ballot)
                self.is_leader = False
                self.leader_id = -1 

    def start_election(self):
        if not self.is_alive: return
        self.connect_to_peers()
        
        with self.db_lock:
            new_ballot = self.get_paxos_state('current_ballot') + 1
            self.set_paxos_state('current_ballot', new_ballot)
            self.is_leader = False
            self.leader_id = -1
        
        prepare_msg = banking_pb2.PaxosMessage(
            type="PREPARE",
            ballot_num=new_ballot,
            sender_id=self.node_id
        )
        
        promise_count = 1 
        
        for peer_id, peer_stub in self.cluster_peers:
            try:
                resp = peer_stub.PaxosPropose(prepare_msg, timeout=0.5)
                if resp.ack:
                    promise_count += 1
                else:
                    if resp.highest_ballot > new_ballot:
                        with self.db_lock:
                            self.set_paxos_state('current_ballot', resp.highest_ballot)
                        return # Stop election immediately
            except:
                pass

        # Majority check: (N // 2) + 1
        majority = (config.NODES_PER_CLUSTER // 2) + 1
        if promise_count >= majority:
            self.elect_leader(new_ballot, self.node_id)

    def elect_leader(self, new_ballot, new_leader_id):
        if new_ballot >= self.get_paxos_state('current_ballot'):
            self.set_paxos_state('current_ballot', new_ballot)
            self.is_leader = (self.node_id == new_leader_id)
            self.leader_id = new_leader_id
            
            self.view_log.append(f"View {new_ballot}: Node {new_leader_id} elected.")
            print(f"[Node {self.node_id}] NEW LEADER ELECTED: Node {new_leader_id}, Ballot {new_ballot}")
            
            # Start heartbeat loop 
            if self.is_leader:
                threading.Thread(target=self.send_heartbeat).start()
                self.start_background_threads()

    

    def PaxosPropose(self, request, context):
        if not self.is_alive:
            context.abort(grpc.StatusCode.UNAVAILABLE, "Node is down")
            return banking_pb2.PaxosResponse()

        self.last_heartbeat_time = time.time()
        
        with self.db_lock:
            current_ballot = self.get_paxos_state('current_ballot')
        
            if request.ballot_num > current_ballot:
                self.set_paxos_state('current_ballot', request.ballot_num)
                self.is_leader = False 
                self.leader_id = request.sender_id
                return banking_pb2.PaxosResponse(ack=True, highest_ballot=0, highest_sequence=0)
            else:
                return banking_pb2.PaxosResponse(ack=False, highest_ballot=current_ballot)

    def PaxosAccept(self, request, context):
        if not self.is_alive:
            context.abort(grpc.StatusCode.UNAVAILABLE, "Node is down")
            return banking_pb2.PaxosResponse()
        
        self.last_heartbeat_time = time.time() 
        
        with self.db_lock:
            current_ballot = self.get_paxos_state('current_ballot')
        
            if request.ballot_num >= current_ballot:
                if request.ballot_num > current_ballot:
                    self.set_paxos_state('current_ballot', request.ballot_num)
                    self.is_leader = False
                    self.leader_id = request.sender_id
                
                if request.log_type != "NOOP":
                    tx = request.value
                    
                
                    self.apply_log_entry(tx, request.log_type)

                return banking_pb2.PaxosResponse(ack=True)
            else:
                return banking_pb2.PaxosResponse(ack=False, highest_ballot=current_ballot)

    def PaxosDecide(self, request, context):
        return banking_pb2.Empty()

    
    
    def run_batch_processor(self):
        """Background thread to process groups of requests."""
        while not self.batch_stop_event.is_set():
            batch = []
            try:
                
                req_data = self.request_queue.get(timeout=BATCH_INTERVAL)
                batch.append(req_data)
                
                
                while len(batch) < MAX_BATCH_SIZE:
                    try:
                        req_data = self.request_queue.get_nowait()
                        batch.append(req_data)
                    except queue.Empty:
                        break
            except queue.Empty:
                continue

            
            if batch:
                for req, event, result_dict in batch:
                    
                    s, amt = req.sender_id, req.amount
                    
                    if req.type == "INTRA_TRANSFER":
                        
                       
                        with self.db_lock:
                            current_bal = self.get_balance(s)
                            if current_bal < amt:
                                result_dict['success'] = False
                                result_dict['message'] = "Insufficient Funds"
                                event.set()
                                continue
                    
                    if self.run_paxos(req, "STANDARD"):
                        result_dict['success'] = True
                        result_dict['message'] = "Executed"
                    else:
                        result_dict['success'] = False
                        result_dict['message'] = "Paxos Failed"
                    
                    event.set()

    def run_paxos(self, value, log_type="STANDARD"):
        if not self.is_alive: return False

        with self.db_lock:
            seq_num = self.get_paxos_state('next_sequence_num')
            self.set_paxos_state('next_sequence_num', seq_num + 1)
            ballot = self.get_paxos_state('current_ballot')

            if ballot == 0:
                print(f"[Node {self.node_id}] WARNING: Cannot propose with Ballot 0.")
                return False
            
            

        paxos_msg = banking_pb2.PaxosMessage(
            type="ACCEPT",
            ballot_num=ballot, 
            sequence_num=seq_num,
            sender_id=self.node_id,
            value=value,
            log_type=log_type
        )

        ack_count = 1 
        for peer_id, peer_stub in self.cluster_peers:
            try:
                resp = peer_stub.PaxosAccept(paxos_msg, timeout=2.0) 
                if resp.ack: ack_count += 1
            except: 
                pass
        
        # Majority check
        majority = (config.NODES_PER_CLUSTER // 2) + 1
        
        if ack_count >= majority:
            self.apply_log_entry(value, log_type)
            return True
            
        return False

    # CLIENT INTERFACE
    
    def PrintBalance(self, request, context):
        if config.get_cluster_id(request.client_id) != self.cluster_id:
            return banking_pb2.BalanceResponse(node_id=self.node_id, balance=-1)
        
        with self.db_lock:
            bal = self.get_balance(request.client_id)
            
        return banking_pb2.BalanceResponse(node_id=self.node_id, balance=bal)

    def PrintDB(self, request, context):
        modified_entries = []
        with self.db_lock:
            cursor = self.db_conn.cursor()
            cursor.execute("SELECT client_id, balance FROM datastore WHERE balance != ?", (config.INITIAL_BALANCE,))
            results = cursor.fetchall()
            for cid, bal in results:
                modified_entries.append(banking_pb2.DatastoreEntry(client_id=cid, balance=bal))
        
        return banking_pb2.DatastoreResponse(node_id=self.node_id, entries=modified_entries)

    def PrintView(self, request, context):
        return banking_pb2.ViewResponse(node_id=self.node_id, view_log=self.view_log)

    
    def SubmitTransaction(self, request, context):
        # 1. Admin Commands
        if request.type in ["FAIL", "RECOVER", "FLUSH"]:
            return self.handle_admin_cmd(request)
        
        # 2. Validity Check
        if not self.is_alive:
            context.abort(grpc.StatusCode.UNAVAILABLE, "Node is down.")
            return banking_pb2.TransactionResponse()

        if not self.is_leader or self.leader_id != self.node_id:
            return banking_pb2.TransactionResponse(success=False, message="Not Leader")
        
        if self.get_paxos_state('current_ballot') == 0:
             return banking_pb2.TransactionResponse(success=False, message="Leader Ballot not initialized.")

        self.connect_to_peers()
        consistency_level = request.target_node 

        # 3. EVENTUAL CONSISTENCY 
        if consistency_level == "EVENTUAL" and request.type in ["INTRA_TRANSFER", "CROSS_TRANSFER"]:
            print(f"[Leader] Async ({consistency_level}) Request: {request.sender_id}->{request.receiver_id}")
            self.request_queue.put((request, threading.Event(), {}))
            return banking_pb2.TransactionResponse(success=True, message="Accepted (Async)")

        # 4. BATCHED LINEARIZABLE 
        if consistency_level == "LINEARIZABLE" and request.type == "INTRA_TRANSFER":
            event = threading.Event()
            result = {}
            self.request_queue.put((request, event, result))
            
            
            event.wait(timeout=5.0)
            if result.get('success'):
                return banking_pb2.TransactionResponse(success=True, message="Executed")
            return banking_pb2.TransactionResponse(success=False, message=result.get('message', "Failed"))

        # 5. STANDARD / LEGACY EXECUTION 
        return self.process_transfer_sync(request)

    def handle_admin_cmd(self, request):
        if request.type == "FAIL": 
            self.is_alive = False
            print(f"[Node {self.node_id}] FAILED. Stopping operations.")
        elif request.type == "RECOVER": 
            
            if self.is_alive:
                return banking_pb2.TransactionResponse(success=True)
                
            self.is_alive = True
            self.is_leader = False
            self.leader_id = -1
            self.last_heartbeat_time = time.time() + 2.0
            print(f"[Node {self.node_id}] RECOVERED. Resuming operations.")
        elif request.type == "FLUSH": 
            self.is_alive = True
            self.last_heartbeat_time = time.time()
            self.initialize_shard()
            print(f"[Node {self.node_id}] FLUSHING STATE.")
        return banking_pb2.TransactionResponse(success=True)

    def process_transfer_sync(self, request):
        """Standard, non-batched synchronous processing logic."""
        s, r, amt = request.sender_id, request.receiver_id, request.amount
        
        # CASE 1: INTRA-SHARD TRANSACTION
        if request.type == "INTRA_TRANSFER":
            if config.get_cluster_id(s) != self.cluster_id:
                return banking_pb2.TransactionResponse(success=False, message="Intra-Shard TX sent to wrong cluster.")

            with self.db_lock:
                if self.get_balance(s) < amt:
                    return banking_pb2.TransactionResponse(success=False, message="Insufficient Funds")
            
            if not self.lock_manager.acquire([s, r]):
                return banking_pb2.TransactionResponse(success=False, message="Locked")
            
            if self.run_paxos(request, "STANDARD"):
                print(f"[Leader] Intra-Shard Executing {s}->{r}")
                self.lock_manager.release([s, r])
                return banking_pb2.TransactionResponse(success=True, message="Executed")
            else:
                self.lock_manager.release([s, r])
                return banking_pb2.TransactionResponse(success=False, message="Paxos Failed")

        # CASE 2: CROSS-SHARD TRANSACTION (COORDINATOR)
        elif request.type == "CROSS_TRANSFER":
            print(f"[Coordinator] Starting Cross-Shard Tx: {s} -> {r}")
            
            if config.get_cluster_id(s) != self.cluster_id:
                return banking_pb2.TransactionResponse(success=False, message="Cross-Shard TX sent to non-coordinator cluster.")
            
            with self.db_lock:
                if self.get_balance(s) < amt:
                    return banking_pb2.TransactionResponse(success=False, message="Insufficient Funds")
            
            if not self.lock_manager.acquire([s]):
                return banking_pb2.TransactionResponse(success=False, message="Sender Locked")

            if not self.run_paxos(request, "2PC_PREPARE"):
                self.lock_manager.release([s])
                return banking_pb2.TransactionResponse(success=False, message="Coord Paxos Failed (Prepare)")

            remote_cluster = config.get_cluster_id(r)
            remote_stub = self.get_remote_leader(remote_cluster)
            
            prepare_req = banking_pb2.TwoPCRequest(
                transaction_id=request.set_id,
                sender_cluster=self.cluster_id,
                tx=request
            )
            
            vote = False
            try:
                resp = remote_stub.TwoPCPrepare(prepare_req, timeout=3.0)
                vote = resp.vote_yes
            except grpc.RpcError:
                print(f"[Coordinator] Remote RPC Failed (Timeout/Participant Down)")
                vote = False

            if vote:
                self.log_wal_entry(request.set_id, s)
                self.run_paxos(request, "2PC_COMMIT")
                print(f"   -> [Coord] Committed. {s} New Bal: {self.get_balance(s)}")
                try: remote_stub.TwoPCCommit(prepare_req)
                except: pass
                self.clear_wal_entry(request.set_id)
                self.lock_manager.release([s])
                return banking_pb2.TransactionResponse(success=True, message="Cross-Shard Committed")
            else:
                self.run_paxos(request, "2PC_ABORT")
                try: remote_stub.TwoPCAbort(prepare_req)
                except: pass 
                self.lock_manager.release([s])
                return banking_pb2.TransactionResponse(success=False, message="Cross-Shard Aborted")

        else:
            return banking_pb2.TransactionResponse(success=False, message="Invalid transaction type.")

    def apply_log_entry(self, tx, log_type):
        s, r, amt = tx.sender_id, tx.receiver_id, tx.amount
        if log_type == "STANDARD":
            if config.is_intra_shard(s, r) and self.cluster_id == config.get_cluster_id(s):
                self.execute_intra_shard(s, r, amt)
        elif log_type == "2PC_COMMIT":
            if config.get_cluster_id(s) == self.cluster_id:
                self.update_balance(s, -amt)
            elif config.get_cluster_id(r) == self.cluster_id:
                self.update_balance(r, amt)
        
    def execute_intra_shard(self, s, r, amt):
        self.update_balance(s, -amt)
        self.update_balance(r, amt)

    # 2PC PARTICIPANT METHODS 
    def TwoPCPrepare(self, request, context):
        if not self.is_alive or not self.is_leader: return banking_pb2.TwoPCResponse(vote_yes=False)
        r = request.tx.receiver_id
        if not self.lock_manager.acquire([r]): return banking_pb2.TwoPCResponse(vote_yes=False)
        if not self.run_paxos(request.tx, "2PC_PREPARE"): 
            self.lock_manager.release([r]); return banking_pb2.TwoPCResponse(vote_yes=False)
        return banking_pb2.TwoPCResponse(vote_yes=True)

    def TwoPCCommit(self, request, context):
        if not self.is_alive or not self.is_leader: return banking_pb2.TwoPCResponse(vote_yes=False)
        self.run_paxos(request.tx, "2PC_COMMIT")
        self.lock_manager.release([request.tx.receiver_id])
        return banking_pb2.TwoPCResponse(vote_yes=True)

    def TwoPCAbort(self, request, context):
        if not self.is_alive or not self.is_leader: return banking_pb2.TwoPCResponse(vote_yes=False)
        self.run_paxos(request.tx, "2PC_ABORT")
        self.lock_manager.release([request.tx.receiver_id])
        return banking_pb2.TwoPCResponse(vote_yes=True)

def serve(node_id):
    
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=200)) 
    node_service = BankingNode(node_id)
    banking_pb2_grpc.add_BankingServiceServicer_to_server(node_service, server)
    port = node_service.port 
    server.add_insecure_port(f'[::]:{port}')
    server.start()
    print(f"Server started on port {port}")
    try:
        while True: time.sleep(86400)
    except KeyboardInterrupt:
        server.stop(0)
        db_file = f"node_{node_id}.db"
        if os.path.exists(db_file):
            print(f"Cleaning up {db_file}")
            os.remove(db_file)

if __name__ == '__main__':
    node_id = int(sys.argv[1]) if len(sys.argv) > 1 else 1
    serve(node_id)