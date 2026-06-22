import sys
import time
import random
import threading
from xmlrpc.server import SimpleXMLRPCServer
from xmlrpc.client import ServerProxy

class AcidDatabaseServer:
    def __init__(self):
        if (len(sys.argv) != 4):
            print("Usage: python acid.py <local_port> <peer_port1> <peer_port2>")
            sys.exit(1)
        
        self.local_port = int(sys.argv[1])
        self.peer_ports = [int(sys.argv[2]), int(sys.argv[3])]

        self.db = {}
        
        self.pending_transactions = {} 
        self.lock = threading.Lock()

    def start_server(self):
        self.rpc_server = SimpleXMLRPCServer(("localhost", self.local_port), allow_none=True)

        self.rpc_server.register_function(self.receive_write, "receive_write")
        self.rpc_server.register_function(self.receive_commit, "receive_commit")
        self.rpc_server.register_function(self.receive_abort, "receive_abort")
        self.rpc_server.register_function(self.receive_read_all, "receive_read_all")

        server_thread = threading.Thread(target=self.rpc_server.serve_forever, daemon=True)
        server_thread.start()

    def receive_write(self, key, value, timestamp):
        if random.random() < 0.2:
            print(f"write request for '{key}' rejected (simulated 20% failure)")
            return False

        with self.lock:
            if key in self.db and self.db[key]['timestamp'] >= timestamp:
                print(f"ignored older write proposal for key '{key}'")
                return True 

            tx_id = f"{key}_{timestamp}"
            self.pending_transactions[tx_id] = {'value': value, 'timestamp': timestamp}
            print(f"staged update in pending storage -> {key}: {value}")
            return True

    def receive_commit(self, key, timestamp):
        tx_id = f"{key}_{timestamp}"
        with self.lock:
            if tx_id in self.pending_transactions:
                self.db[key] = self.pending_transactions[tx_id]
                del self.pending_transactions[tx_id]
                print(f"[COMMIT] successfully applied to main DB -> {key}: {self.db[key]}")
                return True
        return False

    def receive_abort(self, key, timestamp):
        tx_id = f"{key}_{timestamp}"
        with self.lock:
            if tx_id in self.pending_transactions:
                del self.pending_transactions[tx_id]
                print(f"[ABORT] cleared pending transaction for '{key}'")
                return True
        return False
    
    def receive_read_all(self):
        with self.lock:
            return dict(self.db)
    
    def coordinate_write(self, key, value, timestamp):
        successes = 0 
        
        if self.receive_write(key, value, timestamp):
            successes += 1
        
        for port in self.peer_ports:
            try:
                peer = ServerProxy(f"http://localhost:{port}")
                if peer.receive_write(key, value, timestamp):
                    successes += 1
            except Exception as e:
                print(f"peer on port {port} unavailable during prepare: {e}")
        
        if successes >= 2:
            print(f"quorum achieved ({successes}/3). broadcasting COMMIT..")
            
            self.receive_commit(key, timestamp)
            for port in self.peer_ports:
                try:
                    peer = ServerProxy(f"http://localhost:{port}")
                    peer.receive_commit(key, timestamp)
                except Exception:
                    pass
            return True
        else:
            print(f"quorum FAILED ({successes}/3). Broadcasting ABORT...")
            
            self.receive_abort(key, timestamp)
            for port in self.peer_ports:
                try:
                    peer = ServerProxy(f"http://localhost:{port}")
                    peer.receive_abort(key, timestamp)
                except Exception:
                    pass
            return False

    def coordinate_read_all(self):
        datasets = []
        reconciled_db = {}
        
        with self.lock:
            datasets.append(dict(self.db))
        
        for port in self.peer_ports:
            try:
                peer = ServerProxy(f"http://localhost:{port}")
                peer_db = peer.receive_read_all()
                if peer_db is not None:
                    datasets.append(peer_db)
            except Exception as e:
                print(f"read failed from peer on port {port}: {e}")
                
        if len(datasets) < 2:
            print("read Quorum FAILED. not enough nodes online.")
            return None
        
        all_keys = set()
        for db in datasets:
            all_keys.update(db.keys())
        
        for key in all_keys:
            latest_entry = None
            for db in datasets:
                if key in db:
                    if latest_entry is None or db[key]['timestamp'] > latest_entry['timestamp']:
                        latest_entry = db[key]
                        
            if latest_entry:
                reconciled_db[key] = latest_entry['value']
                
        print(f"consistent read result: {reconciled_db}")
        return reconciled_db

    def run_client(self):
        print("background client simulation started...")
        time.sleep(3)
        
        while True:
            time.sleep(2)
            operation = random.choice(['write', 'read'])
            
            if operation == 'read':
                print("\n[client] --- triggering Quorum Read ---")
                self.coordinate_read_all()
            elif operation == 'write':
                key = random.choice(['a', 'b', 'c', 'd', 'e'])
                value = random.randint(0, 99)
                timestamp = time.time()
                
                print(f"\n[client] --- triggering Quorum Write ({key}={value}) ---")
                self.coordinate_write(key, value, timestamp)

if __name__ == "__main__":
    server_instance = AcidDatabaseServer()
    server_instance.start_server()
    
    client_thread = threading.Thread(target=server_instance.run_client, daemon=True)
    client_thread.start()
    
    while True:
        time.sleep(1)
