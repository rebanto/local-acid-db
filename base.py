import sys
import time
import random
import threading
from xmlrpc.server import SimpleXMLRPCServer
from xmlrpc.client import ServerProxy

class BaseDatabaseServer:
    def __init__(self):
        if (len(sys.argv) != 4):
            print("usage: python base.py <local_port> <peer_port1> <peer_port2>")
            sys.exit(1)
        
        self.local_port = int(sys.argv[1])
        self.peer_ports = [int(sys.argv[2]), int(sys.argv[3])]

        self.db = {}
        self.lock = threading.Lock()

    def start_server(self):
        self.rpc_server = SimpleXMLRPCServer(("localhost", self.local_port), allow_none=True, logRequests=False)
        self.rpc_server.register_function(self.receive_propagate, "receive_propagate")
        self.rpc_server.register_function(self.receive_read_all, "receive_read_all")

        server_thread = threading.Thread(target=self.rpc_server.serve_forever, daemon=True)
        server_thread.start()

    def receive_propagate(self, key, value, timestamp):
        if random.random() < 0.2:
            print(f"network friction simulated for key '{key}'")
            return False
        
        with self.lock:
            if key in self.db and self.db[key]['timestamp'] >= timestamp:
                print(f"ignored older write for key '{key}'")
                return True
            
            self.db[key] = {'value': value, 'timestamp': timestamp}
            print(f"successfully synchronized -> {key}: {value}")
            return True

    def receive_read_all(self):
        with self.lock:
            return dict(self.db)
    
    def coordinate_write(self, key, value, timestamp):
        with self.lock:
            if key in self.db and self.db[key]['timestamp'] >= timestamp:
                print(f"ignored older or duplicate write for key '{key}'")
                return True

            self.db[key] = {'value': value, 'timestamp': timestamp}
            print(f"key '{key}' set to {value} locally.")

        replication_thread = threading.Thread(target=self._bg_replicate, args=(key, value, timestamp), daemon=True)
        replication_thread.start()

        return True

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
                print(f"failed to fetch snapshot from peer on port {port}: {e}")
        
        if len(datasets) < 2:
            print("read Quorum FAILED. node isolated from network majority.")
            return None
        
        all_keys = set().union(*datasets)
        
        for key in all_keys:
            latest_entry = None
            for db in datasets:
                if key in db:
                    if latest_entry is None or db[key]['timestamp'] > latest_entry['timestamp']:
                        latest_entry = db[key]

            if latest_entry:
                reconciled_db[key] = latest_entry
                
        print(f"unified state resolved across {len(datasets)} nodes.")
        return reconciled_db

    def _bg_replicate(self, key, value, timestamp):
        remaining_peers = list(self.peer_ports)
        print(f"async propagation active for key '{key}' -> targets: {remaining_peers}")

        while remaining_peers:
            for port in list(remaining_peers):
                try:
                    peer = ServerProxy(f"http://localhost:{port}")
                    success = peer.receive_propagate(key, value, timestamp)
                    
                    if success:
                        print(f"peer on port {port} caught up for '{key}'")
                        remaining_peers.remove(port)
                    else:
                        print(f"peer on port {port} dropped packet. Retrying.")
                        
                except Exception as e:
                    print(f"peer on port {port} offline. Error: {e}")

            if remaining_peers:
                time.sleep(1)

        print(f"asynchronous propagation complete for key '{key}'. All nodes convergent.")

    def run_client(self):
        time.sleep(3)
        
        while True:
            time.sleep(2)
            operation = random.choice(['write', 'read'])
            
            if operation == 'read':
                self.coordinate_read_all()
            elif operation == 'write':
                key = random.choice(['a', 'b', 'c', 'd', 'e'])
                value = random.randint(0, 99)
                timestamp = time.time()
                self.coordinate_write(key, value, timestamp)

if __name__ == "__main__":
    server_instance = BaseDatabaseServer()
    server_instance.start_server()
    
    client_thread = threading.Thread(target=server_instance.run_client, daemon=True)
    client_thread.start()
    
    while True:
        time.sleep(1)
