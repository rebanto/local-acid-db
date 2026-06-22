import sys
import time
import threading
from xmlrpc.server import SimpleXMLRPCServer

class AcidDatabaseServer:
    def __init__(self):
        if (len(sys.argv) != 4):
            print("Usage: python acid.py <local_port> <peer_port1> <peer_port2>")
            sys.exit(1)
        
        self.local_port = int(sys.argv[1])
        self.peer_ports = [int(sys.argv[2]), int(sys.argv[3])]

        self.db = {}
        self.lock = threading.Lock()

    def start_server(self):
        self.rpc_server = SimpleXMLRPCServer(("localhost", self.local_port), allow_none=True)

        self.rpc_server.register_function(self.receive_write, "receive_write")
        self.rpc_server.register_function(self.receive_read_all, "receive_read_all")

        server_thread = threading.Thread(target=self.rpc_server.serve_forever, daemon=True)
        server_thread.start()

    def receive_write(self, key, value, timestamp):
        with self.lock:
            if key in self.db and self.db[key]['timestamp'] > timestamp:
                print(f"ignored older write for key '{key}'")
                return True
        
            self.db[key] = {'value': value, 'timestamp': timestamp}
            print(f"successfully stored locally -> {key}: {self.db[key]}")
            return True
    
    def receive_read_all(self):
        with self.lock:
            return dict(self.db)
    
    def coordinate_write(self, key, value, timestamp):
        successes = 1 
        
        for port in self.peer_ports:
            try:
                peer = ServerProxy(f"http://localhost:{port}")
                if peer.receive_write(key, value, timestamp):
                    successes += 1
            except Exception as e:
                print(f"peer on port {port} unavailable: {e}")
                
        if successes >= 2:
            print(f"quorum achieved ({successes}/3). Committing locally now!")
            
            with self.lock:
                if key not in self.db or timestamp > self.db[key]['timestamp']:
                    self.db[key] = {'value': value, 'timestamp': timestamp}
            return True
        else:
            print(f"quorum FAILED ({successes}/3). Transaction aborted.")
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

if __name__ == "__main__":
    server_instance = AcidDatabaseServer()
    server_instance.start_server()

    while True:
        time.sleep(1)
