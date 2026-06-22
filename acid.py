import sys
import time
import threading
import SimpleXMLRPCServer from xmlrpc.server

class AcidDatabaseServer:
    def __init__(self):
        if (len(sys.argv) != 4):
            print("Usage: python acid.py <my_name> <my_ip_address> <port>")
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

if __name__ == "__main__":
    server_instance = AcidDatabaseServer()
    server_instance.start_server()

    while True:
        time.sleep(1)
