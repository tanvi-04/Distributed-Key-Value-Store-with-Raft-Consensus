import json
import socket
import threading
from concurrent.futures import ThreadPoolExecutor

class RaftRPC:
    def __init__(self, node_id, host, port, handler):
        self.node_id = node_id
        self.host = host
        self.port = port
        self.handler = handler  # This will be the RaftNode instance
        self.server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.running = False

    def start(self):
        self.server_socket.bind((self.host, self.port))
        self.server_socket.listen(5)
        self.running = True
        threading.Thread(target=self._listen_loop, daemon=True).start()
        print(f"Node {self.node_id} RPC server listening on {self.host}:{self.port}")

    def _listen_loop(self):
        while self.running:
            try:
                conn, addr = self.server_socket.accept()
                threading.Thread(target=self._handle_connection, args=(conn,), daemon=True).start()
            except Exception as e:
                if self.running:
                    print(f"Node {self.node_id} RPC accept error: {e}")

    def _handle_connection(self, conn):
        try:
            data = conn.recv(4096).decode('utf-8')
            if not data:
                return
            request = json.loads(data)
            method = request.get('method')
            params = request.get('params')
            
            response = None
            if method == 'RequestVote':
                response = self.handler.handle_request_vote(params)
            elif method == 'AppendEntries':
                response = self.handler.handle_append_entries(params)
            elif method == 'ClientRequest':
                response = self.handler.handle_client_request(params)
            
            if response is not None:
                conn.sendall(json.dumps(response).encode('utf-8'))
        except Exception as e:
            print(f"Node {self.node_id} RPC handle error: {e}")
        finally:
            conn.close()

    @staticmethod
    def send_rpc(host, port, method, params, timeout=1.0):
        try:
            with socket.create_connection((host, port), timeout=timeout) as s:
                request = json.dumps({'method': method, 'params': params})
                s.sendall(request.encode('utf-8'))
                response_data = s.recv(4096).decode('utf-8')
                if response_data:
                    return json.loads(response_data)
        except Exception:
            return None
        return None
