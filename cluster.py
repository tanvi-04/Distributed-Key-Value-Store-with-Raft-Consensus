import threading
import time
import sys
import uuid
import json
from raft_node import RaftNode
from raft_rpc import RaftRPC

# Cluster Configuration
NODES = {
    0: ("127.0.0.1", 5000),
    1: ("127.0.0.1", 5001),
    2: ("127.0.0.1", 5002)
}

class ClusterSimulation:
    def __init__(self):
        self.nodes = {}
        for node_id, (host, port) in NODES.items():
            peers = [NODES[pid] for pid in NODES if pid != node_id]
            self.nodes[node_id] = RaftNode(node_id, host, port, peers)

    def start(self):
        for node_id in self.nodes:
            self.nodes[node_id].start()

    def stop(self):
        for node_id in self.nodes:
            self.nodes[node_id].running = False

def client_cli():
    print("\n--- Raft KV Store Client ---")
    print("Commands: PUT key value, GET key, DELETE key, EXIT")
    
    current_leader_id = 0 # Start by guessing node 0
    
    while True:
        try:
            line = input("> ").strip().split()
            if not line: continue
            cmd = line[0].upper()
            
            if cmd == "EXIT":
                break
            
            req_id = str(uuid.uuid4())
            params = {'id': req_id}
            
            if cmd == "PUT" and len(line) == 3:
                params.update({'type': 'PUT', 'key': line[1], 'value': line[2]})
            elif cmd == "GET" and len(line) == 2:
                params.update({'type': 'GET', 'key': line[1]})
            elif cmd == "DELETE" and len(line) == 2:
                params.update({'type': 'DELETE', 'key': line[1]})
            else:
                print("Invalid command")
                continue

            # Try the current known leader first
            host, port = NODES[current_leader_id]
            response = RaftRPC.send_rpc(host, port, 'ClientRequest', params)
            
            if response and response.get('success'):
                print(f"Success from Node {current_leader_id}: {response}")
                continue
            
            # If failed or redirected
            if response and response.get('leaderId') is not None:
                new_leader = response.get('leaderId')
                print(f"Redirected to Node {new_leader}")
                current_leader_id = new_leader
                # Retry once with new leader
                host, port = NODES[current_leader_id]
                response = RaftRPC.send_rpc(host, port, 'ClientRequest', params)
                if response and response.get('success'):
                    print(f"Success from Node {current_leader_id} (after redirect): {response}")
                else:
                    print("Failed even after redirection.")
            else:
                # Blindly search if no hint
                print("No leader found at guessed node, searching cluster...")
                found = False
                for node_id, (host, port) in NODES.items():
                    response = RaftRPC.send_rpc(host, port, 'ClientRequest', params)
                    if response and response.get('success'):
                        print(f"Success from Node {node_id}: {response}")
                        current_leader_id = node_id
                        found = True
                        break
                if not found:
                    print("Failed: No active leader found.")

        except KeyboardInterrupt:
            break
        except Exception as e:
            print(f"Error: {e}")

if __name__ == "__main__":
    sim = ClusterSimulation()
    sim.start()
    
    print("Stabilizing cluster (leader election)...")
    time.sleep(5)
    
    client_cli()
    sim.stop()
    sys.exit(0)
