import threading
import time
import random
import json
import os
from enum import Enum
from raft_rpc import RaftRPC

class NodeState(Enum):
    FOLLOWER = 1
    CANDIDATE = 2
    LEADER = 3

class RaftNode:
    def __init__(self, node_id, host, port, peers):
        self.node_id = node_id
        self.host = host
        self.port = port
        self.peers = peers  # List of (host, port) tuples
        self.state = NodeState.FOLLOWER
        self.current_term = 0
        self.voted_for = None
        self.log = []  # List of dicts: {'term': T, 'command': C, 'id': ID}
        self.commit_index = 0
        self.last_applied = 0
        
        # Leader tracking
        self.leader_id = None
        
        # Volatile state on leaders
        self.next_index = {}
        self.match_index = {}
        
        self.lock = threading.Lock()
        self.election_timeout = random.uniform(2.0, 4.0)
        self.last_heartbeat = time.time()
        
        self.kv_store = {}
        self.processed_requests = set()
        self.running = True
        self.rpc_server = RaftRPC(node_id, host, port, self)
        
        # Persistence
        self.db_file = f"raft_data_{self.node_id}.json"
        self._load_state()

    def _persist_state(self):
        state = {
            'current_term': self.current_term,
            'voted_for': self.voted_for,
            'log': self.log,
            'kv_store': self.kv_store,
            'processed_requests': list(self.processed_requests)
        }
        with open(self.db_file, 'w') as f:
            json.dump(state, f)

    def _load_state(self):
        if os.path.exists(self.db_file):
            try:
                with open(self.db_file, 'r') as f:
                    state = json.load(f)
                    self.current_term = state.get('current_term', 0)
                    self.voted_for = state.get('voted_for')
                    self.log = state.get('log', [])
                    self.kv_store = state.get('kv_store', {})
                    self.processed_requests = set(state.get('processed_requests', []))
                    self.last_applied = len(self.log) - 1 # Simple recovery
                    print(f"Node {self.node_id} loaded state from {self.db_file}")
            except Exception as e:
                print(f"Node {self.node_id} failed to load state: {e}")

    def start(self):
        self.rpc_server.start()
        threading.Thread(target=self._run_election_timer, daemon=True).start()
        print(f"Node {self.node_id} started as FOLLOWER on {self.host}:{self.port}")

    def _run_election_timer(self):
        while self.running:
            time.sleep(0.1)
            with self.lock:
                if self.state != NodeState.LEADER:
                    if time.time() - self.last_heartbeat > self.election_timeout:
                        self._transition_to_candidate()

    def _transition_to_candidate(self):
        self.state = NodeState.CANDIDATE
        self.current_term += 1
        self.voted_for = self.node_id
        self.leader_id = None
        self.last_heartbeat = time.time()
        self.election_timeout = random.uniform(2.0, 4.0)
        self._persist_state()
        print(f"Node {self.node_id} transitioning to CANDIDATE (Term {self.current_term})")
        
        last_log_index = len(self.log) - 1
        last_log_term = self.log[-1]['term'] if self.log else 0
        
        params = {
            'term': self.current_term,
            'candidateId': self.node_id,
            'lastLogIndex': last_log_index,
            'lastLogTerm': last_log_term
        }
        
        threading.Thread(target=self._request_votes, args=(params,), daemon=True).start()

    def _request_votes(self, params):
        votes = 1
        for host, port in self.peers:
            response = RaftRPC.send_rpc(host, port, 'RequestVote', params)
            if response:
                with self.lock:
                    if response.get('term', 0) > self.current_term:
                        self._transition_to_follower(response['term'])
                        return
                    if self.state == NodeState.CANDIDATE and response.get('voteGranted'):
                        votes += 1
                        if votes > (len(self.peers) + 1) // 2:
                            self._transition_to_leader()
                            return

    def _transition_to_leader(self):
        if self.state != NodeState.CANDIDATE:
            return
        self.state = NodeState.LEADER
        self.leader_id = self.node_id
        print(f"Node {self.node_id} became LEADER (Term {self.current_term})")
        for peer in self.peers:
            self.next_index[peer] = len(self.log)
            self.match_index[peer] = -1
        
        threading.Thread(target=self._run_heartbeat_loop, daemon=True).start()

    def _run_heartbeat_loop(self):
        while self.running and self.state == NodeState.LEADER:
            for peer in self.peers:
                threading.Thread(target=self._send_append_entries, args=(peer,), daemon=True).start()
            time.sleep(0.5)

    def _send_append_entries(self, peer):
        host, port = peer
        with self.lock:
            if self.state != NodeState.LEADER:
                return
            
            prev_log_index = self.next_index[peer] - 1
            prev_log_term = self.log[prev_log_index]['term'] if prev_log_index >= 0 else 0
            entries = self.log[self.next_index[peer]:]
            
            params = {
                'term': self.current_term,
                'leaderId': self.node_id,
                'prevLogIndex': prev_log_index,
                'prevLogTerm': prev_log_term,
                'entries': entries,
                'leaderCommit': self.commit_index
            }
            
        response = RaftRPC.send_rpc(host, port, 'AppendEntries', params)
        if response:
            with self.lock:
                if response.get('term', 0) > self.current_term:
                    self._transition_to_follower(response['term'])
                    return
                if self.state == NodeState.LEADER:
                    if response.get('success'):
                        self.next_index[peer] = prev_log_index + len(entries) + 1
                        self.match_index[peer] = prev_log_index + len(entries)
                        self._update_commit_index()
                    else:
                        self.next_index[peer] = max(0, self.next_index[peer] - 1)

    def _update_commit_index(self):
        n_peers = len(self.peers)
        for n in range(len(self.log) - 1, self.commit_index, -1):
            if self.log[n]['term'] == self.current_term:
                count = 1
                for peer in self.peers:
                    if self.match_index.get(peer, -1) >= n:
                        count += 1
                if count > (n_peers + 1) // 2:
                    self.commit_index = n
                    self._apply_logs()
                    break

    def _apply_logs(self):
        while self.last_applied < self.commit_index:
            self.last_applied += 1
            entry = self.log[self.last_applied]
            command = entry['command']
            cmd_type = command.get('type')
            key = command.get('key')
            val = command.get('value')
            
            if cmd_type == 'PUT':
                self.kv_store[key] = val
            elif cmd_type == 'DELETE':
                self.kv_store.pop(key, None)
            
            print(f"Node {self.node_id} applied log {self.last_applied}: {command}")
            self._persist_state()

    def _transition_to_follower(self, term):
        self.state = NodeState.FOLLOWER
        self.current_term = term
        self.voted_for = None
        self.last_heartbeat = time.time()
        self._persist_state()

    # RPC Handlers
    def handle_request_vote(self, params):
        with self.lock:
            term = params.get('term', 0)
            candidate_id = params.get('candidateId')
            last_log_index = params.get('lastLogIndex')
            last_log_term = params.get('lastLogTerm')
            
            if term < self.current_term:
                return {'term': self.current_term, 'voteGranted': False}
            
            if term > self.current_term:
                self._transition_to_follower(term)
                
            my_last_log_index = len(self.log) - 1
            my_last_log_term = self.log[-1]['term'] if self.log else 0
            
            up_to_date = (last_log_term > my_last_log_term) or \
                         (last_log_term == my_last_log_term and last_log_index >= my_last_log_index)
            
            if (self.voted_for is None or self.voted_for == candidate_id) and up_to_date:
                self.voted_for = candidate_id
                self.last_heartbeat = time.time()
                self._persist_state()
                return {'term': self.current_term, 'voteGranted': True}
            
            return {'term': self.current_term, 'voteGranted': False}

    def handle_append_entries(self, params):
        with self.lock:
            term = params.get('term', 0)
            leader_id = params.get('leaderId')
            prev_log_index = params.get('prevLogIndex')
            prev_log_term = params.get('prevLogTerm')
            entries = params.get('entries', [])
            leader_commit = params.get('leaderCommit')
            
            if term < self.current_term:
                return {'term': self.current_term, 'success': False}
            
            self.last_heartbeat = time.time()
            self.leader_id = leader_id
            if term > self.current_term or self.state != NodeState.FOLLOWER:
                self._transition_to_follower(term)
            
            # Check log consistency
            if prev_log_index >= 0:
                if prev_log_index >= len(self.log) or self.log[prev_log_index]['term'] != prev_log_term:
                    return {'term': self.current_term, 'success': False}
            
            # Append entries
            idx = prev_log_index + 1
            changed = False
            for entry in entries:
                if idx < len(self.log):
                    if self.log[idx]['term'] != entry['term']:
                        self.log = self.log[:idx]
                        self.log.append(entry)
                        changed = True
                else:
                    self.log.append(entry)
                    changed = True
                idx += 1
            
            if changed:
                self._persist_state()
                
            if leader_commit > self.commit_index:
                self.commit_index = min(leader_commit, len(self.log) - 1)
                self._apply_logs()
                
            return {'term': self.current_term, 'success': True}

    def handle_client_request(self, params):
        with self.lock:
            if self.state != NodeState.LEADER:
                return {'success': False, 'leaderId': self.leader_id}
            
            req_id = params.get('id')
            cmd_type = params.get('type')
            if cmd_type == 'GET':
                return {'success': True, 'value': self.kv_store.get(params.get('key'))}
            
            if req_id in self.processed_requests:
                # In real raft, we'd check if it's already committed
                return {'success': True, 'msg': 'Already processed'}

            entry = {'term': self.current_term, 'command': params, 'id': req_id}
            self.log.append(entry)
            index = len(self.log) - 1
            self.processed_requests.add(req_id)
            self._persist_state()
            
        # Wait for commitment
        start_wait = time.time()
        while time.time() - start_wait < 5.0:
            with self.lock:
                if self.commit_index >= index:
                    return {'success': True, 'msg': 'Committed'}
                if self.state != NodeState.LEADER:
                    return {'success': False, 'msg': 'Lost leadership'}
            time.sleep(0.1)
            
        return {'success': False, 'msg': 'Timeout waiting for quorum'}
