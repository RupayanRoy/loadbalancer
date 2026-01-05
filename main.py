import socket
import threading
import time
import json
import struct
from collections import deque

LOAD_BALANCER_HOST = 'localhost'
LOAD_BALANCER_PORT = 8080

BACKEND_SERVERS = [
    ('localhost', 8001, {'cores': 2, 'mem_gb': 4, 'speed_factor': 1.0, 'weight': 1}),
    ('localhost', 8002, {'cores': 4, 'mem_gb': 8, 'speed_factor': 1.3, 'weight': 1.2}),
    ('localhost', 8003, {'cores': 1, 'mem_gb': 2, 'speed_factor': 0.8, 'weight': 0.8}),
]

HEALTH_CHECK_INTERVAL = 5  # seconds
BACKEND_ACCEPT_QUEUE = 5

def send_msg(sock: socket.socket, data: dict):

    raw = json.dumps(data).encode('utf-8')
    header = struct.pack('>I', len(raw))
    sock.sendall(header + raw)

def recv_msg(sock: socket.socket, timeout=None):

    sock.settimeout(timeout)
    header = b''
    try:
        while len(header) < 4:
            chunk = sock.recv(4 - len(header))
            if not chunk:
                return None
            header += chunk
    except socket.timeout:
        return None
    except Exception:
        return None

    total_len = struct.unpack('>I', header)[0]
    payload = b''
    try:
        while len(payload) < total_len:
            chunk = sock.recv(min(4096, total_len - len(payload)))
            if not chunk:
                return None
            payload += chunk
    except Exception:
        return None

    try:
        return json.loads(payload.decode('utf-8'))
    except Exception:
        return None

class BackendServer:
    def __init__(self, host, port, capacity_params):
        self.host = host
        self.port = port
        self.capacity_params = capacity_params
        self.is_healthy = True
        self.connections = 0
        self.queued_task_size = 0.0
        self.capacity_score = self.compute_capacity_score()

    def compute_capacity_score(self):
        c = self.capacity_params
        score = (
                        (c.get('cores', 1) * 1.5) +
                        (c.get('mem_gb', 1) * 0.5) +
                        (c.get('speed_factor', 1.0) * 1.0)
                ) * c.get('weight', 1.0)
        return max(score, 0.1)

    def __str__(self):
        return f"{self.host}:{self.port} (healthy={self.is_healthy}, conns={self.connections}, queued_size={self.queued_task_size:.1f}, cap={self.capacity_score:.2f})"


class LoadBalancer:
    def __init__(self, servers_info):
        self.servers = [BackendServer(h, p, cap) for h, p, cap in servers_info]
        self.round_robin_queue = deque(self.servers)
        self.lock = threading.Lock()
        self.algorithm = 'capacity_least_load'

    def health_check(self):
        while True:
            with self.lock:
                print("\n[health_check] checking backends...")
                for server in self.servers:
                    try:
                        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                        s.settimeout(2)
                        s.connect((server.host, server.port))
                        s.close()
                        if not server.is_healthy:
                            print(f"[health_check] {server} -> now healthy")
                        server.is_healthy = True
                    except Exception:
                        if server.is_healthy:
                            print(f"[health_check] {server} -> now UNHEALTHY")
                        server.is_healthy = False
            time.sleep(HEALTH_CHECK_INTERVAL)

    def get_healthy_servers(self):
        return [s for s in self.servers if s.is_healthy]

    def capacity_least_load_dispatch(self):

        with self.lock:
            healthy = self.get_healthy_servers()
            if not healthy:
                return None
            best = None
            best_score = float('inf')
            for s in healthy:
                eff = (s.connections + (s.queued_task_size / s.capacity_score)) / s.capacity_score
                if eff < best_score:
                    best_score = eff
                    best = s
            print(f"[dispatch] Algorithm: Capacity-Least-Load -> chose {best} (score={best_score:.4f})")
            return best

    def weighted_round_robin_dispatch(self):

        with self.lock:
            healthy = self.get_healthy_servers()
            if not healthy:
                return None
            for _ in range(len(self.round_robin_queue)):
                s = self.round_robin_queue.popleft()
                if s.is_healthy:
                    self.round_robin_queue.append(s)
                    print(f"[dispatch] Algorithm: Weighted-RR -> chose {s}")
                    return s
                self.round_robin_queue.append(s)
            return None

    def ip_hash_dispatch(self, client_address):
        with self.lock:
            healthy = self.get_healthy_servers()
            if not healthy:
                return None
            client_ip = client_address[0]
            idx = hash(client_ip) % len(healthy)
            server = healthy[idx]
            print(f"[dispatch] Algorithm: IP-Hash -> chose {server}")
            return server

    def dispatch(self, client_sock: socket.socket, client_addr):

        try:
            req = recv_msg(client_sock, timeout=5)
            if not req:
                print(f"[lb] No request data from {client_addr}, closing.")
                client_sock.close()
                return
            task_size = float(req.get('task_size', 0))
            metadata = req.get('metadata', {})  # optional extra metadata
            print(f"[lb] Received task from {client_addr}: size={task_size}, metadata={metadata}")

            if self.algorithm == 'capacity_least_load':
                backend = self.capacity_least_load_dispatch()
            elif self.algorithm == 'weighted_rr':
                backend = self.weighted_round_robin_dispatch()
            elif self.algorithm == 'ip_hash':
                backend = self.ip_hash_dispatch(client_addr)
            else:
                backend = self.capacity_least_load_dispatch()

            if not backend:
                print("[lb] No healthy backends available. Sending failure.")
                send_msg(client_sock, {'status': 'error', 'reason': 'no healthy backends'})
                client_sock.close()
                return

            with self.lock:
                backend.connections += 1
                backend.queued_task_size += task_size

            backend_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            try:
                backend_sock.connect((backend.host, backend.port))
            except Exception as e:
                print(f"[lb] Failed to connect to backend {backend}: {e}")
                with self.lock:
                    backend.connections -= 1
                    backend.queued_task_size -= task_size
                send_msg(client_sock, {'status': 'error', 'reason': 'backend_connect_failed'})
                client_sock.close()
                return

            send_msg(backend_sock, {'task_size': task_size, 'metadata': metadata})

            resp = recv_msg(backend_sock, timeout=None)  # backend will respond when done
            if resp is None:
                print(f"[lb] Backend {backend} closed without response.")
                send_msg(client_sock, {'status': 'error', 'reason': 'backend_closed'})
            else:
                send_msg(client_sock, resp)

            backend_sock.close()

        except Exception as e:
            print(f"[lb] Exception while dispatching: {e}")
        finally:
            with self.lock:
                backend.connections -= 1
                backend.queued_task_size -= task_size
            client_sock.close()

    def run(self, host=LOAD_BALANCER_HOST, port=LOAD_BALANCER_PORT):
        health_thread = threading.Thread(target=self.health_check, daemon=True)
        health_thread.start()

        lb_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        lb_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        lb_sock.bind((host, port))
        lb_sock.listen(50)
        print(f"[lb] Listening on {host}:{port} - algorithm={self.algorithm}")

        try:
            while True:
                client_sock, client_addr = lb_sock.accept()
                print(f"[lb] Accepted client from {client_addr}")
                t = threading.Thread(target=self.dispatch, args=(client_sock, client_addr))
                t.daemon = True
                t.start()
        except KeyboardInterrupt:
            print("[lb] Shutting down (KeyboardInterrupt).")
        finally:
            lb_sock.close()


def start_dummy_backend(host, port, capacity_params):

    server_id = f"{host}:{port}"
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    s.bind((host, port))
    s.listen(BACKEND_ACCEPT_QUEUE)
    print(f"[backend:{server_id}] Started with params {capacity_params}")

    temp = BackendServer(host, port, capacity_params)
    cap_score = temp.capacity_score

    try:
        while True:
            conn, addr = s.accept()
            print(f"[backend:{server_id}] Accepted from {addr}")
            threading.Thread(target=_handle_backend_conn, args=(conn, addr, server_id, cap_score), daemon=True).start()
    except KeyboardInterrupt:
        print(f"[backend:{server_id}] Shutting down (KeyboardInterrupt).")
    finally:
        s.close()

def _handle_backend_conn(conn, addr, server_id, cap_score):
    try:
        req = recv_msg(conn, timeout=5)
        if not req:
            print(f"[backend:{server_id}] No request payload from {addr}, closing.")
            conn.close()
            return
        task_size = float(req.get('task_size', 0))
        metadata = req.get('metadata', {})

        BASE_LATENCY = 0.05
        simulated_time = (task_size / cap_score) * BASE_LATENCY
        print(f"[backend:{server_id}] Processing task (size={task_size}) -> will take ~{simulated_time:.3f}s (cap_score={cap_score:.2f})")
        time.sleep(simulated_time + (0.01 * (0.5 - (time.time() % 1))))

        response = {
            'status': 'ok',
            'processed_by': server_id,
            'task_size': task_size,
            'processing_time': simulated_time,
            'metadata': metadata
        }
        send_msg(conn, response)
        conn.close()
    except Exception as e:
        print(f"[backend:{server_id}] Error handling conn: {e}")
        try:
            send_msg(conn, {'status': 'error', 'reason': str(e)})
        except Exception:
            pass
        conn.close()

def run_dummy_backends():
    for host, port, cap in BACKEND_SERVERS:
        t = threading.Thread(target=start_dummy_backend, args=(host, port, cap), daemon=True)
        t.start()
    print("[main] Dummy backends started.")
    time.sleep(1)

def test_client(task_size, lb_host=LOAD_BALANCER_HOST, lb_port=LOAD_BALANCER_PORT):
    try:
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.connect((lb_host, lb_port))
        send_msg(sock, {'task_size': task_size})
        resp = recv_msg(sock, timeout=10)
        print(f"[client] Received: {resp}")
        sock.close()
    except Exception as e:
        print(f"[client] Error: {e}")

ALGO_EXPLANATION = """
Let's begin
"""

if __name__ == '__main__':
    print(ALGO_EXPLANATION)
    run_dummy_backends()

    lb = LoadBalancer(BACKEND_SERVERS)
    lb.algorithm = 'capacity_least_load'
    lb_thread = threading.Thread(target=lb.run, daemon=True)
    lb_thread.start()

    def demo_clients():
        sizes = [10, 50, 200, 5, 120, 400, 30, 80]
        for s in sizes:
            threading.Thread(target=test_client, args=(s,), daemon=True).start()
            time.sleep(0.15)

    time.sleep(1.0)
    demo_clients()

    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        print("[main] exiting.")