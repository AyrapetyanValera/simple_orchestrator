import time
import json
import uuid
import threading
import urllib.request
from http.server import BaseHTTPRequestHandler, HTTPServer

CONTROLLER_PORT = 8000
# Список стартовых нод (можно менять или добавлять новые на лету через API)
NODES = ["http://127.0.0.1:8001", "http://127.0.0.1:8002"] 
DESIRED_REPLICAS = 2 # Состояние по-умолчанию

# Карта состояния кластера (КСК)
cluster_state = {} # rep_id -> {"node": url, "port": int, "uptime": float}
proxy_index = 0
lock = threading.Lock()

def http_req(url, data=None, timeout=1.5):
    req = urllib.request.Request(url, data=json.dumps(data).encode() if data else None)
    if data:
        req.add_header('Content-Type', 'application/json')
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode())

def reconcile_loop():
    """Фоновый цикл: мониторинг нод, автовосстановление и балансировка"""
    global cluster_state
    while True:
        time.sleep(2)
        with lock:
            new_state = {}
            active_nodes = []

            # 1. Опрашиваем все зарегистрированные агенты (Service Discovery)
            for node in NODES:
                try:
                    alive_reps = http_req(f"{node}/list")
                    active_nodes.append(node)
                    for rep_id, port in alive_reps.items():
                        # Получаем uptime напрямую от СПП
                        try:
                            ip = node.split("://")[1].split(":")[0]
                            health = http_req(f"http://{ip}:{port}/health", timeout=0.5)
                            new_state[rep_id] = {"node": node, "port": port, "uptime": health["uptime"]}
                        except Exception:
                            pass
                except Exception:
                    # Если хост с СА остановился, он просто не попадает в active_nodes
                    pass

            cluster_state = new_state
            if not active_nodes:
                continue

            # 2. Если реплик меньше нужного (упал хост, убили СПП или увеличили лимит) -> поднимаем на самой свободной ноде
            while len(cluster_state) < DESIRED_REPLICAS:
                # Выбираем ноду с наименьшим количеством реплик (Балансировка!)
                node_counts = {n: sum(1 for r in cluster_state.values() if r["node"] == n) for n in active_nodes}
                target_node = min(node_counts, key=node_counts.get)
                
                rep_id = str(uuid.uuid4())[:8]
                try:
                    # Передаем конфигурацию запуска в запросе (по ТЗ)
                    res = http_req(f"{target_node}/start", {
                        "id": rep_id,
                        "config_cmd": "python3 payload.py {port} {id}"
                    })
                    cluster_state[rep_id] = {"node": target_node, "port": res["port"], "uptime": 0.0}
                except Exception:
                    break

            # 3. Если реплик больше нужного -> удаляем лишние с самой нагруженной ноды
            while len(cluster_state) > DESIRED_REPLICAS:
                node_counts = {n: sum(1 for r in cluster_state.values() if r["node"] == n) for n in active_nodes}
                heaviest_node = max(node_counts, key=node_counts.get)
                rep_to_kill = next(k for k, v in cluster_state.items() if v["node"] == heaviest_node)
                try:
                    http_req(f"{heaviest_node}/stop", {"id": rep_to_kill})
                except Exception:
                    pass
                del cluster_state[rep_to_kill]

class ControllerHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        global proxy_index
        # Ручка /status (Карта состояния кластера)
        if self.path == '/status':
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.end_headers()
            response = {
                "desired_replicas": DESIRED_REPLICAS,
                "active_replicas_count": len(cluster_state),
                "registered_nodes": NODES,
                "replicas": cluster_state
            }
            self.wfile.write(json.dumps(response, indent=2).encode())
        
        # Proxy + Round-Robin балансировка запросов к СПП (прямой доступ извне закрыт)
        else:
            with lock:
                reps = list(cluster_state.values())
            if not reps:
                self.send_response(503)
                self.end_headers()
                self.wfile.write(b"No available replicas")
                return
            
            target = reps[proxy_index % len(reps)]
            proxy_index += 1
            ip = target["node"].split("://")[1].split(":")[0]
            try:
                with urllib.request.urlopen(f"http://{ip}:{target['port']}{self.path}", timeout=2) as resp:
                    self.send_response(200)
                    self.end_headers()
                    self.wfile.write(resp.read())
            except Exception as e:
                self.send_response(502)
                self.end_headers()
                self.wfile.write(str(e).encode())

    def do_POST(self):
        global DESIRED_REPLICAS
        length = int(self.headers.get('Content-Length', 0))
        data = json.loads(self.rfile.read(length)) if length else {}

        # Изменение количества реплик
        if self.path == '/scale':
            with lock:
                DESIRED_REPLICAS = int(data['replicas'])
            self.send_response(200)
            self.end_headers()
            self.wfile.write(json.dumps({"desired_replicas": DESIRED_REPLICAS}).encode())

        # Ввод в эксплуатацию дополнительного хоста (ноды)
        elif self.path == '/nodes':
            node_url = data['url']
            with lock:
                if node_url not in NODES:
                    NODES.append(node_url)
            self.send_response(200)
            self.end_headers()
            self.wfile.write(json.dumps({"nodes": NODES}).encode())

    def log_message(self, format, *args):
        pass

if __name__ == '__main__':
    threading.Thread(target=reconcile_loop, daemon=True).start()
    print(f"Controller running on port {CONTROLLER_PORT}...")
    HTTPServer(('0.0.0.0', CONTROLLER_PORT), ControllerHandler).serve_forever()
