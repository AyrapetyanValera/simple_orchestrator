import sys
import json
import socket
import subprocess
from http.server import BaseHTTPRequestHandler, HTTPServer

AGENT_PORT = int(sys.argv[1]) if len(sys.argv) > 1 else 8001
processes = {} # replica_id -> {"proc": Popen, "port": int}

def get_free_port():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(('', 0))
        return s.getsockname()[1]

class AgentHandler(BaseHTTPRequestHandler):
    def do_POST(self):
        length = int(self.headers.get('Content-Length', 0))
        data = json.loads(self.rfile.read(length)) if length else {}

        if self.path == '/start':
            rep_id = data['id']
            # Конфигурация запуска приходит от контроллера (по ТЗ не хранится на агенте)
            cmd_template = data.get('config_cmd', 'python3 payload.py {port} {id}')
            port = get_free_port()
            cmd = cmd_template.format(port=port, id=rep_id).split()
            
            proc = subprocess.Popen(cmd)
            processes[rep_id] = {"proc": proc, "port": port}
            
            self.send_response(200)
            self.end_headers()
            self.wfile.write(json.dumps({"status": "started", "port": port}).encode())

        elif self.path == '/stop':
            rep_id = data['id']
            if rep_id in processes:
                processes[rep_id]["proc"].terminate()
                del processes[rep_id]
            self.send_response(200)
            self.end_headers()
            self.wfile.write(json.dumps({"status": "stopped"}).encode())

    def do_GET(self):
        if self.path == '/list':
            # Чистим упавшие процессы, если реплику убили вручную (кейс из ТЗ)
            alive = {}
            for rep_id, info in list(processes.items()):
                if info["proc"].poll() is None:
                    alive[rep_id] = info["port"]
                else:
                    del processes[rep_id]
            self.send_response(200)
            self.end_headers()
            self.wfile.write(json.dumps(alive).encode())

    def log_message(self, format, *args):
        pass

if __name__ == '__main__':
    print(f"Agent running on port {AGENT_PORT}...")
    HTTPServer(('0.0.0.0', AGENT_PORT), AgentHandler).serve_forever()
