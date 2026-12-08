import sys
import time
import json
from http.server import BaseHTTPRequestHandler, HTTPServer

PORT = int(sys.argv[1])
REPLICA_ID = sys.argv[2]
START_TIME = time.time()

class PayloadHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path == '/health':
            self.send_response(200)
            self.send_header('Content-type', 'application/json')
            self.end_headers()
            uptime = round(time.time() - START_TIME, 1)
            self.wfile.write(json.dumps({"id": REPLICA_ID, "uptime": uptime}).encode())
        else:
            # Эмуляция полезной нагрузки (проксируется контроллером)
            self.send_response(200)
            self.end_headers()
            self.wfile.write(f"Handled by replica {REPLICA_ID} on port {PORT}\n".encode())

    def log_message(self, format, *args):
        pass # Отключаем лишний спам в консоль

if __name__ == '__main__':
    server = HTTPServer(('0.0.0.0', PORT), PayloadHandler)
    server.serve_forever()
