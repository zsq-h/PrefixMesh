from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit
import select
import socket
import time


class DelayProxy(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def do_GET(self):
        self.forward()

    def do_POST(self):
        self.forward()

    def forward(self):
        connection = HTTPConnection("127.0.0.1", 18103, timeout=200)
        path = urlsplit(self.path).path
        try:
            data = self.rfile.read(int(self.headers.get("Content-Length", 0)))
            if path == "/v1/chat/completions":
                time.sleep(4)
                if select.select([self.connection], [], [], 0)[0] and not self.connection.recv(1, socket.MSG_PEEK):
                    self.close_connection = True
                    return
            headers = {key: val for key, val in self.headers.items()
                       if key.lower() not in {"host", "connection", "transfer-encoding"}}
            connection.request(self.command, self.path, data or None, headers)
            response = connection.getresponse()
            self.send_response(response.status)
            self.send_header("Content-Type", response.getheader("Content-Type", "application/octet-stream"))
            self.send_header("Connection", "close")
            self.end_headers()
            self.close_connection = True
            while data := response.read1(8192):
                self.wfile.write(data)
                self.wfile.flush()
        except (BrokenPipeError, ConnectionResetError, TimeoutError):
            self.close_connection = True
        finally:
            connection.close()


if __name__ == "__main__":
    ThreadingHTTPServer(("127.0.0.1", 18102), DelayProxy).serve_forever()

