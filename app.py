import os
import sys
import threading
import http.server
import socketserver
import asyncio
import sanskriti_tg_bot

def run_http_server():
            port = int(os.environ.get("PORT", 10000))
            class HealthCheckHandler(http.server.SimpleHTTPRequestHandler):
                        def do_GET(self):
                                    self.send_response(200)
                                    self.send_header("Content-type", "text/plain")
                                    self.end_headers()
                                    self.wfile.write(b"OK")def log_message(self, format, *args):
                                                pwith socketserver.TCPServer(("", port), HealthCheckHandler) as httpd:
                                                print(f"Serving HTTP on port {port}")
                                                httpd.serve_foreveif __name__ == '__main__':
                                                http_thread = threading.Thread(target=run_http_server, daemon=True)
                                                http_thread.start()
                                                os.chdir(os.path.dirname(os.path.abspath(__file__)))
                                                try:
                                                            asyncio.run(sanskriti_tg_bot.main())
except KeyboardInterrupt:
print("\nBot stopped by user.")
