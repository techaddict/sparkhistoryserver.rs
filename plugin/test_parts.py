"""Whether a history file can be read whose last upload never ended. `plugin/test.sh` starts this.

`proxy ENDPOINT` passes requests on to S3, but leaves those unanswered that write an `app.shs`. It prints
its own address. `read SHS SETTINGS TASKS` starts our server with a properties file, and checks that the
only application has completed and has that many tasks."""
import http.client
import json
import subprocess
import sys
import tempfile
import time
import urllib.parse
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


class Proxy(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    to = None

    def answer(self):
        body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        if self.command in ("PUT", "POST") and self.path.split("?")[0].endswith("/app.shs"):
            time.sleep(100)
        s3 = http.client.HTTPConnection(self.to)
        # All headers stay as they are, also `Host`, because they are signed.
        s3.putrequest(self.command, self.path, skip_host=True, skip_accept_encoding=True)
        for header in self.headers.items():
            s3.putheader(*header)
        s3.endheaders(body)
        reply = s3.getresponse()
        content = reply.read()
        self.send_response_only(reply.status)
        for name, value in reply.getheaders():
            if name.lower() not in ("content-length", "transfer-encoding"):
                self.send_header(name, value)
        length = reply.getheader("Content-Length") if self.command == "HEAD" else len(content)
        self.send_header("Content-Length", length or 0)
        self.end_headers()
        self.wfile.write(content)

    do_GET = do_HEAD = do_PUT = do_POST = do_DELETE = answer

    def log_message(self, *_):
        pass


def proxy(endpoint):
    Proxy.to = urllib.parse.urlsplit(endpoint).netloc or endpoint
    server = ThreadingHTTPServer(("127.0.0.1", 0), Proxy)
    server.daemon_threads = True
    print(f"http://127.0.0.1:{server.server_port}", flush=True)
    server.serve_forever()


def read(shs, settings, tasks):
    direct = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    with tempfile.TemporaryDirectory() as empty:
        command = [shs, "--properties-file", settings, "serve", empty, empty, "127.0.0.1:0"]
        server = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        try:
            address = next((line.split()[-1] for line in server.stdout if "listening on" in line), None)
            get = lambda path: json.load(direct.open(f"{address}/api/v1/applications{path}", timeout=30))
            apps = get("")
            assert len(apps) == 1, "the server can't open it"
            [app] = apps
            assert app["attempts"][0]["completed"], "it is not complete"
            stages = get(f"/{app['id']}/stages")
            found = sum(
                len(get(f"/{app['id']}/stages/{stage['stageId']}/0/taskList?length=1000"))
                for stage in stages if stage["status"] == "COMPLETE"
            )
            assert found == int(tasks), f"it has {found} of {tasks} tasks"
        finally:
            server.kill()


if __name__ == "__main__":
    {"proxy": proxy, "read": read}[sys.argv[1]](*sys.argv[2:])
