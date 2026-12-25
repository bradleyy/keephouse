"""The instance metadata service, and SSM GetParameters over TLS.

Checks the request signature by computing it again as AWS describes it, so a script that signs wrongly
gets the answer it would get from AWS.
"""
import hashlib
import hmac
import json
import os
import ssl
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

KEY_ID, KEY, SESSION, REGION = "ASIAMOCKMOCKMOCK", "mock/secret+key", "mock-session-token", "eu-west-1"
METADATA = {
    "placement/region": REGION,
    "services/domain": "amazonaws.com",
    "iam/security-credentials/": "node-role",
    "iam/security-credentials/node-role": json.dumps({"AccessKeyId": KEY_ID, "SecretAccessKey": KEY, "Token": SESSION}),
}


class Server(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def answer(self, status, body, missing=0):
        self.send_response(status)
        self.send_header("Content-Length", str(len(body.encode()) + missing))
        self.end_headers()
        self.wfile.write(body.encode())
        self.close_connection = missing > 0

    def log_message(self, *args):
        pass


class Metadata(Server):
    def do_PUT(self):
        wanted = self.path == "/latest/api/token" and self.headers.get("X-aws-ec2-metadata-token-ttl-seconds")
        self.answer(200 if wanted else 400, "metadata-token" if wanted else "")

    def do_GET(self):
        if self.headers.get("X-aws-ec2-metadata-token") != "metadata-token":
            return self.answer(401, "")
        value = METADATA.get(self.path.removeprefix("/latest/meta-data/"))
        return self.answer(404 if value is None else 200, value or "")


def sign(key, text):
    return hmac.new(key, text.encode(), hashlib.sha256).digest()


class Ssm(Server):
    def signature_is_good(self, body):
        parts = dict(part.strip().split("=", 1) for part in self.headers["Authorization"].split(" ", 1)[1].split(","))
        key_id, scope = parts["Credential"].split("/", 1)
        headers = "".join(f"{name}:{' '.join(self.headers[name].split())}\n" for name in parts["SignedHeaders"].split(";"))
        request = "\n".join(["POST", "/", "", headers, parts["SignedHeaders"], hashlib.sha256(body).hexdigest()])
        key = ("AWS4" + KEY).encode()
        for part in scope.split("/"):
            key = sign(key, part)
        text = "\n".join(["AWS4-HMAC-SHA256", self.headers["X-Amz-Date"], scope, hashlib.sha256(request.encode()).hexdigest()])
        return (
            hmac.compare_digest(sign(key, text).hex(), parts["Signature"])
            and key_id == KEY_ID
            and scope.endswith(f"/{REGION}/ssm/aws4_request")
            and self.headers["X-Amz-Security-Token"] == SESSION
        )

    def do_POST(self):
        body = self.rfile.read(int(self.headers["Content-Length"]))
        if not self.signature_is_good(body) or self.headers["X-Amz-Target"] != "AmazonSSM.GetParameters":
            return self.answer(400, '{"__type":"InvalidSignatureException"}')
        request = json.loads(body)
        with open("/test/parameters.json", encoding="utf-8") as file:
            known = json.load(file)
        found = [{"Name": n, "Type": "SecureString", "Value": known[n]} for n in request["Names"] if n in known]
        missing = [n for n in request["Names"] if n not in known]
        # With /test/cut the connection breaks after the secrets, before the end that was announced.
        cut = 1 if os.path.exists("/test/cut") else 0
        return self.answer(200, json.dumps({"Parameters": found, "InvalidParameters": missing}), cut)


threading.Thread(target=ThreadingHTTPServer(("169.254.169.254", 80), Metadata).serve_forever, daemon=True).start()
ssm = ThreadingHTTPServer(("127.0.0.2", 443), Ssm)
tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
tls.load_cert_chain("/test/tls.crt", "/test/tls.key")
ssm.socket = tls.wrap_socket(ssm.socket, server_side=True)
ssm.serve_forever()
