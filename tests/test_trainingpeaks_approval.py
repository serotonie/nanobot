import json
import os
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from unittest.mock import patch
from urllib.error import HTTPError

from nanobot.skills.trainingpeaks.scripts.approval import approval_request


class ApprovalTests(unittest.TestCase):
    def test_proposal_and_approval_use_expected_methods_and_token(self):
        requests = []

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                requests.append((self.command, self.path, self.headers.get("Authorization")))
                self.send_response(200)
                self.end_headers()
                self.wfile.write(json.dumps({"status": "pending"}).encode())

            def do_POST(self):
                requests.append((self.command, self.path, self.headers.get("Authorization")))
                self.send_response(200)
                self.end_headers()
                self.wfile.write(json.dumps({"status": "completed"}).encode())

            def log_message(self, format, *args):
                pass

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        thread = threading.Thread(target=server.serve_forever)
        thread.start()
        try:
            with tempfile.TemporaryDirectory() as directory:
                token = Path(directory) / "token"
                token.write_text("test-only-token")
                with patch.dict(os.environ, {
                    "TP_APPROVAL_URL": f"http://127.0.0.1:{server.server_port}",
                    "TP_APPROVAL_TOKEN_FILE": str(token),
                }):
                    proposal_id = "a" * 32
                    self.assertEqual(approval_request(proposal_id, confirm=False)["status"], "pending")
                    self.assertEqual(approval_request(proposal_id, confirm=True)["status"], "completed")
                    with self.assertRaises(ValueError):
                        approval_request("../secret", confirm=True)
            self.assertEqual(requests, [
                ("GET", f"/approvals/{proposal_id}", "Bearer test-only-token"),
                ("POST", f"/approvals/{proposal_id}", "Bearer test-only-token"),
            ])
        finally:
            server.shutdown()
            server.server_close()
            thread.join()

    def test_redirect_is_not_followed_with_token(self):
        reached = threading.Event()

        class Destination(BaseHTTPRequestHandler):
            def do_GET(self):
                reached.set()
                self.send_response(200)
                self.end_headers()

            def log_message(self, format, *args):
                pass

        destination = ThreadingHTTPServer(("127.0.0.1", 0), Destination)

        class Redirect(BaseHTTPRequestHandler):
            def do_GET(self):
                self.send_response(302)
                self.send_header("Location", f"http://127.0.0.1:{destination.server_port}/")
                self.end_headers()

            def log_message(self, format, *args):
                pass

        source = ThreadingHTTPServer(("127.0.0.1", 0), Redirect)
        threads = [threading.Thread(target=server.serve_forever) for server in (source, destination)]
        for thread in threads:
            thread.start()
        try:
            with tempfile.TemporaryDirectory() as directory:
                token = Path(directory) / "token"
                token.write_text("test-only-token")
                with patch.dict(os.environ, {
                    "TP_APPROVAL_URL": f"http://127.0.0.1:{source.server_port}",
                    "TP_APPROVAL_TOKEN_FILE": str(token),
                }):
                    with self.assertRaises(HTTPError):
                        approval_request("a" * 32, confirm=False)
            self.assertFalse(reached.is_set())
        finally:
            for server in (source, destination):
                server.shutdown()
                server.server_close()
            for thread in threads:
                thread.join()
