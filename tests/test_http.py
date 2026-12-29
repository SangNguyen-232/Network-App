"""Regression checks using local sockets and dummy data only."""
import contextlib
import io
import socket
import unittest
from pathlib import Path

from daemon.http_input import read_request
from daemon.request import Request
from daemon.utils import get_auth_from_url
from start_proxy import parse_virtual_hosts


class RequestTests(unittest.TestCase):
    def test_utf8_body_larger_than_one_buffer(self):
        body = ("Đọc đủ dữ liệu " * 350).encode()
        head = b"POST /demo HTTP/1.1\r\nContent-Length: %d\r\n\r\n" % len(body)
        client, server = socket.socketpair()
        with client, server:
            client.sendall(head)
            client.sendall(body)
            self.assertEqual(read_request(server), (head + body).decode())

    def test_incomplete_body_is_not_dispatched(self):
        client, server = socket.socketpair()
        with client, server:
            client.sendall(b"POST /demo HTTP/1.1\r\nContent-Length: 4\r\n\r\nab")
            client.shutdown(socket.SHUT_WR)
            self.assertIsNone(read_request(server))
            self.assertTrue(client.recv(128).startswith(b"HTTP/1.1 400"))

    def test_headers_and_body_stay_separate(self):
        request = Request()
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            request.prepare("POST /demo HTTP/1.1\r\nCookie: demo=value\r\n\r\nlabel: demo-text", {})
        self.assertNotIn("label", request.headers)
        self.assertEqual(request.body, "label: demo-text")
        self.assertNotIn("demo=value", output.getvalue())
        self.assertNotIn("demo-text", output.getvalue())
        self.assertEqual(get_auth_from_url("http://localhost/"), ("", ""))

    def test_local_proxy_configuration(self):
        config = Path(__file__).resolve().parents[1] / "config" / "proxy.conf"
        with contextlib.redirect_stdout(io.StringIO()):
            routes = parse_virtual_hosts(config)
        self.assertEqual(len(routes), 2)
        self.assertEqual(routes["127.0.0.1:8080"],
                         (["127.0.0.1:9001", "127.0.0.1:9002"], "round-robin"))
