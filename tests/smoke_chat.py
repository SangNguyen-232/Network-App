"""Exercise a running two-node demo. Writes synthetic data to both databases."""

import base64
import json
import time
import uuid
from http.client import HTTPConnection


def post(path, headers, payload=None, port=8080):
    conn = HTTPConnection("127.0.0.1", port, timeout=5)
    try:
        body = json.dumps(payload or {}, ensure_ascii=False).encode("utf-8")
        conn.request("POST", path, body, {"Content-Type": "application/json", **headers})
        response = conn.getresponse()
        data = json.loads(response.read())
        if response.status != 200:
            raise RuntimeError(f"{port} {path} returned {response.status}")
        return data, response.getheader("Set-Cookie")
    finally:
        conn.close()


def main():
    name = "demo-" + uuid.uuid4().hex[:12]
    token = base64.b64encode(f"{name}:demo".encode()).decode()
    auth = {"Authorization": f"Basic {token}"}
    post("/register", auth)
    login, cookie = post("/login", auth)
    if login.get("username") != name or not cookie or "HttpOnly" not in cookie:
        raise RuntimeError("Login did not set the expected session cookie")

    session = {"Cookie": cookie.split(";", 1)[0]}
    channel = {"channel": name}
    post("/create-channel", session, channel)
    message = "Xin chào từ proxy"
    post("/broadcast-peer", session, {**channel, "message": message})

    # Replication runs in the background. Check each node independently.
    for port in (9001, 9002):
        deadline = time.monotonic() + 5
        while True:
            history, _ = post("/get-channel-history", session, channel, port)
            messages = [(m["sender"], m["message"]) for m in history["messages"]]
            if messages == [(name, message)]:
                break
            if messages or time.monotonic() >= deadline:
                raise RuntimeError(f"Unexpected chat history on {port}")
            time.sleep(0.1)
    post("/logout", session)
    print(f"PASS {name}: both nodes returned the same UTF-8 message")


if __name__ == "__main__":
    main()
