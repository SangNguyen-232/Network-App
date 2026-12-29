# Network-App lab guide

The [quick start](README.md#run-with-docker-compose) runs the chat exercise with one proxy and two [sample applications](apps/sampleapp.py). The standalone `start_backend.py` entry point has no chat routes.

## What runs where

| Service | Listener | State |
| --- | --- | --- |
| `proxy` | Host `127.0.0.1:8080` → container port `8080` | Round-robin counter per HTTP host |
| `app1` | Shared loopback `127.0.0.1:9001` | `app1-data` mounted at `/app/db` |
| `app2` | Shared loopback `127.0.0.1:9002` | `app2-data` mounted at `/app/db` |

The three processes run in separate containers. Both applications use the proxy's network namespace so the addresses in [proxy.conf](config/proxy.conf) work unchanged. The [proxy](daemon/proxy.py) alternates requests and the [cluster discovery code](daemon/database.py) reads the same backend list. Each app skips its own loopback port during synchronization.

The [build context](.dockerignore) excludes the checkout's databases and Python bytecode. Each new volume starts empty. Accounts, channel membership and histories persist. Sessions, peer presence and TCP connections live in memory. Sign in again after restarting the stack. Replication is best effort and chat writes use a 400 ms timer. A crash or an unavailable node can leave the histories different.

## Try a conversation

1. Run `docker compose up -d --build --wait` from the repository root. Check that `docker compose ps` shows three healthy services.
2. Open [the login page](http://127.0.0.1:8080/login.html) in two separate browser profiles. Two tabs in one profile share a session cookie. Use ASCII names and disposable passwords for the browser's Basic authentication form.
3. Select **Register**, then **Login**, for each account. In **Kênh Chat Nhóm**, create a channel under the first account. Refresh the list in the second profile, then choose **Vào** to join. Choose **Mở** to reopen a joined channel.
4. Send a short message with **Gửi**. The active chat polls once per second. Run `docker compose logs --tail 30 proxy` to see requests alternate between ports 9001 and 9002.

**Báo danh & Online** advertises a peer address for private chats. Use distinct ports, for example 9701 and 9702. The browser does not start a TCP listener. For direct delivery the selected backend needs an open connection to a separate listener. In Compose, `127.0.0.1` from either app refers to the shared container network namespace. Chat history still works without a listener.

## Verify the stack

The [unit tests](tests/test_http.py) use local socket pairs and the checked-in configuration. The [live check](tests/smoke_chat.py) creates a unique synthetic account and channel, logs in through the proxy, sends a UTF-8 message, queries each backend directly and signs out. It leaves the synthetic data in the demo volumes. Run it in the proxy container so it can reach both internal ports.

```sh
docker compose exec -T proxy python -m unittest discover -s tests -v
docker compose exec -T proxy python tests/smoke_chat.py
```

Expect four passing unit tests and a line ending in `both nodes returned the same UTF-8 message`. The live check covers HTTP replication. It does not open a peer socket or verify recovery from a failed node.

## Troubleshooting and cleanup

| Symptom | Action |
| --- | --- |
| Port 8080 is busy | Stop the other local demo using the port. The HTTP host in the URL must also match the configured virtual host. |
| HTTP 502 | Use the exact `127.0.0.1:8080` URL. Check `docker compose ps` and `docker compose logs --tail 50 app1 app2`. |
| Sign-in fails after a restart | Register first in a new volume. If the stack restarted, log in again to obtain a new session. |
| A code or configuration edit is missing | Rebuild and recreate the stack with `docker compose up -d --build --wait`. |

Use `docker compose down` to stop and remove the containers. To **permanently erase both Docker demo databases**, use `docker compose down --volumes` instead. Neither command changes the checkout's `db/` files.
