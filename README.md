# Network-App

This local networking exercise extends the AsynapRous course framework. A threaded HTTP proxy alternates requests between two Python servers. The servers share session and chat updates over HTTP. A server can also send a JSON line to a connected TCP peer. The browser polls chat history once per second.

**Use only synthetic data on loopback.** The servers store accounts and messages in plain text. Internal replication assumes trusted participants. There is no TLS, durable retry queue or production access-control boundary. Never use real credentials. Docker isolates demo data from the checkout. Native runs can modify tracked files under `db/`.

## Run with Docker Compose

Start Docker with Linux containers. In the directory containing [compose.yaml](compose.yaml), run the following commands.

```sh
docker compose config --quiet
docker compose up -d --build --wait
docker compose ps
```

Open [http://127.0.0.1:8080/login.html](http://127.0.0.1:8080/login.html). Use the exact host and port in [proxy.conf](config/proxy.conf). Register two fictitious accounts in separate browser profiles, sign in, create a channel in one profile, then refresh the channel list and join it in the other. Send a message and compare both histories.

Only the proxy publishes a host port. Each backend keeps its own Docker volume. `docker compose down` stops the services and preserves those volumes. The [guide](GUIDE.md) covers the topology, test data, troubleshooting and a full reset.

## Run directly with Python

Use Python 3.13 with the standard library. Stop the Compose stack first. Use a disposable copy because both backends write to the same local `db/` directory. From the project root, run each command in a separate terminal, in order.

```sh
python -B start_sampleapp.py --server-ip 127.0.0.1 --server-port 9001
python -B start_sampleapp.py --server-ip 127.0.0.1 --server-port 9002
python -B start_proxy.py --server-ip 127.0.0.1 --server-port 8080
```

Use the same login page and chat steps as above. Stop each process with Ctrl+C.

## Verification

The [image build](Dockerfile) runs the HTTP unit tests. Run them again in a running stack, then test registration, login and delivery to both backends with a generated account and channel.

```sh
docker compose exec -T proxy python -m unittest discover -s tests -v
docker compose exec -T proxy python tests/smoke_chat.py
```

For native unit tests, no servers are needed.

```sh
python -B -m unittest discover -s tests -v
```

The tests cover HTTP request framing, header and body separation, and proxy configuration. The threaded path accepts one UTF-8 request per connection, with up to 64 KiB of headers and a fixed-length body up to 64 KiB. Chunked requests are unsupported.

In a separate two-server loopback check, a listener connected through one backend received only the send handled by that process. After synchronization, the history API returned both messages. A TCP connection belongs to the backend that opened it. This result does not establish delivery guarantees across hosts.

The 15 application routes are defined in [sampleapp.py](apps/sampleapp.py). The older form and test pages illustrate other course exercises and are outside this chat flow. The course headers describe terms of use. Confirm redistribution permission with the course owner before publishing a copy.
