"""Read one UTF-8 request for the threaded backend and proxy."""

from contextlib import suppress


def read_request(conn):
    """Read headers and exactly Content-Length bytes. One request per connection."""
    conn.settimeout(5)
    try:
        with conn.makefile("rb") as stream:
            headers = bytearray()
            length = None
            while True:
                line = stream.readline(65537)
                if not line and not headers:
                    return None
                if not line.endswith(b"\r\n") or len(headers) + len(line) > 65536:
                    raise ValueError("Incomplete or oversized header")
                headers.extend(line)
                if line == b"\r\n":
                    break
                if len(headers) == len(line):
                    if len(line.split()) != 3:
                        raise ValueError("Invalid request line")
                    continue
                name, sep, value = line.partition(b":")
                name, value = name.strip().lower(), value.strip()
                if not sep or name == b"transfer-encoding":
                    raise ValueError("Only fixed-length requests are supported")
                if name == b"content-length":
                    if length is not None or not value.isdigit():
                        raise ValueError("Invalid body length")
                    length = int(value)
                    if length > 65536:
                        raise ValueError("Body exceeds 64 KiB")
            body = stream.read(length or 0)
            if len(body) != (length or 0):
                raise ValueError("Incomplete body")
            return (headers + body).decode("utf-8")
    except (OSError, ValueError):
        with suppress(OSError):
            conn.sendall(b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
        return None
