#
# Copyright (C) 2026 pdnguyen of HCMC University of Technology VNU-HCM.
# All rights reserved.
# This file is part of the CO3093/CO3094 course.
#
# AsynapRous release
#
# The authors hereby grant to Licensee personal permission to use
# and modify the Licensed Source Code for the sole purpose of studying
# while attending the course
#


import json
from urllib.parse import unquote
from urlparse import urlparse

def build_p2p_http_request(ip, port, path, payload_dict):
    """
    packed JSON data into a well-formed HTTP POST request string ready to be sent over a socket.
    
    :param ip: ip of receiving Peer
    :param port: Port number of receiving Peer
    :param path: API path of receiving Peer (e.g., '/p2p-receive')
    :param payload_dict: Dictionary containing the data to be sent (e.g., {"message": "Hello"})
    :return: Byte string (bytes) ready to be sent over a socket
    """

    body = json.dumps(payload_dict)
    
    
    request = (
        f"POST {path} HTTP/1.1\r\n"
        f"Host: {ip}:{port}\r\n"
        f"Content-Type: application/json\r\n"
        f"Content-Length: {len(body.encode('utf-8'))}\r\n"
        f"\r\n"
        f"{body}"
    )
    
    return request.encode('utf-8')

def get_auth_from_url(url):
    """Given a url with authentication components, extract them into a tuple of
    username,password.

    :rtype: (str,str)
    """
    parsed = urlparse(url)

    try:
        auth = (unquote(parsed.username), unquote(parsed.password))
    except (AttributeError, TypeError):
        auth = ("", "")

    return auth