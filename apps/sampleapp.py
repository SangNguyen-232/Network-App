#
# Copyright (C) 2026 pdnguyen of HCMC University of Technology VNU-HCM.
# All rights reserved.
# This file is part of the CO3093/CO3094 course,
# and is released under the "MIT License Agreement". Please see the LICENSE
# file that should have been included as part of this package.
#
# AsynapRous release
#
# The authors hereby grant to Licensee personal permission to use
# and modify the Licensed Source Code for the sole purpose of studying
# while attending the course
#


"""
app.sampleapp
~~~~~~~~~~~~~~~~~

"""

import re
import sys
import os
import importlib.util
import json
import socket
import uuid
import time
import asyncio
import base64
import inspect
import threading
from functools import wraps

from daemon import AsynapRous
from daemon.database import load_json, save_json, get_cluster_nodes_from_config

app = AsynapRous()

# --- 1. INITIALIZE DATABASE (PERSISTENCE) ---
# load user credentials (username-password pairs)
USERS_DB = load_json("users.json", {})

# load active sessions (session_id to username mapping)
CHANNELS_CONFIG = load_json("channels_config.json", {
    "general": {"members": []}
})
# File JSON rỗng {} vẫn được load — luôn có kênh general để register-peer / list-channels không vỡ
if "general" not in CHANNELS_CONFIG or not isinstance(CHANNELS_CONFIG.get("general"), dict):
    CHANNELS_CONFIG["general"] = {"members": []}
elif "members" not in CHANNELS_CONFIG["general"]:
    CHANNELS_CONFIG["general"]["members"] = []

# load chat histories
PEER_CHAT_HISTORY = load_json("peer_chats.json", {})
CHANNEL_CHAT_HISTORY = load_json("channel_chats.json", {"general": []})

CLUSTER_NODES = get_cluster_nodes_from_config()

# --- 2. TEMPORARY VARIABLES (IN-MEMORY) ---
SESSIONS = {} 
PEERS = {}
PEER_CONNECTIONS = {}

# Cổng tiến trình hiện tại (tránh đồng bộ cluster vào chính mình → trùng tin nhắn)
_SAMPLEAPP_PORT = None

# Debounce ghi peer_chats / channel_chats lên đĩa (giảm lag I/O)
_chat_disk_lock = threading.Lock()
_chat_disk_timer = None


# --- 3. HELPER FUNCTIONS ---

def _safe_json(body):
    try:
        return json.loads(body or "{}")
    except (json.JSONDecodeError, TypeError):
        return {}

def sync_to_disk():
    """Write in-memory data structures back to disk for persistence."""
    save_json("channels_config.json", CHANNELS_CONFIG)
    save_json("peer_chats.json", PEER_CHAT_HISTORY)
    save_json("channel_chats.json", CHANNEL_CHAT_HISTORY)


def _schedule_chat_disk_sync():
    """Ghi peer/channel chat ra đĩa sau một khoảng ngắn — gom nhiều tin liên tiếp thành một lần ghi."""
    global _chat_disk_timer
    with _chat_disk_lock:
        if _chat_disk_timer is not None:
            _chat_disk_timer.cancel()
        def _flush():
            global _chat_disk_timer
            with _chat_disk_lock:
                _chat_disk_timer = None
            save_json("peer_chats.json", PEER_CHAT_HISTORY)
            save_json("channel_chats.json", CHANNEL_CHAT_HISTORY)
        _chat_disk_timer = threading.Timer(0.4, _flush)
        _chat_disk_timer.daemon = True
        _chat_disk_timer.start()


def _fire_chat_cluster_sync(endpoint, payload):
    """Đồng bộ cluster không chặn worker HTTP (tránh treo/lag khi gửi tin)."""

    def _run():
        try:
            asyncio.run(sync_to_others(endpoint, payload))
        except RuntimeError:
            pass
        except Exception as e:
            print(f"[Sync BG] {e}")

    threading.Thread(target=_run, daemon=True).start()


def _peer_history_append(thread_key, chat_entry):
    """Thêm tin P2P, bỏ qua bản trùng (cùng msg_id hoặc cùng nội dung+cùng thời điểm với bản cuối)."""
    lst = PEER_CHAT_HISTORY.setdefault(thread_key, [])
    mid = chat_entry.get("msg_id")
    if mid and any(m.get("msg_id") == mid for m in lst):
        return
    if lst:
        last = lst[-1]
        if (
            last.get("sender") == chat_entry.get("sender")
            and last.get("receiver") == chat_entry.get("receiver")
            and last.get("message") == chat_entry.get("message")
            and last.get("timestamp") == chat_entry.get("timestamp")
        ):
            return
    lst.append(chat_entry)


def _channel_history_append(channel_name, chat_entry):
    """Thêm tin kênh, bỏ qua bản trùng."""
    lst = CHANNEL_CHAT_HISTORY.setdefault(channel_name, [])
    mid = chat_entry.get("msg_id")
    if mid and any(m.get("msg_id") == mid for m in lst):
        return
    if lst:
        last = lst[-1]
        if (
            last.get("sender") == chat_entry.get("sender")
            and last.get("message") == chat_entry.get("message")
            and last.get("timestamp") == chat_entry.get("timestamp")
        ):
            return
    lst.append(chat_entry)


async def sync_to_others(endpoint, payload):
    """
    """
    for node_ip, node_port in CLUSTER_NODES:
        if (
            _SAMPLEAPP_PORT is not None
            and int(node_port) == int(_SAMPLEAPP_PORT)
            and node_ip in ("127.0.0.1", "localhost", "::1")
        ):
            continue
        try:
            reader, writer = await asyncio.wait_for(
                asyncio.open_connection(node_ip, node_port),
                timeout=1.0
            )
            
            # reader, writer = await asyncio.open_connection(node_ip, node_port)

            body = json.dumps(payload)
            req = (
                f"POST {endpoint} HTTP/1.1\r\n"
                f"Host: {node_ip}:{node_port}\r\n"
                f"Content-Type: application/json\r\n"
                f"Content-Length: {len(body)}\r\n"
                f"X-Internal-Sync: True\r\n"
                f"\r\n"
                f"{body}"
            )
            
            writer.write(req.encode('utf-8'))
            await writer.drain() 
            await reader.read(1024) 
            writer.close()
            await writer.wait_closed()
        except ConnectionRefusedError:
            pass
        except Exception as e:
            print(f"[Sync Error] Không thể đồng bộ tới port {node_ip}:{node_port}: {e}")

# --- 4. AUTHENTICATION ---

def require_auth(func):
    is_async = inspect.iscoroutinefunction(func)
    
    # Hàm con dùng để kiểm tra và in log chi tiết
    def check_auth(headers):
        # print(f"\n--- [DEBUG AUTH] ĐANG KIỂM TRA CHO API: {func.__name__} ---")
        # print(f"Trạm 2 - Headers nhận được: {headers}")S
        
        if headers.get('x-internal-sync') == 'True' or headers.get('X-Internal-Sync') == 'True':
            return "SYNC_SYSTEM"
        
        cookie_header = headers.get("cookie", "") or headers.get("Cookie", "")
        # print(f"Trạm 3a - Chuỗi Cookie lấy ra từ Header: '{cookie_header}'")
        
        session_id = None
        if cookie_header:
            for pair in cookie_header.split(";"):
                if "=" in pair:
                    key, value = pair.strip().split("=", 1)
                    if key.strip().lower() == "session_id":
                        session_id = value.strip()
                        break
                        
        # print(f"Trạm 3b - Mã Token cắt được: '{session_id}'")
        # print(f"Trạm 4 - Danh sách SESSIONS trên RAM hiện tại: {SESSIONS}")
        
        if not session_id or session_id not in SESSIONS:
            print(f"❌ KẾT LUẬN: TỪ CHỐI (Unauthorized)\n")
            return None
        else:
            current_user = SESSIONS[session_id]
            print(f"✅ KẾT LUẬN: HỢP LỆ. User là: '{current_user}'\n")
            return current_user

    if is_async:
        @wraps(func)
        async def async_wrapper(headers, body, *args, **kwargs):
            user = check_auth(headers)
            if not user:
                return {"status": "error", "message": "Unauthorized"}, 401
            kwargs['current_user'] = user
            return await func(headers, body, *args, **kwargs)
        return async_wrapper
    else:
        @wraps(func)
        def sync_wrapper(headers, body, *args, **kwargs):
            user = check_auth(headers)
            if not user:
                return {"status": "error", "message": "Unauthorized"}, 401
            kwargs['current_user'] = user
            return func(headers, body, *args, **kwargs)
        return sync_wrapper

# --- 5. API ROUTES ---

@app.route('/login', methods=['POST'])
def login(headers, body):
    
    if headers.get('x-internal-sync') == 'True' or headers.get('X-Internal-Sync') == 'True':
        payload = _safe_json(body)
        user = payload.get("username")
        token = payload.get("session_token")
        if user and token:
            SESSIONS[token] = user
            print(f"[Sync] Đã đồng bộ session cho user: {user}")
            return {"ok": True}, 200
    
    auth_header = headers.get("authorization", "")
    if not auth_header.lower().startswith("basic "):
        return {"ok": False, "message": "Nghi thức xác thực không đúng"}, 401

    try:
        encoded = auth_header.split(" ")[1]
        decoded = base64.b64decode(encoded).decode("utf-8")
        user, pwd = decoded.split(":", 1)

        if USERS_DB.get(user) == pwd:
            token = str(uuid.uuid4())
            SESSIONS[token] = user
            
            payload = {"username": user, "session_token": token}
            asyncio.run(sync_to_others('/login', payload))
            print(f"[Auth] Đang phát sóng cập nhật Session cho các Node khác...")
            
            return {"ok": True, "session_token": token, "username": user}, 200
        
        return {"ok": False, "message": "Sai tài khoản hoặc mật khẩu"}, 401
    except Exception as e:
        print(f"[\033[91m LỖI NGHIÊM TRỌNG API LOGIN \033[0m] {e}")
        return {"ok": False, "message": f"Hệ thống sập vì lỗi: {e}"}, 500


@app.route('/logout', methods=['POST'])
@require_auth
def logout(headers, body, current_user=None):
    if headers.get('x-internal-sync') == 'True' or headers.get('X-Internal-Sync') == 'True':
        payload = _safe_json(body)
        user_to_logout = payload.get("username")
        
        keys_to_delete = [k for k, v in SESSIONS.items() if v == user_to_logout]
        for k in keys_to_delete:
            del SESSIONS[k]
            
        if user_to_logout in PEERS:
            del PEERS[user_to_logout]
        print(f"[Sync] Đã xóa session của user: {user_to_logout}")
        return {"status": "ok"}, 200
    
    cookie_header = headers.get("cookie", "")
    session_id = None
    if cookie_header:
        for pair in cookie_header.split(";"):
            if "=" in pair:
                key, value = pair.strip().split("=", 1)
                if key == "session_id":
                    session_id = value
                    break

    if session_id and session_id in SESSIONS:
        del SESSIONS[session_id]

    if current_user in PEERS:
        del PEERS[current_user]
        print(f"[Tracker] 🔴 Peer '{current_user}' đã rời mạng (Đăng xuất).")
    
    sync_payload = {"username": current_user}
    asyncio.run(sync_to_others('/logout', sync_payload))
        
    return {"status": "ok", "message": "Đã đăng xuất thành công"}, 200

@app.route('/register', methods=['POST'])
def register(headers, body):
    if headers.get('x-internal-sync') == 'True' or headers.get('X-Internal-Sync') == 'True':
        payload = _safe_json(body)
        user = payload.get("username")
        pwd = payload.get("password")
        if user and pwd:
            USERS_DB[user] = pwd
            save_json("users.json", USERS_DB)
            print(f"[Sync] Đã đồng bộ tài khoản mới: {user}")
        return {"ok": True}, 200
    
    auth_header = headers.get("authorization", "")
    if not auth_header.lower().startswith("basic "):
        return {"ok": False, "message": "Nghi thức xác thực không đúng"}, 400

    try:
        encoded = auth_header.split(" ")[1]
        decoded = base64.b64decode(encoded).decode("utf-8")
        user, pwd = decoded.split(":", 1)

        if user in USERS_DB:
            return {"ok": False, "message": "Username đã tồn tại!"}, 409
            
        USERS_DB[user] = pwd
        save_json("users.json", USERS_DB)
        print(f"[Auth] Tài khoản mới đã được tạo: {user}")
        
        sync_payload = {"username": user, "password": pwd}
        asyncio.run(sync_to_others('/register', sync_payload))
        
        return {"ok": True, "message": "Đăng ký thành công"}, 200
    except Exception as e:
        return {"ok": False, "message": f"Lỗi tạo tài khoản: {str(e)}"}, 500

@app.route("/register-peer", methods=["POST"])
@require_auth
def register_peer(headers, body, current_user=None):
    """"""
    payload = _safe_json(body)
    
    if headers.get('x-internal-sync') == 'True' or headers.get('X-Internal-Sync') == 'True':
        peer_id = payload.get("peer_id")
        ip = payload.get("ip")
        port = int(payload.get("port", 0))
        PEERS[peer_id] = {
            "peer_id": peer_id, 
            "ip": ip,
            "port": port,
            "last_seen": int(time.time()),
        }
        if peer_id not in CHANNELS_CONFIG["general"]["members"]:
            CHANNELS_CONFIG["general"]["members"].append(peer_id)
            sync_to_disk()
        print(f"[Sync] Đã đồng bộ trạng thái online của Peer: {peer_id}")
        return {"status": "ok"}, 200
        
    ip = payload.get("ip", "127.0.0.1")
    port = int(payload.get("port", 0))

    for p_info in PEERS.values():
        if p_info["ip"] == ip and p_info["port"] == port and p_info["peer_id"] != current_user:
            return {
                "status": "error",
                "message": f"Địa chỉ {ip}:{port} đã bị chiếm dụng bởi {p_info['peer_id']}!",
            }, 409

    PEERS[current_user] = {
        "peer_id": current_user, 
        "ip": ip,
        "port": port,
        "last_seen": int(time.time()),
    }

    if current_user not in CHANNELS_CONFIG["general"]["members"]:
        CHANNELS_CONFIG["general"]["members"].append(current_user)
        sync_to_disk()
        
    print(f"\n[Tracker] 🟢 Peer '{current_user}' vừa báo danh online tại {ip}:{port}")

    sync_payload = {"peer_id": current_user, "ip": ip, "port": port}
    _fire_chat_cluster_sync("/register-peer", sync_payload)

    return {
        "status": "ok",
        "peer_id": current_user,
        "message": "Đăng ký Peer thành công và đã sẵn sàng Broadcast.",
    }, 200

@app.route("/get-list", methods=["GET"])
@require_auth
def get_list(headers, body, current_user=None):
    """"""
    peer_list = [p for p in PEERS.values() if p["peer_id"] != current_user]
        
    return {"status": "ok", "peers": peer_list, "total": len(peer_list)}, 200


@app.route("/list-channels", methods=["GET"])
@require_auth
def list_channels(headers, body, current_user=None):
    """"""
    channel_info = []
    
    for name, data in CHANNELS_CONFIG.items():
        members = data.get("members", [])
        channel_info.append({
            "name": name,
            "member_count": len(members),
            "is_joined": current_user in members
        })
        
    print(f"[API] 🟡 '{current_user}' đang yêu cầu List Channels")

    return {
        "status": "ok",
        "channels": channel_info,
        "total": len(channel_info),
    }, 200

def get_thread_key(user1, user2):
    return "|".join(sorted([user1, user2]))

@app.route("/connect-peer", methods=["POST"])
@require_auth
def connect_peer(headers, body, current_user=None):
    """"""
    payload = _safe_json(body)
    
    if not payload and headers:
        for key in headers.keys():
            if 'target_peer_id' in key:
                payload = _safe_json(key)
                break

    target_peer = payload.get("target_peer_id")
    
    if not target_peer:
        print(f"[API] ⚠️ connect-peer thiếu target_peer_id. Body: {body}")
        return {"status": "error", "message": "Thiếu target_peer_id"}, 400

    if target_peer == current_user:
        return {"status": "error", "message": "Không thể tự tạo kết nối P2P với chính mình!"}, 400

    if target_peer in PEER_CONNECTIONS:
        return {"status": "ok", "message": f"Đã kết nối với {target_peer} từ trước."}, 200

    target_info = PEERS.get(target_peer)
    if not target_info:
        return {"status": "error", "message": "Peer này chưa online."}, 404

    target_ip = target_info.get("ip")
    target_port = int(target_info.get("port"))

    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.settimeout(3.0) 
        s.connect((target_ip, target_port))
        
        PEER_CONNECTIONS[target_peer] = s
        print(f"[P2P] 🔗 {current_user} đã kết nối thành công tới {target_peer}")
        return {"status": "ok", "message": f"Đã kết nối trực tiếp với {target_peer}"}, 200
    except Exception as e:
        print(f"[P2P] ❌ Lỗi kết nối tới {target_peer}: {e}")
        return {
            "status": "ok",
            "p2p": False,
            "message": "Không mở được kênh TCP trực tiếp; vẫn có thể chat qua server / lịch sử.",
        }, 200

@app.route("/send-peer", methods=["POST"])
@require_auth
def send_peer(headers, body, current_user=None):
    """"""
    payload = _safe_json(body)
    
    if not payload and headers:
        for key in headers.keys():
            if 'message' in key or 'target_peer_id' in key:
                payload = _safe_json(key)
                break

    if headers.get('x-internal-sync') == 'True' or headers.get('X-Internal-Sync') == 'True':
        thread_key = payload.get("thread_key")
        chat_entry = payload.get("chat_entry")
        if thread_key and chat_entry:
            _peer_history_append(thread_key, chat_entry)
            _schedule_chat_disk_sync()
            print(f"[Sync] Đã lưu lịch sử tin nhắn P2P")
        return {"status": "ok"}, 200

    target_peer = payload.get("target_peer_id")
    message = payload.get("message", "")

    if not target_peer or not message:
        return {"status": "error", "message": "Thiếu thông tin người nhận hoặc tin nhắn"}, 400

    chat_entry = {
        "msg_id": str(uuid.uuid4()),
        "sender": current_user,
        "receiver": target_peer,
        "message": message,
        "timestamp": int(time.time() * 1000),
    }

    s = PEER_CONNECTIONS.get(target_peer)
    if s:
        try:
            chat_packet = json.dumps({"type": "private", **chat_entry}) + "\n"
            s.sendall(chat_packet.encode("utf-8"))
        except Exception as e:
            PEER_CONNECTIONS.pop(target_peer, None)
            print(f"[P2P] Lỗi gửi tin, đứt kết nối với {target_peer}: {e}")

    thread_key = get_thread_key(current_user, target_peer)
    _peer_history_append(thread_key, chat_entry)
    _schedule_chat_disk_sync()

    sync_payload = {"thread_key": thread_key, "chat_entry": chat_entry}
    _fire_chat_cluster_sync("/send-peer", sync_payload)

    if s and target_peer in PEER_CONNECTIONS:
        return {"status": "ok", "message": "Đã gửi (kèm P2P trực tiếp nếu có)."}, 200
    return {"status": "ok", "message": "Đã gửi qua server; đối phương thấy khi tải lịch sử chat."}, 200


@app.route("/get-peer-history", methods=["POST"])
@require_auth
def get_peer_history(headers, body, current_user=None):
    payload = _safe_json(body)
    target_peer = payload.get("target_peer_id")
    after_timestamp = payload.get("after_timestamp", 0)
    
    if not target_peer:
        print(f"[API] ⚠️ get-peer-history thiếu target_peer_id. Body: {body}")
        return {"status": "error", "message": "Thiếu target_peer_id"}, 400

    thread_key = get_thread_key(current_user, target_peer)
    all_msgs = PEER_CHAT_HISTORY.get(thread_key, [])
    
    new_msgs = [msg for msg in all_msgs if msg["timestamp"] > after_timestamp]
    
    return {"status": "ok", "peer_id": target_peer, "messages": new_msgs}, 200


@app.route("/delete-peer-chat", methods=["POST"])
@require_auth
def delete_peer_chat(headers, body, current_user=None):
    payload = _safe_json(body)

    if headers.get("x-internal-sync") == "True" or headers.get("X-Internal-Sync") == "True":
        thread_key = payload.get("thread_key")
        if thread_key:
            PEER_CHAT_HISTORY.pop(thread_key, None)
            _schedule_chat_disk_sync()
            print(f"[Sync] Đã xóa lịch sử P2P thread: {thread_key}")
        return {"status": "ok"}, 200

    target_peer = payload.get("target_peer_id")
    if not target_peer:
        return {"status": "error", "message": "Thiếu target_peer_id"}, 400
    if target_peer == current_user:
        return {"status": "error", "message": "Không hợp lệ"}, 400

    thread_key = get_thread_key(current_user, target_peer)
    PEER_CHAT_HISTORY.pop(thread_key, None)
    _schedule_chat_disk_sync()
    _fire_chat_cluster_sync("/delete-peer-chat", {"thread_key": thread_key})

    return {"status": "ok", "message": "Đã xóa lịch sử chat với peer này."}, 200


# 7. APIs QUẢN LÝ VÀ CHAT KÊNH (CHANNEL & BROADCAST)

@app.route("/create-channel", methods=["POST"])
@require_auth
def create_channel(headers, body, current_user=None):
    payload = _safe_json(body)
    channel_name = payload.get("channel")
    
    if headers.get('x-internal-sync') == 'True' or headers.get('X-Internal-Sync') == 'True':
        creator = payload.get("username")
        if channel_name and channel_name not in CHANNELS_CONFIG:
            CHANNELS_CONFIG[channel_name] = {"members": [creator]}
            CHANNEL_CHAT_HISTORY[channel_name] = []
            sync_to_disk()
            print(f"[Sync] Đã đồng bộ tạo kênh: {channel_name}")
        return {"status": "ok"}, 200
    
    if not channel_name: return {"status": "error", "message": "Tên rỗng"}, 400
    if channel_name in CHANNELS_CONFIG: return {"status": "error", "message": "Kênh đã tồn tại"}, 409

    CHANNELS_CONFIG[channel_name] = {"members": [current_user]}
    CHANNEL_CHAT_HISTORY[channel_name] = []
    sync_to_disk()
    
    sync_payload = {"channel": channel_name, "username": current_user}
    asyncio.run(sync_to_others('/create-channel', sync_payload))
    
    return {"status": "ok", "message": f"Đã tạo kênh {channel_name}"}, 200


@app.route("/join-channel", methods=["POST"])
@require_auth
def join_channel(headers, body, current_user=None):
    payload = _safe_json(body)
    channel_name = payload.get("channel")
    
    if headers.get('x-internal-sync') == 'True' or headers.get('X-Internal-Sync') == 'True':
        joiner = payload.get("username")
        if channel_name in CHANNELS_CONFIG and joiner not in CHANNELS_CONFIG[channel_name]["members"]:
            CHANNELS_CONFIG[channel_name]["members"].append(joiner)
            sync_to_disk()
            print(f"[Sync] Đã đồng bộ thêm {joiner} vào kênh: {channel_name}")
        return {"status": "ok"}, 200
    
    if channel_name not in CHANNELS_CONFIG: return {"status": "error", "message": "Kênh không tồn tại"}, 404

    members = CHANNELS_CONFIG[channel_name]["members"]
    if current_user not in members:
        members.append(current_user)
        sync_to_disk()
        
    sync_payload = {"channel": channel_name, "username": current_user}
    asyncio.run(sync_to_others('/join-channel', sync_payload))
        
    return {"status": "ok", "message": "Đã tham gia"}, 200


@app.route("/broadcast-peer", methods=["POST"])
@require_auth
def broadcast_peer(headers, body, current_user=None):
    payload = _safe_json(body)
    
    if headers.get('x-internal-sync') == 'True' or headers.get('X-Internal-Sync') == 'True':
        channel_name = payload.get("channel")
        chat_entry = payload.get("chat_entry")
        if channel_name and chat_entry:
            _channel_history_append(channel_name, chat_entry)
            _schedule_chat_disk_sync()
            print(f"[Sync] Đã đồng bộ lịch sử tin nhắn Kênh: {channel_name}")
        return {"status": "ok"}, 200
    
    channel_name = payload.get("channel", "general")
    message = payload.get("message", "")

    if channel_name not in CHANNELS_CONFIG: return {"status": "error", "message": "Kênh không tồn tại"}, 404

    chat_entry = {
        "msg_id": str(uuid.uuid4()),
        "sender": current_user,
        "message": message,
        "timestamp": int(time.time() * 1000),
    }
    _channel_history_append(channel_name, chat_entry)
    _schedule_chat_disk_sync()

    sync_payload = {"channel": channel_name, "chat_entry": chat_entry}
    _fire_chat_cluster_sync("/broadcast-peer", sync_payload)

    members = CHANNELS_CONFIG[channel_name]["members"]
    sent_count = 0
    
    for peer_id in members:
        if peer_id == current_user: continue 
        s = PEER_CONNECTIONS.get(peer_id)
        if s:
            try:
                broadcast_packet = json.dumps({"type": "channel", "channel": channel_name, **chat_entry}) + "\n"
                s.sendall(broadcast_packet.encode("utf-8"))
                sent_count += 1
            except:
                pass

    return {"status": "ok", "delivered_to": sent_count}, 200


@app.route("/get-channel-history", methods=["POST"])
@require_auth
def get_channel_history(headers, body, current_user=None):
    payload = _safe_json(body)
    channel_name = payload.get("channel", "general")
    after_timestamp = payload.get("after_timestamp", 0)
    
    all_msgs = CHANNEL_CHAT_HISTORY.get(channel_name, [])
    new_msgs = [msg for msg in all_msgs if msg["timestamp"] > after_timestamp]
    
    return {"status": "ok", "channel": channel_name, "messages": new_msgs}, 200


@app.route("/delete-channel-chat", methods=["POST"])
@require_auth
def delete_channel_chat(headers, body, current_user=None):
    payload = _safe_json(body)

    if headers.get("x-internal-sync") == "True" or headers.get("X-Internal-Sync") == "True":
        channel_name = payload.get("channel")
        if channel_name:
            CHANNEL_CHAT_HISTORY[channel_name] = []
            _schedule_chat_disk_sync()
            print(f"[Sync] Đã xóa lịch sử kênh: {channel_name}")
        return {"status": "ok"}, 200

    channel_name = payload.get("channel")
    if not channel_name:
        return {"status": "error", "message": "Thiếu tên kênh"}, 400
    if channel_name not in CHANNELS_CONFIG:
        return {"status": "error", "message": "Kênh không tồn tại"}, 404
    if current_user not in CHANNELS_CONFIG[channel_name].get("members", []):
        return {"status": "error", "message": "Bạn chưa tham gia kênh này"}, 403

    CHANNEL_CHAT_HISTORY[channel_name] = []
    _schedule_chat_disk_sync()
    _fire_chat_cluster_sync("/delete-channel-chat", {"channel": channel_name})

    return {"status": "ok", "message": "Đã xóa lịch sử tin trong kênh."}, 200


def create_sampleapp(ip, port):
    global _SAMPLEAPP_PORT
    _SAMPLEAPP_PORT = int(port)
    # Prepare and launch the RESTful application
    app.prepare_address(ip, port)
    app.run()

