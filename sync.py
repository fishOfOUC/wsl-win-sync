#!/usr/bin/env python3
"""
wsl-win-sync v2 - 去中心化 P2P 双向文件同步网络
=================================================

设计目标: 像区块链一样, 每个节点独立, 任何节点(包括第一个启动的)消失
网络依然稳定运行, 新节点也能自动发现网络加入。

核心机制:
  1. 自动端口协商: 从固定端口开始, 被占用则递增找空闲
  2. 局域网 UDP 广播发现: 新节点广播 HELLO, 所有在线节点回复,
     从而不依赖任何单一引导节点即可发现全网。
  3. gossip 传播: 节点表在节点间互相传播, 每个节点持有完整副本,
     并持久化到本地, 重启自恢复。
  4. 心跳: 定期互相 ping, 发现并移除死节点。
  5. 固定端口兜底: 也尝试连接约定端口与持久化节点。

用法:
  python3 sync.py <目录> [--base-port PORT] [--bootstrap ip:port]
"""

import os
import sys
import json
import time
import socket
import hashlib
import struct
import threading
import traceback
import argparse
from collections import OrderedDict

# ---------------------------------------------------------------- 常量
DEFAULT_BASE_PORT = 9000
SCAN_INTERVAL = 2.0
HEARTBEAT_INTERVAL = 5.0
PEER_TIMEOUT = 20.0
GOSSIP_INTERVAL = 8.0
CHUNK_SIZE = 1024 * 1024
PEER_STORE_FILE = "peers.json"
NODE_STORE_FILE = "node.json"
DEFAULT_IGNORES = {".git", ".svn", ".hg", "__pycache__", ".cache",
                   ".DS_Store", "Thumbs.db", "node_modules", ".wsync"}

# ---------------------------------------------------------------- 平台识别
def detect_os() -> str:
    if sys.platform.startswith("win"):
        return "windows"
    try:
        with open("/proc/version") as f:
            ver = f.read().lower()
            if "microsoft" in ver or "wsl" in ver:
                return "wsl"
    except OSError:
        pass
    if sys.platform.startswith("linux"):
        return "linux"
    if sys.platform == "darwin":
        return "mac"
    return sys.platform


# ---------------------------------------------------------------- 工具函数
def should_ignore(name: str) -> bool:
    if name in DEFAULT_IGNORES:
        return True
    return name.endswith(".pyc") or name.endswith(".sync-tmp")


def normalize_root(p: str) -> str:
    return os.path.abspath(os.path.expanduser(p))


def rel_path(root: str, path: str) -> str:
    return os.path.relpath(path, root).replace(os.sep, "/")


def path_join(root: str, rel: str) -> str:
    return os.path.join(root, *rel.split("/"))


def get_local_ips() -> list:
    ips = []
    try:
        for info in socket.getaddrinfo(socket.gethostname(), None, socket.AF_INET):
            ip = info[4][0]
            if ip not in ips and not ip.startswith("127."):
                ips.append(ip)
    except OSError:
        pass
    if not ips:
        try:
            s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            s.connect(("8.8.8.8", 80))
            ips.append(s.getsockname()[0])
            s.close()
        except OSError:
            pass
    if "127.0.0.1" not in ips:
        ips.append("127.0.0.1")
    return ips


def get_broadcast_addr(ip: str) -> str:
    parts = ip.split(".")
    if len(parts) == 4:
        return ".".join(parts[:3] + ["255"])
    return "255.255.255.255"


def make_node_id(ip, port, root):
    raw = f"{ip}:{port}:{root}".encode()
    return hashlib.sha1(raw).hexdigest()[:12]


# ---------------------------------------------------------------- 文件元数据
class FileMeta:
    __slots__ = ("path", "size", "mtime", "is_dir")
    def __init__(self, path, size=0, mtime=0.0, is_dir=False):
        self.path = path; self.size = size; self.mtime = mtime; self.is_dir = is_dir
    def to_dict(self):
        return {"path": self.path, "size": self.size,
                "mtime": self.mtime, "is_dir": self.is_dir}
    @classmethod
    def from_dict(cls, d):
        return cls(d["path"], d.get("size", 0), d.get("mtime", 0.0),
                   d.get("is_dir", False))


def scan_tree(root: str) -> dict:
    snapshot = {}
    root = normalize_root(root)
    for dirpath, dirnames, filenames in os.walk(root):
        dirnames[:] = [d for d in dirnames if not should_ignore(d)]
        for f in filenames:
            if should_ignore(f):
                continue
            full = os.path.join(dirpath, f)
            try:
                st = os.stat(full)
                rel = rel_path(root, full)
                snapshot[rel] = FileMeta(rel, st.st_size, st.st_mtime)
            except (OSError, PermissionError):
                continue
    return snapshot


# ---------------------------------------------------------------- 网络消息
def send_msg(sock, obj):
    data = json.dumps(obj).encode("utf-8")
    sock.sendall(len(data).to_bytes(4, "big") + data)


def recv_msg(sock):
    header = recv_exact(sock, 4)
    if header is None:
        raise ConnectionError("closed")
    n = int.from_bytes(header, "big")
    payload = recv_exact(sock, n)
    if payload is None:
        raise ConnectionError("closed")
    return json.loads(payload.decode("utf-8"))


def recv_exact(sock, n):
    buf = bytearray()
    while len(buf) < n:
        data = sock.recv(n - len(buf))
        if not data:
            return None
        buf.extend(data)
    return bytes(buf)


def send_raw(sock, data: bytes):
    sock.sendall(len(data).to_bytes(8, "big") + data)


def recv_raw(sock):
    header = recv_exact(sock, 8)
    if header is None:
        raise ConnectionError("closed")
    n = int.from_bytes(header, "big")
    return recv_exact(sock, n) or b""


# ---------------------------------------------------------------- 同步引擎
class SyncEngine:
    def __init__(self, root: str):
        self.root = normalize_root(root)
        self._io_lock = threading.Lock()

    def scan(self) -> dict:
        with self._io_lock:
            return scan_tree(self.root)

    def apply_file(self, rel, data, mtime):
        with self._io_lock:
            dest = path_join(self.root, rel)
            os.makedirs(os.path.dirname(dest) or self.root, exist_ok=True)
            tmp = dest + ".sync-tmp"
            with open(tmp, "wb") as f:
                f.write(data)
            if os.path.exists(dest):
                os.remove(dest)
            os.rename(tmp, dest)
            if mtime:
                try: os.utime(dest, (mtime, mtime))
                except OSError: pass

    def delete_file(self, rel):
        with self._io_lock:
            target = path_join(self.root, rel)
            try:
                if os.path.isfile(target):
                    os.remove(target)
                    return True
            except OSError:
                pass
            return False


# ---------------------------------------------------------------- 节点信息
class Node:
    def __init__(self, node_id, ip, port, os_name, root, udp_port=None):
        self.id = node_id
        self.ip = ip
        self.port = port
        self.udp_port = udp_port or port
        self.os = os_name
        self.root = root
        self.last_seen = time.time()
        self.online = True

    def to_dict(self):
        return {"id": self.id, "ip": self.ip, "port": self.port,
                "udp_port": self.udp_port, "os": self.os,
                "root": self.root, "last_seen": self.last_seen,
                "online": self.online}

    @classmethod
    def from_dict(cls, d):
        n = cls(d["id"], d["ip"], d["port"], d.get("os", "?"),
                d.get("root", ""), d.get("udp_port", d["port"]))
        n.last_seen = d.get("last_seen", time.time())
        n.online = d.get("online", True)
        return n

    def key(self):
        return f"{self.ip}:{self.port}:{self.root}"

    def identity(self):
        """节点身份标识 (不含IP): 端口+目录。用于跨IP去重。"""
        return f"{self.port}:{self.root}"

    def __repr__(self):
        return f"<Node {self.os} {self.ip}:{self.port} {self.root}>"


# ---------------------------------------------------------------- 端口协商
def find_free_port(base_port: int, max_tries: int = 200) -> int:
    for port in range(base_port, base_port + max_tries):
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            try:
                s.bind(("0.0.0.0", port))
                return port
            except OSError:
                continue
    raise RuntimeError("无法找到空闲端口")


# ---------------------------------------------------------------- 节点注册表
class Registry:
    def __init__(self, self_node: Node, store_dir: str):
        self.self_node = self_node
        self.store_dir = store_dir
        self._nodes = OrderedDict()
        self._lock = threading.Lock()
        self._nodes[self.self_node.key()] = self.self_node

    def add(self, node: Node):
        with self._lock:
            node.last_seen = time.time()
            self._nodes[node.key()] = node

    def merge(self, nodes) -> list:
        added = []
        for d in nodes:
            try:
                n = Node.from_dict(d) if isinstance(d, dict) else d
            except Exception:
                continue
            if n.key() == self.self_node.key():
                continue
            with self._lock:
                old = self._nodes.get(n.key())
                if old is None:
                    # 查找是否已有同一 identity (port+root) 但不同 IP 的条目
                    dup = None
                    for k, ex in self._nodes.items():
                        if (ex.identity() == n.identity()
                                and ex.key() != self.self_node.key()):
                            dup = ex
                            break
                    if dup is not None:
                        # 保留非回环 IP 的条目, 只更新信息, 不改变在线状态
                        if not n.ip.startswith("127.") or dup.ip.startswith("127."):
                            dup.last_seen = time.time()
                        continue
                    # 新节点: 默认 online(待心跳验证); 但若已知其离线则保持离线
                    self._nodes[n.key()] = n
                    added.append(n)
                else:
                    # 已存在: 仅更新最近时间与信息, 不改变 online 状态
                    # (online 状态只由心跳 ping 成功/失败决定)
                    old.last_seen = time.time()
        return added

    def remove(self, key: str):
        with self._lock:
            self._nodes.pop(key, None)

    def mark_offline(self, key: str):
        with self._lock:
            if key in self._nodes:
                self._nodes[key].online = False

    def get_all(self) -> list:
        with self._lock:
            return list(self._nodes.values())

    def get_online(self) -> list:
        with self._lock:
            return [n for n in self._nodes.values() if n.online
                    and n.key() != self.self_node.key()]

    def find_by_root(self, root: str) -> list:
        with self._lock:
            r = normalize_root(root)
            return [n for n in self._nodes.values()
                    if normalize_root(n.root) == r and n.key() != self.self_node.key()]

    def get(self, key: str):
        with self._lock:
            return self._nodes.get(key)

    def persist(self):
        try:
            os.makedirs(self.store_dir, exist_ok=True)
            path = os.path.join(self.store_dir, PEER_STORE_FILE)
            data = {
                "self": self.self_node.to_dict(),
                "peers": [n.to_dict() for n in self.get_all()
                          if n.key() != self.self_node.key()]
            }
            tmp = path + ".tmp"
            with open(tmp, "w") as f:
                json.dump(data, f, indent=2)
            os.replace(tmp, path)
        except Exception:
            pass

    def load(self) -> list:
        try:
            path = os.path.join(self.store_dir, PEER_STORE_FILE)
            if not os.path.exists(path):
                return []
            with open(path) as f:
                data = json.load(f)
            return data.get("peers", [])
        except Exception:
            return []


# ---------------------------------------------------------------- 同步会话 (v1 复用)
class SyncSession:
    """一条配对的同步连接。leader 主导, 另一个只响应。"""
    def __init__(self, engine: SyncEngine, sock, is_leader: bool,
                 peer_node: Node, on_close=None, logger=None):
        self.engine = engine
        self.sock = sock
        self.is_leader = is_leader
        self.peer_node = peer_node
        self.on_close = on_close
        self.logger = logger or self._default_log
        self.running = True

    def _default_log(self, msg):
        print(msg)

    def start(self):
        threading.Thread(target=self._run, daemon=True).start()

    def stop(self):
        self.running = False

    def _run(self):
        try:
            if self.is_leader:
                self._leader_loop()
            else:
                self._responder_loop()
        except (ConnectionError, OSError, EOFError) as e:
            pass
        except Exception as e:
            traceback.print_exc()
        finally:
            self.running = False
            try: self.sock.close()
            except OSError: pass
            if self.on_close:
                self.on_close(self)

    # ---- leader ----
    def _leader_loop(self):
        while self.running:
            try:
                self._coordinate_sync()
            except (ConnectionError, OSError, EOFError):
                break
            except Exception:
                traceback.print_exc()
            time.sleep(SCAN_INTERVAL)

    def _coordinate_sync(self):
        own = self.engine.scan()
        send_msg(self.sock, {"type": "snapshot",
                             "files": [m.to_dict() for m in own.values()]})
        msg = recv_msg(self.sock)
        while msg.get("type") != "snapshot":
            msg = recv_msg(self.sock)
        remote = {m["path"]: FileMeta.from_dict(m) for m in msg["files"]}
        self._apply_deltas(own, remote)
        try:
            send_msg(self.sock, {"type": "sync_done"})
        except OSError:
            pass

    def _apply_deltas(self, local, remote):
        lp, rp = set(local.keys()), set(remote.keys())
        to_download = [p for p in rp - lp if not remote[p].is_dir]
        for p in rp & lp:
            r, l = remote[p], local[p]
            if r.is_dir or l.is_dir: continue
            if r.mtime > l.mtime + 1e-6 and r.size != l.size:
                to_download.append(p)
        to_upload = [p for p in lp - rp if not local[p].is_dir]
        for p in rp & lp:
            r, l = remote[p], local[p]
            if r.is_dir or l.is_dir: continue
            if l.mtime > r.mtime + 1e-6 and l.size != r.size:
                to_upload.append(p)
        for rel in to_download:
            if not self.running: return
            self.logger(f"  ↓ 下载: {rel}")
            try: self._download_file(rel)
            except Exception as e: self.logger(f"  ! 下载失败 {rel}: {e}")
        for rel in to_upload:
            if not self.running: return
            self.logger(f"  ↑ 上传: {rel}")
            try: self._upload_file(rel)
            except Exception as e: self.logger(f"  ! 上传失败 {rel}: {e}")

    def _download_file(self, rel):
        send_msg(self.sock, {"type": "get_file", "path": rel})
        reply = recv_msg(self.sock)
        if reply.get("type") != "file_data":
            raise ConnectionError("bad file_data")
        data = bytearray()
        while True:
            chunk = recv_raw(self.sock)
            if len(chunk) == 0: break
            data.extend(chunk)
        self.engine.apply_file(rel, bytes(data), reply.get("mtime", 0))

    def _upload_file(self, rel):
        src = path_join(self.engine.root, rel)
        st = os.stat(src)
        send_msg(self.sock, {"type": "put_file", "path": rel, "mtime": st.st_mtime})
        reply = recv_msg(self.sock)
        if reply.get("type") != "ready":
            raise ConnectionError("bad ready")
        with open(src, "rb") as f:
            while True:
                data = f.read(CHUNK_SIZE)
                if not data: break
                send_raw(self.sock, data)
        send_raw(self.sock, b"")
        reply = recv_msg(self.sock)
        if reply.get("type") != "ack":
            raise ConnectionError("bad ack")

    # ---- responder ----
    def _responder_loop(self):
        while self.running:
            msg = recv_msg(self.sock)
            t = msg.get("type")
            if t == "snapshot":
                self.remote_snapshot = {m["path"]: FileMeta.from_dict(m)
                                        for m in msg["files"]}
                own = self.engine.scan()
                send_msg(self.sock, {"type": "snapshot",
                                     "files": [m.to_dict() for m in own.values()]})
            elif t == "get_file":
                self._handle_get_file(msg["path"])
            elif t == "put_file":
                self._handle_put_file(msg)
            elif t == "delete":
                self.engine.delete_file(msg["path"])
                send_msg(self.sock, {"type": "ack"})
            elif t == "sync_done":
                pass
            else:
                pass

    # ---- responder handlers ----
    def _handle_get_file(self, rel):
        try:
            src = path_join(self.engine.root, rel)
            st = os.stat(src)
            send_msg(self.sock, {"type": "file_data", "path": rel,
                                 "mtime": st.st_mtime})
            with open(src, "rb") as f:
                while True:
                    data = f.read(CHUNK_SIZE)
                    if not data: break
                    send_raw(self.sock, data)
            send_raw(self.sock, b"")
        except Exception as e:
            try: send_msg(self.sock, {"type": "error", "msg": str(e)})
            except OSError: pass

    def _handle_put_file(self, msg):
        rel = msg["path"]
        mtime = msg.get("mtime", 0)
        send_msg(self.sock, {"type": "ready"})
        data = bytearray()
        while True:
            chunk = recv_raw(self.sock)
            if len(chunk) == 0: break
            data.extend(chunk)
        self.engine.apply_file(rel, bytes(data), mtime)
        send_msg(self.sock, {"type": "ack"})


# ---------------------------------------------------------------- 占位

# ---------------------------------------------------------------- 去中心化节点
class SyncNode:
    """
    一个去中心化的同步节点。
    - 自动选定端口并监听 (TCP + UDP 发现)
    - 通过 UDP 广播发现其他节点, 不依赖任何单一引导节点
    - 维护全量节点表 (Registry), 持久化到本地
    - 心跳检测在线/离线
    - 管理本目录的同步配对
    """

    def __init__(self, root: str, base_port: int = DEFAULT_BASE_PORT,
                 bootstrap: str = None, scan_range: int = 40,
                 verbose: bool = True):
        self.root = normalize_root(root)
        self.os_name = detect_os()
        self.ips = get_local_ips()
        self.base_port = base_port
        self.bootstrap = bootstrap
        self.verbose = verbose
        self._udp_scan_range = scan_range  # UDP 广播探测的端口范围宽度

        # 端口协商
        self.port = find_free_port(base_port)
        self.udp_port = self.port  # UDP 发现端口 = TCP 端口 (保证唯一)
        self.udp_socket = None
        self.tcp_socket = None

        # 本节点信息
        self.node_id = make_node_id(self.ips[0], self.port, self.root)
        self.self_node = Node(self.node_id, self.ips[0], self.port,
                              self.os_name, self.root, self.udp_port)

        # 注册表 (节点表)
        self.store_dir = os.path.join(self.root, ".wsync")
        self.registry = Registry(self.self_node, self.store_dir)

        # 同步引擎与会话
        self.engine = SyncEngine(self.root)
        self.sessions = []          # 活跃同步会话
        self._sess_lock = threading.Lock()

        # 控制标志
        self.running = True
        self._lock = threading.Lock()

        # 状态
        self.log_lines = []
        self._log_lock = threading.Lock()
        self.log_file = None          # 日志文件句柄 (None=不写文件)

    # ---------------- 日志 ----------------
    def _open_log(self):
        """打开日志文件 (默认写入 <root>/.wsync/sync.log)。"""
        try:
            os.makedirs(self.store_dir, exist_ok=True)
            path = os.path.join(self.store_dir, "sync.log")
            self.log_file = open(path, "a", encoding="utf-8")
        except OSError:
            self.log_file = None

    def log(self, msg: str, echo: bool = False):
        """记录日志。默认只写文件; echo=True 或 verbose 时同时输出到终端。"""
        line = f"[{time.strftime('%H:%M:%S')}] {msg}"
        with self._log_lock:
            if self.log_file:
                try:
                    self.log_file.write(line + "\n")
                    self.log_file.flush()
                except OSError:
                    pass
            self.log_lines.append(line)
            if len(self.log_lines) > 500:
                self.log_lines = self.log_lines[-500:]
        # 终端输出: 仅当 verbose 或显式 echo
        if self.verbose or echo:
            print(line)

    # ================================================================
    # 端口协商 / 网络启动
    # ================================================================
    def start_listeners(self):
        self._open_log()
        # TCP 监听 (同步 + 发现握手)
        self.tcp_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.tcp_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.tcp_socket.bind(("0.0.0.0", self.port))
        self.tcp_socket.listen(16)
        self.tcp_socket.settimeout(1.0)
        threading.Thread(target=self._tcp_accept_loop, daemon=True).start()

        # UDP 监听 (广播发现)
        try:
            self.udp_socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            self.udp_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            self.udp_socket.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
            self.udp_socket.bind(("", self.udp_port))
            self.udp_socket.settimeout(1.0)
            threading.Thread(target=self._udp_listen_loop, daemon=True).start()
            self.log(f"UDP 发现监听 {self.udp_port}")
        except OSError as e:
            self.log(f"UDP 发现端口 {self.udp_port} 不可用: {e} (降级为无广播)")

        self.log(f"节点 {self.self_node.id} 已启动: {self.self_node}")
        self.log(f"  目录: {self.root}")
        self.log(f"  TCP: 0.0.0.0:{self.port}  (从基准端口 {self.base_port} 自动协商)")

        # 持久化本节点
        self._persist_self()

    def _persist_self(self):
        try:
            os.makedirs(self.store_dir, exist_ok=True)
            path = os.path.join(self.store_dir, NODE_STORE_FILE)
            with open(path, "w") as f:
                json.dump(self.self_node.to_dict(), f, indent=2)
        except Exception:
            pass

    # ---------------- TCP 接受循环 ----------------
    def _tcp_accept_loop(self):
        while self.running:
            try:
                conn, addr = self.tcp_socket.accept()
                conn.settimeout(None)
                threading.Thread(target=self._handle_tcp_conn,
                                 args=(conn, addr), daemon=True).start()
            except socket.timeout:
                continue
            except OSError:
                break

    def _handle_tcp_conn(self, conn, addr):
        """处理一条 TCP 连接: 可能是发现/handshake 或同步请求。"""
        try:
            # 首条消息必须是握手 hello
            msg = recv_msg(conn)
            t = msg.get("type")
            if t == "sync_hello":
                # 同步配对连接
                peer_node = Node.from_dict(msg["node"])
                self.log(f"收到同步连接来自 {peer_node}")
                self.registry.add(peer_node)
                send_msg(conn, {"type": "sync_ready",
                                "node": self.self_node.to_dict()})
                sess = SyncSession(self.engine, conn, is_leader=False,
                                   peer_node=peer_node,
                                   on_close=self._on_sess_close,
                                   logger=self.log)
                with self._sess_lock:
                    self.sessions.append(sess)
                sess.start()
                # 同步连接全程由会话管理, 此处返回
                return
            elif t == "hello":
                # 发现握手: 交换节点信息 + 全量节点表
                peer_node = Node.from_dict(msg["node"])
                self.registry.add(peer_node)
                # 回复自己的信息 + 全量节点表
                send_msg(conn, {
                    "type": "hello_reply",
                    "node": self.self_node.to_dict(),
                    "peers": [n.to_dict() for n in self.registry.get_all()
                              if n.key() != self.self_node.key()]
                })
                # 发送完毕后连接关闭
                conn.close()
            elif t == "ping":
                send_msg(conn, {"type": "pong",
                                "node": self.self_node.to_dict()})
                conn.close()
            else:
                conn.close()
        except (ConnectionError, OSError):
            try: conn.close()
            except OSError: pass
        except Exception:
            try: conn.close()
            except OSError: pass

    # ---------------- UDP 发现 ----------------
    def _udp_listen_loop(self):
        while self.running and self.udp_socket:
            try:
                data, addr = self.udp_socket.recvfrom(2048)
                self._handle_udp(data, addr)
            except socket.timeout:
                continue
            except OSError:
                break

    def _handle_udp(self, data, addr):
        try:
            payload = json.loads(data.decode("utf-8"))
        except Exception:
            return
        t = payload.get("type")
        if t == "discover":
            # 有人广播寻找节点 -> 记下它并回复自己/全表
            try:
                sender = Node.from_dict(payload["node"])
                # 补全发送者的网络地址 (广播可能匿名)
                sender.ip = addr[0]
                self.registry.add(sender)
            except Exception:
                pass
            reply = {
                "type": "discover_reply",
                "node": self.self_node.to_dict(),
                "peers": [n.to_dict() for n in self.registry.get_all()
                          if n.key() != self.self_node.key()]
            }
            try:
                if self.udp_socket:
                    self.udp_socket.sendto(
                        json.dumps(reply).encode("utf-8"), addr)
            except OSError:
                pass
        elif t == "discover_reply":
            # 收到某节点的回复 -> 合并
            node = Node.from_dict(payload["node"])
            self.registry.add(node)
            added = self.registry.merge(payload.get("peers", []))
            self.log(f"发现节点 {node}")
            # 对新发现的节点进行 TCP 确认(握手)
            for n in added:
                self._tcp_handshake(n)

    def broadcast_discover(self):
        """通过 UDP 广播查找全网节点 (不依赖特定引导节点)。
        由于每个节点 UDP 发现端口 = 自己的 TCP 端口(各不相同),
        所以需要向基准端口附近的一段范围广播, 以确保覆盖所有在线节点。"""
        if not self.udp_socket:
            return
        msg = {"type": "discover", "node": self.self_node.to_dict()}
        data = json.dumps(msg).encode("utf-8")
        # 目标端口: 基准端口起的一段范围 + 已知节点的udp端口
        targets = set(range(self.base_port, self.base_port + self._udp_scan_range))
        for n in self.registry.get_all():
            targets.add(n.udp_port)
        bcasts = set()
        for ip in self.ips:
            bcasts.add(get_broadcast_addr(ip))
        for bcast in bcasts:
            for port in targets:
                try:
                    self.udp_socket.sendto(data, (bcast, port))
                except OSError:
                    pass
        self.log(f"广播发现: {len(targets)} 个端口 x {len(bcasts)} 个子网")

    # ---------------- TCP 主动握手 / 探测 ----------------
    def _tcp_handshake(self, node: Node):
        """主动连接一个节点进行发现握手, 交换全网信息。"""
        try:
            sock = socket.create_connection((node.ip, node.port), timeout=5)
            send_msg(sock, {"type": "hello", "node": self.self_node.to_dict()})
            reply = recv_msg(sock)
            if reply.get("type") == "hello_reply":
                peer = Node.from_dict(reply["node"])
                self.registry.add(peer)
                self.registry.merge(reply.get("peers", []))
            sock.close()
        except (OSError, ConnectionError):
            # 无法连接, 标记离线
            self.registry.mark_offline(node.key())

    def ping_node(self, node: Node) -> bool:
        """Ping 一个节点判断是否存活。"""
        try:
            sock = socket.create_connection((node.ip, node.port), timeout=3)
            send_msg(sock, {"type": "ping", "node": self.self_node.to_dict()})
            reply = recv_msg(sock)
            sock.close()
            ok = reply.get("type") == "pong"
            if ok:
                peer = Node.from_dict(reply["node"])
                peer.online = True
                self.registry.add(peer)
            return ok
        except (OSError, ConnectionError):
            return False

    # ================================================================
    # 后台任务: 发现 / 心跳 / 故障检测 / gossip
    # ================================================================
    def start_background_tasks(self):
        threading.Thread(target=self._discovery_loop, daemon=True).start()
        threading.Thread(target=self._heartbeat_loop, daemon=True).start()
        threading.Thread(target=self._gossip_loop, daemon=True).start()

    def _discovery_loop(self):
        """启动后立即广播发现, 然后定期广播。"""
        time.sleep(0.5)
        self.broadcast_discover()
        # 兜底: 尝试连接 bootstrap 或持久化节点
        self._bootstrap_join()
        # 定期重新广播发现, 让新节点能加入
        while self.running:
            time.sleep(12)
            self.broadcast_discover()

    def _bootstrap_join(self):
        """通过 bootstrap 参数或持久化节点表加入网络 (兜底)。"""
        targets = []
        if self.bootstrap:
            try:
                host, port = self.bootstrap.rsplit(":", 1)
                port = int(port)
                # 尝试多个本机 ip 找到能连通的
                for ip in self.ips:
                    targets.append((host, port))
                    break
            except Exception:
                pass
        # 从持久化加载
        for d in self.registry.load():
            try:
                n = Node.from_dict(d)
                targets.append((n.ip, n.port))
            except Exception:
                continue
        # 去重
        seen = set()
        for host, port in targets:
            if (host, port) in seen:
                continue
            seen.add((host, port))
            try:
                self.log(f"尝试连接已知节点 {host}:{port}")
                n = Node(None, host, port, "?", "")
                self._tcp_handshake(n)
            except Exception:
                continue

    def _heartbeat_loop(self):
        """周期性 ping 所有在线节点, 清理死节点。"""
        while self.running:
            time.sleep(HEARTBEAT_INTERVAL)
            for n in self.registry.get_online():
                if not self.running:
                    break
                ok = self.ping_node(n)
                if not ok:
                    self.registry.mark_offline(n.key())
                    self.log(f"节点离线: {n}")
            # 持久化当前节点表
            self.registry.persist()

    def _gossip_loop(self):
        """周期性向所有在线节点广播自己的节点表 (gossip 传播)。"""
        while self.running:
            time.sleep(GOSSIP_INTERVAL)
            for n in self.registry.get_online():
                if not self.running:
                    break
                try:
                    sock = socket.create_connection((n.ip, n.port), timeout=5)
                    send_msg(sock, {"type": "hello", "node": self.self_node.to_dict()})
                    reply = recv_msg(sock)
                    if reply.get("type") == "hello_reply":
                        self.registry.add(Node.from_dict(reply["node"]))
                        self.registry.merge(reply.get("peers", []))
                    sock.close()
                except (OSError, ConnectionError):
                    self.registry.mark_offline(n.key())
            self.registry.persist()

    # ================================================================
    # 配对管理
    # ================================================================
    def _on_sess_close(self, sess):
        with self._sess_lock:
            if sess in self.sessions:
                self.sessions.remove(sess)

    def pair_by_root(self, remote_root: str) -> bool:
        """根据远程目录找到匹配节点并建立同步。"""
        matches = self.registry.find_by_root(remote_root)
        # 优先在线节点
        matches.sort(key=lambda n: not n.online)
        for n in matches:
            self.log(f"配对: 本目录 {self.root} <-> {n.root} @ {n.ip}:{n.port}")
            try:
                self._open_sync(n)
                return True
            except Exception as e:
                self.log(f"配对失败 {n}: {e}")
        self.log(f"未找到目录 {remote_root} 的在线节点")
        return False

    def pair_by_addr(self, host: str, port: int) -> bool:
        n = Node(None, host, port, "?", "")
        try:
            self._open_sync(n)
            return True
        except Exception as e:
            self.log(f"配对失败 {host}:{port}: {e}")
            return False

    def _open_sync(self, peer: Node):
        """作为 leader 主动发起同步连接。"""
        sock = socket.create_connection((peer.ip, peer.port), timeout=8)
        send_msg(sock, {"type": "sync_hello", "node": self.self_node.to_dict()})
        reply = recv_msg(sock)
        if reply.get("type") != "sync_ready":
            raise ConnectionError("对端未就绪")
        peer_node = Node.from_dict(reply["node"])
        self.registry.add(peer_node)
        sess = SyncSession(self.engine, sock, is_leader=True,
                           peer_node=peer_node, on_close=self._on_sess_close,
                           logger=self.log)
        with self._sess_lock:
            self.sessions.append(sess)
        sess.start()
        self.log(f"与 {peer_node} 建立同步")

    def list_pairs(self):
        with self._sess_lock:
            return list(self.sessions)

    # ================================================================
    # 停止
    # ================================================================
    def stop(self):
        self.running = False
        with self._sess_lock:
            for s in self.sessions:
                s.stop()
                try: s.sock.close()
                except OSError: pass
        if self.tcp_socket:
            try: self.tcp_socket.close()
            except OSError: pass
        if self.udp_socket:
            try: self.udp_socket.close()
            except OSError: pass
        self.registry.persist()
        if self.log_file:
            try: self.log_file.close()
            except OSError: pass
            self.log_file = None


# ---------------------------------------------------------------- 交互终端
class InteractiveShell:
    def __init__(self, node: Node):
        self.node = node

    def run(self):
        print("=" * 60)
        print(" wsl-win-sync v2 - 去中心化 P2P 同步网络")
        print("=" * 60)
        print(f" 本节点: {self.node.self_node}")
        print(f" 目录  : {self.node.root}")
        print(f" 系统  : {self.node.os_name}")
        print(f" IP    : {', '.join(self.node.ips)}")
        print(f" 端口  : {self.node.port} (UDP发现:{self.node.udp_port})")
        print(" 命令:")
        print("   discover                 手动广播发现节点")
        print("   nodes                    查看已知节点 (带序号)")
        print("   pair <序号>              按序号快速配对")
        print("   pair <目录>              按目录配对")
        print("   pair ip <ip> <port>      按地址配对")
        print("   pairs                    查看当前配对")
        print("   sync                     手动同步所有配对")
        print("   scan                     扫描本目录")
        print("   log [n]                  查看最近 n 条日志(默认20)")
        print("   quit                     退出")
        print("=" * 60)
        while True:
            try:
                line = input("wsync> ").strip()
            except (EOFError, KeyboardInterrupt):
                print()
                break
            if not line:
                continue
            try:
                self._handle(line)
            except Exception as e:
                print(f"  错误: {e}")
                traceback.print_exc()

    def _handle(self, line):
        parts = line.split()
        cmd = parts[0].lower()
        if cmd in ("quit", "exit", "q"):
            print("退出中...")
            self.node.stop()
            sys.exit(0)
        elif cmd == "discover":
            self.node.broadcast_discover()
            print("  广播已发送")
        elif cmd == "nodes":
            self._show_nodes()
        elif cmd == "pair":
            self._pair(parts)
        elif cmd == "pairs":
            self._show_pairs()
        elif cmd == "sync":
            self._sync_all()
        elif cmd == "scan":
            self._scan()
        elif cmd == "log":
            self._show_log(parts)
        elif cmd in ("help", "?"):
            print("   discover / nodes / pair <序号> / pair <目录> / pair ip <ip> <port>")
            print("   pairs / sync / scan / log [n] / quit")
        else:
            print(f"  未知命令: {cmd} (输入 help 查看帮助)")

    def _get_remote_nodes(self):
        """返回排序后的在线远程节点列表 (去重, 排除本机)。
        pair <序号> 只对在线节点进行。"""
        self_n = self.node.self_node
        remote = []
        for n in self.node.registry.get_all():
            # 排除本机: 相同 port + root (无论 IP 是 127.0.0.1 还是真实IP)
            if n.port == self_n.port and normalize_root(n.root) == normalize_root(self_n.root):
                continue
            if not n.online:
                continue  # 只保留在线节点 (离线节点无法配对)
            remote.append(n)
        # 去重: 相同 port+root 只保留一个(优先非回环IP)
        seen = {}
        for n in remote:
            ident = n.identity()
            if ident not in seen:
                seen[ident] = n
            elif n.ip.startswith("127."):
                continue  # 保留已有的非回环
            else:
                seen[ident] = n
        result = list(seen.values())
        result.sort(key=lambda n: (n.ip, n.port))
        return result

    def _show_nodes(self):
        remote = self._get_remote_nodes()
        # 额外的离线节点 (用于了解网络状态, 但不能配对)
        self_n = self.node.self_node
        offline = []
        for n in self.node.registry.get_all():
            if n.port == self_n.port and normalize_root(n.root) == normalize_root(self_n.root):
                continue
            if not n.online and n.identity() not in [r.identity() for r in remote]:
                offline.append(n)
        print(f"  在线远程节点: {len(remote)}  (可用 pair <序号> 快速配对)")
        if remote:
            print(f"    {'#':<3} {'系统':<8} {'地址':<22} 目录")
        for i, n in enumerate(remote, start=1):
            print(f"    {i:<3} {n.os:<8} {n.ip}:{n.port:<11}  {n.root}")
        if not remote and not offline:
            print("    (暂无远程节点, 可输入 discover 广播查找)")
        if offline:
            print(f"  离线节点: {len(offline)}")
            for n in offline:
                print(f"    [离线] {n.os:<8} {n.ip}:{n.port:<11}  {n.root}")

    def _pair(self, parts):
        # pair <序号>
        if len(parts) == 2 and parts[1].isdigit():
            idx = int(parts[1])
            remote = self._get_remote_nodes()
            if idx < 1 or idx > len(remote):
                print(f"  序号无效: {idx} (有效范围 1-{len(remote)})")
                return
            n = remote[idx - 1]
            print(f"  按序号 {idx} 配对: {n.os} {n.ip}:{n.port} {n.root}")
            self.node.pair_by_addr(n.ip, n.port)
            return
        if len(parts) >= 3 and parts[1] == "ip":
            host, port = parts[2], int(parts[3])
            self.node.pair_by_addr(host, port)
        elif len(parts) >= 2:
            self.node.pair_by_root(parts[1])
        else:
            print("  用法: pair <序号>  或  pair <目录>  或  pair ip <ip> <port>")

    def _show_pairs(self):
        pairs = self.node.list_pairs()
        if not pairs:
            print("  当前无配对")
            return
        for p in pairs:
            print(f"    {p.peer_node}  {'主导' if p.is_leader else '响应'}  {'活跃' if p.running else '断开'}")

    def _sync_all(self):
        for p in self.node.list_pairs():
            if p.is_leader and p.running:
                p._coordinate_sync()
        print("  同步完成")

    def _scan(self):
        snap = self.node.engine.scan()
        total = sum(m.size for m in snap.values())
        print(f"  {len(snap)} 个文件, {total/1024/1024:.2f} MB")

    def _show_log(self, parts):
        try:
            n = int(parts[1]) if len(parts) > 1 else 20
        except ValueError:
            n = 20
        lines = self.node.log_lines[-n:]
        if not lines:
            print("  (暂无日志)")
            return
        print(f"  最近 {len(lines)} 条日志:")
        for line in lines:
            print(f"    {line}")


# ---------------------------------------------------------------- 主程序
def main():
    parser = argparse.ArgumentParser(description="wsl-win-sync v2 去中心化 P2P 同步")
    parser.add_argument("root", nargs="?", default=".", help="同步目录")
    parser.add_argument("--base-port", type=int, default=DEFAULT_BASE_PORT,
                        help="基准端口(默认9000), 被占用自动递增")
    parser.add_argument("--scan-range", type=int, default=40,
                        help="UDP广播探测端口范围宽度(默认40)")
    parser.add_argument("--bootstrap", help="可选: 已知节点 ip:port 兜底")
    parser.add_argument("--verbose", action="store_true",
                        help="在终端实时显示日志 (默认日志写入 .wsync/sync.log, 终端保持干净)")
    args = parser.parse_args()

    node = SyncNode(args.root, base_port=args.base_port,
                scan_range=args.scan_range, bootstrap=args.bootstrap,
                verbose=args.verbose)
    node.start_listeners()
    node.start_background_tasks()

    shell = InteractiveShell(node)
    try:
        shell.run()
    finally:
        node.stop()


if __name__ == "__main__":
    main()
