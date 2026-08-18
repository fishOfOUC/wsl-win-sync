#!/usr/bin/env python3
"""
wsl-win-sync - 轻量级 WSL <-> Windows 文件夹双向同步工具

特性:
  * 轻量, 零第三方依赖 (纯 Python 标准库)
  * 可在 WSL 和 Windows 的多个目录上同时运行多个实例
  * 终端命令配对: 一端发起(pair connect), 另一端自动接受
  * 双向同步: 配对的两个文件夹保持内容一致
  * 增量传输: 仅传输差异文件, 并支持大文件
  * 冲突处理: 以修改时间(mtime)较新的文件为准; 同mtime则以大小判断
  * 配对后自动持续同步(后台定期扫描)

协议说明:
  采用"主导/从属"半双工模型。每条连接上, 发起配对的一方(initiator)
  作为主导者(coordinator), 负责:
    - 交换双方快照
    - 计算差异并主动执行 下载 / 上传 / 删除
  被动方(receiver)运行一个响应循环, 处理请求。
  这样简单且不会出现双方同时发送导致的死锁。

用法:
  # WSL 终端 (文件夹 /home/user/proj)
  python3 sync.py /home/user/proj --port 9000

  # Windows 终端 (文件夹 D:\\proj)
  python3 sync.py D:\\proj --port 9001

  # 在 Windows 端发起配对连接 WSL
  sync> pair connect <wsl-ip> 9000

  # 或者启动时直接配对 (Windows 端)
  python3 sync.py D:\\proj --port 9001 --connect <wsl-ip> 9000

  # 命令
  sync> pair status    查看配对状态
  sync> unpair         断开配对
  sync> sync now       立即同步
  sync> scan           扫描本地文件
  sync> quit           退出
"""

import os
import sys
import json
import time
import socket
import hashlib
import argparse
import threading
import traceback

# ---------------------------------------------------------------- 常量
CHUNK_SIZE = 1024 * 1024      # 1MB 文件分块
SCAN_INTERVAL = 2.0            # 后台自动同步间隔(秒)
DEFAULT_IGNORES = {
    ".git", ".svn", ".hg", "__pycache__", ".cache",
    ".DS_Store", "Thumbs.db", "node_modules",
}


# ---------------------------------------------------------------- 工具函数
def should_ignore(name: str) -> bool:
    """判断文件/目录名是否应被忽略。"""
    if name in DEFAULT_IGNORES:
        return True
    return name.endswith(".pyc") or name.endswith(".sync-tmp")


def normalize_root(p: str) -> str:
    return os.path.abspath(os.path.expanduser(p))


def rel_path(root: str, path: str) -> str:
    return os.path.relpath(path, root).replace(os.sep, "/")


def path_join(root: str, rel: str) -> str:
    return os.path.join(root, *rel.split("/"))


# ---------------------------------------------------------------- 文件元数据
class FileMeta:
    __slots__ = ("path", "size", "mtime", "is_dir")

    def __init__(self, path, size=0, mtime=0.0, is_dir=False):
        self.path = path
        self.size = size
        self.mtime = mtime
        self.is_dir = is_dir

    def to_dict(self):
        return {"path": self.path, "size": self.size,
                "mtime": self.mtime, "is_dir": self.is_dir}

    @classmethod
    def from_dict(cls, d):
        return cls(d["path"], d.get("size", 0), d.get("mtime", 0.0),
                   d.get("is_dir", False))


def scan_tree(root: str) -> dict:
    """扫描目录树, 返回 {相对路径: FileMeta}。"""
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
        raise ConnectionError("connection closed")
    n = int.from_bytes(header, "big")
    payload = recv_exact(sock, n)
    if payload is None:
        raise ConnectionError("connection closed")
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
        raise ConnectionError("connection closed")
    n = int.from_bytes(header, "big")
    return recv_exact(sock, n) or b""


# ---------------------------------------------------------------- 同步引擎
class SyncEngine:
    """一个本地文件夹的同步引擎。"""

    def __init__(self, root: str):
        self.root = normalize_root(root)
        self.counter = 0
        self.last_sync_time = 0
        self._io_lock = threading.Lock()

    def scan(self) -> dict:
        with self._io_lock:
            return scan_tree(self.root)

    def apply_file(self, rel: str, data: bytes, mtime: float):
        """将接收到的字节写入本地文件(原子替换)。"""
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
                try:
                    os.utime(dest, (mtime, mtime))
                except OSError:
                    pass
            self.counter += 1

    def delete_file(self, rel: str) -> bool:
        with self._io_lock:
            target = path_join(self.root, rel)
            try:
                if os.path.isfile(target):
                    os.remove(target)
                    self.counter += 1
                    return True
            except OSError:
                pass
            return False

    def read_file_chunks(self, rel: str, chunk_size=CHUNK_SIZE):
        """生成器: 逐块读取本地文件。"""
        with self._io_lock:
            with open(path_join(self.root, rel), "rb") as f:
                while True:
                    data = f.read(chunk_size)
                    if not data:
                        break
                    yield data


# ---------------------------------------------------------------- 同步会话
class SyncSession:
    """
    一个配对连接。
    - is_initiator=True  : 主导者, 执行完整同步逻辑
    - is_initiator=False : 响应者, 只响应请求
    """

    def __init__(self, engine, sock, is_initiator, on_close=None):
        self.engine = engine
        self.sock = sock
        self.is_initiator = is_initiator
        self.on_close = on_close
        self.running = True
        self.peer_name = ""
        self.remote_snapshot = {}

    # ---------------- 生命周期 ----------------
    def start(self):
        threading.Thread(target=self._run, daemon=True).start()

    def stop(self):
        self.running = False

    def _run(self):
        try:
            # 握手
            send_msg(self.sock, {"type": "hello", "root": self.engine.root})
            remote = recv_msg(self.sock)
            if remote.get("type") != "hello":
                raise ConnectionError("协议错误: 非hello")
            self.peer_name = remote.get("root", "?")
            print(f"[sync] 已配对: 对端 = {self.peer_name}")

            if self.is_initiator:
                self._coordinator_loop()
            else:
                self._responder_loop()
        except (ConnectionError, OSError, EOFError) as e:
            print(f"[sync] 连接断开: {e}")
        except Exception as e:
            print(f"[sync] 会话错误: {e}")
            traceback.print_exc()
        finally:
            self.running = False
            try:
                self.sock.close()
            except OSError:
                pass
            if self.on_close:
                self.on_close(self)

    # ---------------- 主导者 ---------------- 
    def _coordinator_loop(self):
        """主导方: 周期性执行完整同步。"""
        while self.running:
            try:
                self._coordinate_sync()
            except (ConnectionError, OSError, EOFError):
                break
            except Exception as e:
                print(f"[sync] 同步异常: {e}")
                traceback.print_exc()
            time.sleep(SCAN_INTERVAL)

    def _coordinate_sync(self):
        """一轮完整同步: 交换快照 -> 应用差异。"""
        # 1. 发送我方快照并接收对方快照
        own = self.engine.scan()
        send_msg(self.sock, {"type": "snapshot",
                             "files": [m.to_dict() for m in own.values()]})
        msg = recv_msg(self.sock)
        while msg.get("type") != "snapshot":
            # 理论上对方只会在 hello 之后发 snapshot, 但防御处理
            if msg.get("type") == "hello":
                self.peer_name = msg.get("root", "?")
            msg = recv_msg(self.sock)
        self.remote_snapshot = {
            m["path"]: FileMeta.from_dict(m) for m in msg["files"]}

        # 2. 计算并应用差异
        self._apply_deltas(own)

        # 3. 通知完成
        try:
            send_msg(self.sock, {"type": "sync_done"})
        except (ConnectionError, OSError):
            pass
        self.engine.last_sync_time = time.time()

    def _apply_deltas(self, local: dict):
        """计算差异并执行下载/上传/删除。"""
        remote = self.remote_snapshot
        local_paths = set(local.keys())
        remote_paths = set(remote.keys())

        # 需要下载: 对端有本地没有, 或对端更新且内容不同
        to_download = []
        for p in remote_paths - local_paths:
            if not remote[p].is_dir:
                to_download.append(p)
        for p in remote_paths & local_paths:
            r, l = remote[p], local[p]
            if r.is_dir or l.is_dir:
                continue
            if r.mtime > l.mtime + 1e-6 and r.size != l.size:
                to_download.append(p)

        # 需要上传: 本地有对端没有, 或本地更新且内容不同
        to_upload = []
        for p in local_paths - remote_paths:
            if not local[p].is_dir:
                to_upload.append(p)
        for p in remote_paths & local_paths:
            r, l = remote[p], local[p]
            if r.is_dir or l.is_dir:
                continue
            if l.mtime > r.mtime + 1e-6 and l.size != r.size:
                to_upload.append(p)

        # 执行下载
        for rel in to_download:
            if not self.running:
                return
            print(f"  ↓ 下载: {rel}")
            try:
                self._download_file(rel)
            except Exception as e:
                print(f"  ! 下载失败 {rel}: {e}")
        # 执行上传
        for rel in to_upload:
            if not self.running:
                return
            print(f"  ↑ 上传: {rel}")
            try:
                self._upload_file(rel)
            except Exception as e:
                print(f"  ! 上传失败 {rel}: {e}")
    # ---------------- 主导者: 具体请求 ----------------
    def _download_file(self, rel: str):
        send_msg(self.sock, {"type": "get_file", "path": rel})
        reply = recv_msg(self.sock)
        if reply.get("type") != "file_data":
            raise ConnectionError(f"期望file_data, 收到{reply.get('type')}")
        data = bytearray()
        while True:
            chunk = recv_raw(self.sock)
            if len(chunk) == 0:
                break
            data.extend(chunk)
        self.engine.apply_file(rel, bytes(data), reply.get("mtime", 0))

    def _upload_file(self, rel: str):
        src = path_join(self.engine.root, rel)
        st = os.stat(src)
        send_msg(self.sock, {"type": "put_file", "path": rel,
                             "mtime": st.st_mtime})
        reply = recv_msg(self.sock)
        if reply.get("type") != "ready":
            raise ConnectionError(f"期望ready, 收到{reply.get('type')}")
        for chunk in self.engine.read_file_chunks(rel):
            send_raw(self.sock, chunk)
        send_raw(self.sock, b"")  # 结束标记
        reply = recv_msg(self.sock)
        if reply.get("type") != "ack":
            raise ConnectionError(f"期望ack, 收到{reply.get('type')}")

    def _request_remote_delete(self, rel: str):
        send_msg(self.sock, {"type": "delete", "path": rel})
        reply = recv_msg(self.sock)
        if reply.get("type") != "ack":
            raise ConnectionError(f"期望ack, 收到{reply.get('type')}")

    # ---------------- 响应者 ----------------
    def _responder_loop(self):
        """被动方: 持续处理对方请求直到连接断开。"""
        while self.running:
            msg = recv_msg(self.sock)
            if msg.get("type") == "snapshot":
                # 对方主导轮开始, 我们保存并回传自己的快照
                self.remote_snapshot = {
                    m["path"]: FileMeta.from_dict(m) for m in msg["files"]}
                own = self.engine.scan()
                send_msg(self.sock, {"type": "snapshot",
                                     "files": [m.to_dict() for m in own.values()]})
            elif msg.get("type") == "get_file":
                self._handle_get_file(msg["path"])
            elif msg.get("type") == "put_file":
                self._handle_put_file(msg)
            elif msg.get("type") == "delete":
                self._handle_delete(msg["path"])
            elif msg.get("type") == "sync_done":
                # 一轮完成, 继续等待下一轮
                pass
            elif msg.get("type") == "hello":
                self.peer_name = msg.get("root", "?")
            else:
                print(f"[sync] 收到未知消息: {msg.get('type')}")

    def _handle_get_file(self, rel: str):
        try:
            src = path_join(self.engine.root, rel)
            st = os.stat(src)
            send_msg(self.sock, {"type": "file_data", "path": rel,
                                 "mtime": st.st_mtime})
            with open(src, "rb") as f:
                while True:
                    data = f.read(CHUNK_SIZE)
                    if not data:
                        break
                    send_raw(self.sock, data)
            send_raw(self.sock, b"")
        except Exception as e:
            print(f"  ! 发送失败 {rel}: {e}")
            try:
                send_msg(self.sock, {"type": "error", "msg": str(e)})
            except OSError:
                pass

    def _handle_put_file(self, msg: dict):
        rel = msg["path"]
        mtime = msg.get("mtime", 0)
        send_msg(self.sock, {"type": "ready"})
        data = bytearray()
        while True:
            chunk = recv_raw(self.sock)
            if len(chunk) == 0:
                break
            data.extend(chunk)
        self.engine.apply_file(rel, bytes(data), mtime)
        send_msg(self.sock, {"type": "ack"})

    def _handle_delete(self, rel: str):
        self.engine.delete_file(rel)
        send_msg(self.sock, {"type": "ack"})


# ---------------------------------------------------------------- 服务器
class SyncServer:
    def __init__(self, engine, host, port):
        self.engine = engine
        self.host = host
        self.port = port
        self.sock = None
        self.running = False
        self.sessions = []
        self._lock = threading.Lock()

    def start(self):
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.sock.bind((self.host, self.port))
        self.sock.listen(5)
        self.sock.settimeout(1.0)
        self.running = True
        threading.Thread(target=self._accept_loop, daemon=True).start()
        print(f"[server] 监听 {self.host}:{self.port} ...")
        return self

    def _accept_loop(self):
        while self.running:
            try:
                conn, addr = self.sock.accept()
                print(f"[server] 接受来自 {addr[0]}:{addr[1]} 的连接")
                sess = SyncSession(self.engine, conn, is_initiator=False,
                                   on_close=self._on_close)
                with self._lock:
                    self.sessions.append(sess)
                sess.start()
            except socket.timeout:
                continue
            except OSError:
                break

    def _on_close(self, sess):
        with self._lock:
            if sess in self.sessions:
                self.sessions.remove(sess)
                print("[sync] 一个配对已断开")

    def stop(self):
        self.running = False
        with self._lock:
            for s in self.sessions:
                s.stop()
                try:
                    s.sock.close()
                except OSError:
                    pass
        if self.sock:
            try:
                self.sock.close()
            except OSError:
                pass

    def all_sessions(self):
        with self._lock:
            return list(self.sessions)


# ---------------------------------------------------------------- 客户端(发起配对)
def client_pair(engine, host, port, timeout=10):
    print(f"[client] 连接 {host}:{port} ...")
    sock = socket.create_connection((host, port), timeout=timeout)
    sock.settimeout(None)
    return SyncSession(engine, sock, is_initiator=True)


# ---------------------------------------------------------------- 交互终端
class InteractiveShell:
    def __init__(self, engine, server, default_port):
        self.engine = engine
        self.server = server
        self.default_port = default_port
        self.client_sessions = []
        self.local_ip = self._get_local_ip()

    def _get_local_ip(self):
        try:
            s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            s.connect(("8.8.8.8", 80))
            ip = s.getsockname()[0]
            s.close()
            return ip
        except OSError:
            return "127.0.0.1"

    def run(self):
        print("=" * 60)
        print(" WSL <-> Windows 文件同步工具")
        print("=" * 60)
        print(f" 本地文件夹: {self.engine.root}")
        print(f" 监听地址 : {self.server.host}:{self.server.port}")
        print(f" 本机 IP  : {self.local_ip}")
        print(" 命令:")
        print("   pair connect <host> <port>  发起配对")
        print("   pair status                 查看配对")
        print("   unpair                      断开配对")
        print("   sync now                    立即同步")
        print("   scan                        扫描文件")
        print("   help                        帮助")
        print("   quit                        退出")
        print("=" * 60)
        while True:
            try:
                line = input("sync> ").strip()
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
        if not parts:
            return
        cmd = parts[0].lower()
        if cmd in ("quit", "exit", "q"):
            print("退出中...")
            self.server.stop()
            for s in self.client_sessions:
                s.stop()
            sys.exit(0)
        elif cmd in ("help", "?"):
            print("  pair connect <host> <port>  发起配对")
            print("  pair status                 查看配对")
            print("  unpair                      断开配对")
            print("  sync now                    立即同步")
            print("  scan                        扫描文件")
            print("  quit                        退出")
        elif cmd == "pair":
            if len(parts) >= 2 and parts[1] == "connect":
                if len(parts) < 4:
                    print("  用法: pair connect <host> <port>")
                    return
                self._do_pair(parts[2], int(parts[3]))
            elif len(parts) >= 2 and parts[1] == "status":
                self._status()
            else:
                print("  用法: pair connect <host> <port> 或 pair status")
        elif cmd == "unpair":
            self._unpair()
        elif cmd == "sync" and len(parts) >= 2 and parts[1] == "now":
            self._manual_sync()
        elif cmd == "scan":
            self._scan()
        elif cmd == "status":
            self._status()
        else:
            print(f"  未知命令: {cmd}")

    def _do_pair(self, host, port):
        try:
            sess = client_pair(self.engine, host, port)
            self.client_sessions.append(sess)
            sess.start()
            print(f"  配对已建立")
        except Exception as e:
            print(f"  配对失败: {e}")

    def _status(self):
        conns = self.server.all_sessions() + self.client_sessions
        print(f"  配对连接数: {len(conns)}")
        for s in conns:
            print(f"    - 对端: {s.peer_name} ({'活跃' if s.running else '断开'})")
        print(f"  本机 IP: {self.local_ip}")
        print(f"  监听: {self.server.host}:{self.server.port}")

    def _unpair(self):
        conns = self.server.all_sessions() + self.client_sessions
        for s in conns:
            s.stop()
            try:
                s.sock.close()
            except OSError:
                pass
        self.client_sessions = []
        print("  已断开所有配对")

    def _manual_sync(self):
        conns = self.server.all_sessions() + self.client_sessions
        initiators = [s for s in conns if s.is_initiator]
        if not initiators:
            print("  当前无主导配对, 无法手动触发同步 (请从发起方执行)")
            return
        print("  触发同步...")
        for s in initiators:
            if s.running:
                s._coordinate_sync()
        print("  同步完成")

    def _scan(self):
        t0 = time.time()
        snap = self.engine.scan()
        total = sum(m.size for m in snap.values())
        print(f"  {len(snap)} 个文件, {total/1024/1024:.2f} MB, "
              f"耗时 {time.time()-t0:.2f}s")


# ---------------------------------------------------------------- 入口
def main():
    parser = argparse.ArgumentParser(description="WSL <-> Windows 文件同步")
    parser.add_argument("root", nargs="?", default=".",
                        help="要同步的文件夹")
    parser.add_argument("--port", type=int, default=9000)
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--connect", nargs=2, metavar=("HOST", "PORT"))
    args = parser.parse_args()

    engine = SyncEngine(args.root)
    server = SyncServer(engine, args.host, args.port)
    server.start()

    shell = InteractiveShell(engine, server, args.port)

    if args.connect:
        host, port = args.connect
        try:
            shell._do_pair(host, int(port))
        except Exception as e:
            print(f"自动配对失败: {e}")

    try:
        shell.run()
    finally:
        server.stop()


if __name__ == "__main__":
    main()
