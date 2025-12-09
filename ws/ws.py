#!/usr/bin/env python3
import base64
import hashlib
import json
import os
import socket
import threading
import time
from html import escape
from urllib.parse import urlparse, parse_qs, quote

PORT = 8808
BASE_DIR = os.getcwd()
FILE_SCAN_INTERVAL = 1.0

connected_clients = []  # 리스트에 (conn, lock) 저장
latest_ws_clients = []  # 리스트에 (conn, lock, prefix)

LATEST_WS_HTML = """<!doctype html>
<html>
<head>
  <meta charset="utf-8">
  <title>latest-ws client</title>
  <style>
    body { font-family: sans-serif; padding: 20px; max-width: 640px; margin: auto; }
    label { display: block; margin-bottom: 8px; }
    input[type="text"] { width: 100%; padding: 8px; margin-bottom: 12px; }
    button { padding: 8px 16px; margin-right: 8px; }
    textarea { width: 100%; height: 200px; margin-top: 16px; font-family: monospace; }
  </style>
</head>
<body>
  <h1>latest-ws WebSocket Client</h1>
  <label>
    WebSocket 주소
    <input id="ws-url" type="text" value="ws://localhost:8808/latest-ws">
  </label>
  <label>
    파일 prefix (선택)
    <input id="prefix" type="text" placeholder="예: log_">
  </label>

  <button id="connect-btn">연결</button>
  <button id="disconnect-btn" disabled>연결 해제</button>

  <textarea id="log" readonly placeholder="상태 로그"></textarea>

  <script>
    let socket = null;
    const urlInput = document.getElementById('ws-url');
    const prefixInput = document.getElementById('prefix');
    const logField = document.getElementById('log');
    const connectBtn = document.getElementById('connect-btn');
    const disconnectBtn = document.getElementById('disconnect-btn');

    function log(message) {
      const timestamp = new Date().toISOString();
      logField.value += `[${timestamp}] ${message}\n`;
      logField.scrollTop = logField.scrollHeight;
    }

    function formatTimestamp(epochSeconds) {
      const date = epochSeconds ? new Date(epochSeconds * 1000) : new Date();
      const pad = (n) => String(n).padStart(2, '0');
      return `${date.getFullYear()}${pad(date.getMonth() + 1)}${pad(date.getDate())}-${pad(date.getHours())}${pad(date.getMinutes())}${pad(date.getSeconds())}`;
    }

    function downloadFile(payload) {
      try {
        const parsed = JSON.parse(payload);
        const binary = atob(parsed.data);
        const len = binary.length;
        const bytes = new Uint8Array(len);
        for (let i = 0; i < len; i++) {
          bytes[i] = binary.charCodeAt(i);
        }
        const blob = new Blob([bytes], { type: 'application/octet-stream' });
        const link = document.createElement('a');
        link.href = URL.createObjectURL(blob);
        const original = parsed.filename || 'latest.bin';
        const lastDot = original.lastIndexOf('.');
        const base = lastDot > 0 ? original.slice(0, lastDot) : original;
        const ext = lastDot > 0 ? original.slice(lastDot) : '';
        const fileStamp = formatTimestamp(parsed.mtime);
        const browserStamp = formatTimestamp(Date.now() / 1000);
        link.download = `${base}_${fileStamp}_${browserStamp}${ext}`;
        document.body.appendChild(link);
        link.click();
        document.body.removeChild(link);
        URL.revokeObjectURL(link.href);
        log(`파일 저장: ${parsed.filename} (${parsed.size} bytes)`);
      } catch (err) {
        log(`다운로드 실패: ${err}`);
      }
    }

    function connect() {
      const rawUrl = urlInput.value.trim();
      if (!rawUrl) {
        alert('WebSocket 주소를 입력하세요.');
        return;
      }
      let wsUrl = rawUrl;
      const prefix = prefixInput.value.trim();
      try {
        const urlObj = new URL(rawUrl, window.location.href);
        if (prefix) {
          urlObj.searchParams.set('prefix', prefix);
        }
        wsUrl = urlObj.toString();
      } catch (err) {
        log(`URL 생성 실패: ${err}`);
      }
      socket = new WebSocket(wsUrl);
      socket.onopen = () => {
        log(`WebSocket 연결됨 (${wsUrl})`);
        connectBtn.disabled = true;
        disconnectBtn.disabled = false;
      };
      socket.onerror = (event) => {
        log(`오류: ${event.message || event.type}`);
      };
      socket.onclose = () => {
        log('연결 종료');
        connectBtn.disabled = false;
        disconnectBtn.disabled = true;
        socket = null;
      };
      socket.onmessage = (event) => {
        log('파일 데이터 수신');
        downloadFile(event.data);
      };
    }

    function disconnect() {
      if (socket) {
        log('사용자 요청으로 연결 종료');
        const current = socket;
        socket = null;
        current.close();
        connectBtn.disabled = false;
        disconnectBtn.disabled = true;
      }
    }

    connectBtn.addEventListener('click', connect);
    disconnectBtn.addEventListener('click', disconnect);
  </script>
</body>
</html>
"""


def recv_line(conn):
    line = b""
    while True:
        ch = conn.recv(1)
        if ch == b"":
            return None
        line += ch
        if line.endswith(b"\r\n"):
            return line.decode().strip()


def ws_send_text(conn, text):
    # WebSocket TEXT frame 만들기
    msg = text.encode()
    header = bytearray()

    header.append(0x81)  # FIN + TEXT

    length = len(msg)
    if length < 126:
        header.append(length)
    elif length < (1 << 16):
        header.append(126)
        header += length.to_bytes(2, "big")
    else:
        header.append(127)
        header += length.to_bytes(8, "big")

    conn.sendall(header + msg)


def list_base_files():
    try:
        for name in os.listdir(BASE_DIR):
            full_path = os.path.join(BASE_DIR, name)
            if os.path.isfile(full_path):
                yield name, full_path
    except Exception:
        return


def find_latest_file(prefix=None):
    latest_path = None
    latest_mtime = -1
    for name, full_path in list_base_files():
        if prefix and not name.startswith(prefix):
            continue
        try:
            stat = os.stat(full_path)
        except OSError:
            continue
        if stat.st_mtime > latest_mtime:
            latest_mtime = stat.st_mtime
            latest_path = full_path
    return latest_path


def build_file_payload(file_path):
    try:
        stat = os.stat(file_path)
        with open(file_path, "rb") as f:
            data = base64.b64encode(f.read()).decode()
    except Exception:
        return None
    rel_name = os.path.relpath(file_path, BASE_DIR)
    payload = {
        "filename": rel_name,
        "size": stat.st_size,
        "mtime": stat.st_mtime,
        "data": data,
    }
    return json.dumps(payload)


def broadcast_latest_payload(file_path):
    basename = os.path.basename(file_path)
    targets = []
    for (ws_conn, lock, prefix) in list(latest_ws_clients):
        if prefix and not basename.startswith(prefix):
            continue
        targets.append((ws_conn, lock))
    if not targets:
        return
    payload = build_file_payload(file_path)
    if payload is None:
        return
    for (ws_conn, lock) in targets:
        try:
            with lock:
                ws_send_text(ws_conn, payload)
        except Exception:
            pass


def latest_file_watcher():
    seen = {}
    while True:
        current_paths = []
        for _, full_path in list(list_base_files()):
            current_paths.append(full_path)
            try:
                mtime = os.path.getmtime(full_path)
            except OSError:
                continue
            prev = seen.get(full_path)
            if prev is None or mtime > prev:
                seen[full_path] = mtime
                if latest_ws_clients:
                    broadcast_latest_payload(full_path)
        for stale in list(seen.keys()):
            if stale not in current_paths:
                seen.pop(stale, None)
        time.sleep(FILE_SCAN_INTERVAL)


def resolve_path_from_query(value):
    candidate = os.path.abspath(os.path.join(BASE_DIR, value))
    if os.path.commonpath([BASE_DIR, candidate]) != BASE_DIR:
        return None
    if not os.path.isfile(candidate):
        return None
    return candidate


def handle_websocket(conn, addr, headers, path):
    key = headers.get("Sec-WebSocket-Key")
    if not key:
        conn.close()
        return

    GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
    accept = base64.b64encode(
        hashlib.sha1((key + GUID).encode()).digest()
    ).decode()

    # 웹소켓 핸드셰이크 응답
    response = (
        "HTTP/1.1 101 Switching Protocols\r\n"
        "Upgrade: websocket\r\n"
        "Connection: Upgrade\r\n"
        f"Sec-WebSocket-Accept: {accept}\r\n"
        "\r\n"
    )
    conn.sendall(response.encode())

    print(f"[WS CONNECTED] {addr}")

    lock = threading.Lock()
    target_list = connected_clients
    entry = (conn, lock)
    is_latest_ws = False
    prefix = None
    parsed = urlparse(path)
    if parsed.path == "/latest-ws":
        target_list = latest_ws_clients
        is_latest_ws = True
        qs = parse_qs(parsed.query)
        prefix = qs.get("prefix", [None])[0]
        if prefix == "":
            prefix = None
        entry = (conn, lock, prefix)
    target_list.append(entry)

    if is_latest_ws:
        initial_file = find_latest_file(prefix)
        if initial_file:
            try:
                with lock:
                    payload = build_file_payload(initial_file)
                    if payload:
                        ws_send_text(conn, payload)
            except Exception:
                pass

    # WebSocket 수신 루프 (메시지 무시)
    try:
        while True:
            data = conn.recv(2)
            if not data:
                break
            payload_len = data[1] & 0x7F
            if payload_len == 126:
                extended = conn.recv(2)
                payload_len = int.from_bytes(extended, "big")
            elif payload_len == 127:
                extended = conn.recv(8)
                payload_len = int.from_bytes(extended, "big")
            mask = conn.recv(4)
            remaining = payload_len
            while remaining > 0:
                chunk = conn.recv(min(4096, remaining))
                if not chunk:
                    remaining = 0
                    break
                remaining -= len(chunk)
    except Exception:
        pass
    finally:
        print(f"[WS DISCONNECTED] {addr}")
        try:
            target_list.remove(entry)
        except ValueError:
            pass
        conn.close()


def handle_send_api(conn, addr, path):
    qs = parse_qs(urlparse(path).query)
    size = int(qs.get("size", ["0"])[0])

    data = "X" * size

    # 연결된 websocket에게 전송
    count = 0
    for (ws_conn, lock) in list(connected_clients):
        try:
            with lock:
                ws_send_text(ws_conn, data)
                count += 1
        except:
            pass

    body = f"sent {size} bytes to {count} websocket clients\n"
    response = (
        "HTTP/1.1 200 OK\r\n"
        f"Content-Length: {len(body)}\r\n"
        "Content-Type: text/plain\r\n"
        "Connection: close\r\n"
        "\r\n"
        + body
    )
    conn.sendall(response.encode())
    conn.close()


def handle_latest_download(conn, path):
    qs = parse_qs(urlparse(path).query)
    prefix = qs.get("prefix", [None])[0]
    if prefix == "":
        prefix = None
    timestamp = qs.get("timestamp", ["0"])[0]
    add_timestamp = timestamp in ("1", "true", "yes", "on")
    latest_file = find_latest_file(prefix)
    if not latest_file:
        body = "no files found\n"
        response = (
            "HTTP/1.1 404 Not Found\r\n"
            f"Content-Length: {len(body)}\r\n"
            "Content-Type: text/plain\r\n"
            "Connection: close\r\n"
            "\r\n"
            + body
        )
        conn.sendall(response.encode())
        conn.close()
        return
    try:
        with open(latest_file, "rb") as f:
            data = f.read()
    except OSError:
        body = "failed to read latest file\n"
        response = (
            "HTTP/1.1 500 Internal Server Error\r\n"
            f"Content-Length: {len(body)}\r\n"
            "Content-Type: text/plain\r\n"
            "Connection: close\r\n"
            "\r\n"
            + body
        )
        conn.sendall(response.encode())
        conn.close()
        return
    filename = os.path.basename(latest_file)
    if add_timestamp:
        base, ext = os.path.splitext(filename)
        file_stamp = time.strftime("%Y%m%d-%H%M%S", time.localtime(os.path.getmtime(latest_file)))
        browser_stamp = time.strftime("%Y%m%d-%H%M%S", time.localtime())
        filename = f"{base}_{file_stamp}_{browser_stamp}{ext}"
    headers = (
        "HTTP/1.1 200 OK\r\n"
        f"Content-Length: {len(data)}\r\n"
        "Content-Type: application/octet-stream\r\n"
        f"Content-Disposition: attachment; filename=\"{filename}\"\r\n"
        "Connection: close\r\n"
        "\r\n"
    )
    conn.sendall(headers.encode() + data)
    conn.close()


def handle_console_page(conn):
    entries = []
    for name, full_path in list_base_files():
        try:
            stat = os.stat(full_path)
        except OSError:
            continue
        entries.append((name, stat.st_size, stat.st_mtime))
    entries.sort(key=lambda item: item[2], reverse=True)
    rows = []
    for name, size, mtime in entries:
        url = f"/download?name={quote(name)}"
        rows.append(
            f"<tr><td><a href=\"{url}\">{escape(name)}</a></td>"
            f"<td>{size}</td>"
            f"<td>{time.strftime('%Y-%m-%d %H:%M:%S', time.localtime(mtime))}</td></tr>"
        )
    table_rows = "\n".join(rows) if rows else "<tr><td colspan=\"3\">No files</td></tr>"
    body = f"""<!doctype html>
<html>
<head>
  <meta charset="utf-8">
  <title>File Console</title>
  <style>
    body {{ font-family: sans-serif; padding: 20px; }}
    table {{ border-collapse: collapse; width: 100%; }}
    th, td {{ border: 1px solid #ddd; padding: 8px; }}
    th {{ background: #f0f0f0; text-align: left; }}
  </style>
</head>
<body>
  <h1>Available Files</h1>
  <table>
    <thead><tr><th>Name</th><th>Size</th><th>Modified</th></tr></thead>
    <tbody>
      {table_rows}
    </tbody>
  </table>
</body>
</html>
"""
    response = (
        "HTTP/1.1 200 OK\r\n"
        f"Content-Length: {len(body.encode())}\r\n"
        "Content-Type: text/html; charset=utf-8\r\n"
        "Connection: close\r\n"
        "\r\n"
        + body
    )
    conn.sendall(response.encode())
    conn.close()


def handle_latest_ws_page(conn):
    body = LATEST_WS_HTML
    response = (
        "HTTP/1.1 200 OK\r\n"
        f"Content-Length: {len(body.encode())}\r\n"
        "Content-Type: text/html; charset=utf-8\r\n"
        "Connection: close\r\n"
        "\r\n"
        + body
    )
    conn.sendall(response.encode())
    conn.close()


def handle_file_download(conn, path):
    qs = parse_qs(urlparse(path).query)
    name = qs.get("name", [None])[0]
    if not name:
        body = "missing file name\n"
        response = (
            "HTTP/1.1 400 Bad Request\r\n"
            f"Content-Length: {len(body)}\r\n"
            "Content-Type: text/plain\r\n"
            "Connection: close\r\n"
            "\r\n"
            + body
        )
        conn.sendall(response.encode())
        conn.close()
        return
    file_path = resolve_path_from_query(name)
    if not file_path:
        body = "file not found\n"
        response = (
            "HTTP/1.1 404 Not Found\r\n"
            f"Content-Length: {len(body)}\r\n"
            "Content-Type: text/plain\r\n"
            "Connection: close\r\n"
            "\r\n"
            + body
        )
        conn.sendall(response.encode())
        conn.close()
        return
    try:
        with open(file_path, "rb") as f:
            data = f.read()
    except OSError:
        body = "unable to read file\n"
        response = (
            "HTTP/1.1 500 Internal Server Error\r\n"
            f"Content-Length: {len(body)}\r\n"
            "Content-Type: text/plain\r\n"
            "Connection: close\r\n"
            "\r\n"
            + body
        )
        conn.sendall(response.encode())
        conn.close()
        return
    filename = os.path.basename(file_path)
    headers = (
        "HTTP/1.1 200 OK\r\n"
        f"Content-Length: {len(data)}\r\n"
        "Content-Type: application/octet-stream\r\n"
        f"Content-Disposition: attachment; filename=\"{filename}\"\r\n"
        "Connection: close\r\n"
        "\r\n"
    )
    conn.sendall(headers.encode() + data)
    conn.close()


def handle_client(conn, addr):
    try:
        # 첫 줄: GET /xxx HTTP/1.1
        line = recv_line(conn)
        if not line:
            conn.close()
            return

        method, path, _ = line.split(" ", 2)
        parsed_path = urlparse(path)

        # 헤더 읽기
        headers = {}
        while True:
            h = recv_line(conn)
            if not h or h == "":
                break
            if ":" in h:
                k, v = h.split(":", 1)
                headers[k.strip()] = v.strip()

        # Websocket 요청?
        if headers.get("Upgrade", "").lower() == "websocket":
            handle_websocket(conn, addr, headers, path)
            return

        # /send 요청
        if parsed_path.path.startswith("/send"):
            handle_send_api(conn, addr, path)
            return

        if parsed_path.path == "/latest":
            handle_latest_download(conn, path)
            return

        if parsed_path.path == "/console":
            handle_console_page(conn)
            return

        if parsed_path.path in ("/latest-ws.html", "/latest-ws-client"):
            handle_latest_ws_page(conn)
            return

        if parsed_path.path == "/download":
            handle_file_download(conn, path)
            return

        # 기본 HTTP 응답
        body = "OK\n"
        resp = (
            "HTTP/1.1 200 OK\r\n"
            f"Content-Length: {len(body)}\r\n"
            "Content-Type: text/plain\r\n"
            "Connection: close\r\n"
            "\r\n"
            + body
        )
        conn.sendall(resp.encode())
        conn.close()

    except Exception as e:
        conn.close()


def server_loop():
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.bind(("0.0.0.0", PORT))
    s.listen(50)
    print(f"Server listening on 0.0.0.0:{PORT}")

    while True:
        conn, addr = s.accept()
        threading.Thread(target=handle_client, args=(conn, addr), daemon=True).start()


if __name__ == "__main__":
    threading.Thread(target=latest_file_watcher, daemon=True).start()
    server_loop()
