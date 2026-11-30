"""你在网页上点开始、填回答、看进度，都是这个文件在中间接应。"""
import copy
import hmac
import json
import os
from pathlib import Path
import re
import secrets
import subprocess
import sys
import threading
import webbrowser
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit

BASE = Path(__file__).resolve().parent
RUNS = BASE / "demo_runs"
RUN_ID = re.compile(r"[0-9]{8}T[0-9]{6}Z_[a-f0-9]{8}")
TOKEN = secrets.token_urlsafe(32)


def default_key():
    """先找给 Studio 单独配的演示 key。要是没配，就看看之前有没有设过 GOOGLE_API_KEY。"""
    if sys.platform == "win32":
        import winreg

        # 设置工具把 key 存在当前 Windows 账户里。Studio 启动时直接去那里读，PyCharm 早就开着也能拿到新值。
        try:
            with winreg.OpenKey(winreg.HKEY_CURRENT_USER, "Environment") as settings:
                value, _ = winreg.QueryValueEx(settings, "REQUIREMENTS_STUDIO_API_KEY")
                if isinstance(value, str) and value.strip():
                    return value.strip()
        except FileNotFoundError:
            pass
        except PermissionError:
            pass
    return os.getenv("REQUIREMENTS_STUDIO_API_KEY", "").strip() or os.getenv("GOOGLE_API_KEY", "").strip()


def latest_snapshot(folder):
    # 想接着上次跑，就从最新的快照往回找，找到第一份能读的就用它。
    paths = sorted(folder.glob("snapshot_*.json"), key=lambda p: p.stat().st_mtime_ns, reverse=True)
    for path in paths:
        try:
            return json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            continue
    return None


def paused_runs():
    if not RUNS.exists():
        return []
    ids = []
    for path in sorted(RUNS.iterdir(), reverse=True):
        if path.is_dir() and RUN_ID.fullmatch(path.name) and not (path / "active.lock").exists():
            snapshot = latest_snapshot(path)
            if snapshot and snapshot.get("status") == "awaiting_operator_input":
                ids.append(path.name)
    return ids


class Session:
    def __init__(self):
        self.lock = threading.Lock()
        self.view = {"busy": False, "state": {}, "step": "", "error": "", "detail": ""}
        # key 留在本机的 Python 程序里。网页问起来，只告诉它有没有配好。
        self.key = default_key()

    def read(self):
        with self.lock:
            return {**copy.deepcopy(self.view), "has_key": bool(self.key)}

    def load(self, run_id):
        with self.lock:
            if self.view["busy"]:
                raise ValueError("A run is already in progress.")
            if not RUN_ID.fullmatch(run_id) or run_id not in paused_runs():
                raise ValueError("This run is no longer available for resumption.")
            self.view.update(state=latest_snapshot(RUNS / run_id), step="", error="", detail="")

    def start(self, data, resume):
        with self.lock:
            if self.view["busy"]:
                raise ValueError("A run is already in progress.")
            # 这次在网页上填了 key，就用刚填的。留空的话，就用程序当前记着的那把。
            key = str(data.get("key", "")).strip() or self.key
            if not key:
                raise ValueError("Enter a Gemini API key to start a live call.")
            statement = str(data.get("statement", "")).strip()
            current = self.view["state"]
            args = {"key": key, "directory": str(RUNS), "statement": statement}
            if resume:
                if current.get("status") != "awaiting_operator_input" or data.get("id") != current.get("run_id"):
                    raise ValueError("This run is not waiting for answers.")
                # 只认这一轮实际问过的问题。知道哪题就答哪题，其他的可以空着。
                known = {q["id"] for q in current["outputs"]["clarify"]["questions"]}
                answers = data.get("answers", {})
                if not isinstance(answers, dict) or any(k not in known or not isinstance(v, str) for k, v in answers.items()):
                    raise ValueError("Use the questions generated for this run.")
                extra = str(data.get("extra", "")).strip()
                if not (extra or any(v.strip() for v in answers.values())):
                    raise ValueError("Add one answer or an additional statement. The run is still paused.")
                args.update(resume=current["run_id"], answers=answers, extra=extra)
            elif not statement:
                raise ValueError("Enter an initial stakeholder statement.")
            else:
                self.view["state"] = {"sources": [{"id": "S0", "text": statement}], "outputs": {}, "call_count": 0}
            self.key = key
            self.view.update(busy=True, step="", error="", detail="")
            threading.Thread(target=self.work, args=(args,), daemon=True).start()

    def work(self, args):
        settled = False
        try:
            interpreter = Path(sys.executable)
            if interpreter.name.lower() == "pythonw.exe" and interpreter.with_name("python.exe").is_file():
                interpreter = interpreter.with_name("python.exe")
            # 单独开个进程去等模型回答，这样网页还能让你点开前面几步看。
            with subprocess.Popen([str(interpreter), "-X", "utf8", "-u", str(BASE / "model_worker.py")],
                                  stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                                  encoding="utf-8", creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0)) as process:
                process.stdin.write(json.dumps(args))
                process.stdin.close()
                # 子进程每发来一行，网页这边就知道又走到哪儿了：开始调用、拿到结果，或者存好了快照。
                for line in process.stdout:
                    event = json.loads(line)
                    with self.lock:
                        kind = event["event"]
                        view = self.view
                        if kind in {"initial", "snapshot"}:
                            view["state"] = event["state"]
                            settled = kind == "snapshot"
                        elif kind == "calling":
                            view.update(step=event["step"])
                            view["state"]["call_count"] = event["number"]
                        elif kind == "result":
                            if event["output"] is not None:
                                view["state"].setdefault("outputs", {})[event["step"]] = event["output"]
                            if event["error"]:
                                view["detail"] = " · ".join(filter(None, [event["step"], event["error"], event["detail"]]))
                        elif kind == "error":
                            view["error"] = event["message"]
                            settled = True
        except (OSError, ValueError):
            pass
        finally:
            with self.lock:
                if not settled:
                    self.view["error"] = "The workflow process ended before it saved its final state. Inspect the demo_runs folder."
                if self.view["error"] and self.view["state"].get("status") in (None, "running"):
                    self.view["state"]["status"] = "interrupted"
                self.view.update(busy=False, step="")


session = Session()


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def send_data(self, status, data, mime="application/json; charset=utf-8"):
        if not isinstance(data, bytes):
            data = json.dumps(data).encode()
        self.send_response(status)
        self.send_header("Content-Type", mime)
        self.send_header("Cache-Control", "no-store")
        self.send_header("Referrer-Policy", "no-referrer")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("X-Frame-Options", "DENY")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def valid_host(self):
        return self.headers.get("Host") == "127.0.0.1:" + str(self.server.server_port)

    def do_GET(self):
        if not self.valid_host():
            return self.send_data(403, {})
        if self.path == "/":
            page = (BASE / "Walkthrough.html").read_text(encoding="utf-8").replace("__LOCAL_SESSION__", TOKEN)
            return self.send_data(200, page.encode(), "text/html; charset=utf-8")
        if self.headers.get("X-Studio") != TOKEN:
            return self.send_data(403, {})
        if self.path == "/state":
            return self.send_data(200, session.read())
        if self.path == "/paused":
            return self.send_data(200, paused_runs())
        self.send_data(404, {})

    def do_POST(self):
        # 先看请求是不是从本机这个页面来的，再核对它带的令牌是不是这次启动时发的那个。
        origin = self.headers.get("Origin", "")
        if not self.valid_host() or urlsplit(origin).netloc != self.headers.get("Host") or not hmac.compare_digest(self.headers.get("X-Studio", "").encode(), TOKEN.encode()):
            return self.send_data(403, {})
        try:
            size = int(self.headers.get("Content-Length", 0))
            if size <= 0 or size > 500000:
                raise ValueError("This request is empty or too large.")
            data = json.loads(self.rfile.read(size))
            if not isinstance(data, dict):
                raise ValueError("Invalid form data.")
            if self.path == "/load":
                session.load(str(data.get("id", "")))
            elif self.path in ("/new", "/resume"):
                session.start(data, self.path == "/resume")
            elif self.path == "/exit":
                if session.read()["busy"]:
                    raise ValueError("Wait for the current call to finish before closing.")
                threading.Thread(target=self.server.shutdown, daemon=True).start()
            else:
                return self.send_data(404, {})
            self.send_data(200, {"ok": True})
        except (ValueError, OSError) as exc:
            self.send_data(400, {"error": str(exc)})


def main():
    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        url = "http://127.0.0.1:" + str(server.server_port) + "/"
        if sys.stdout:
            print(url, flush=True)
        webbrowser.open(url)
        server.serve_forever()


if __name__ == "__main__":
    main()
