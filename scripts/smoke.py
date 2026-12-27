"""Start a private gateway on loopback and check an already installed Ollama model."""
import argparse
import json
import os
import pathlib
import secrets
import subprocess
import tempfile
import time
import urllib.request

parser = argparse.ArgumentParser()
parser.add_argument("model", help="model already available from the local Ollama service")
parser.add_argument("--binary", default="bin/relaygate")
parser.add_argument("--port", type=int, default=18090)
args = parser.parse_args()
root = pathlib.Path(__file__).resolve().parent.parent
http = urllib.request.build_opener(urllib.request.ProxyHandler({}))
origin = "http://127.0.0.1:11434"
with http.open(origin + "/api/tags", timeout=5) as response:
    models = json.load(response)["models"]
model = next((m for m in models if m["name"] == args.model), None)
if not model:
    raise SystemExit("Model missing. No models were downloaded.")

cfg = json.loads((root / "config.json").read_text())
cfg.update(model=args.model, revision=model["digest"], listen=f"127.0.0.1:{args.port}",
           public_prompts=["Answer only with the four letters FIFO without punctuation."],
           deadline_seconds=180, backends=[dict(name="local", slots=1,
           url=origin + "/v1/chat/completions")])
base = "http://" + cfg["listen"]
api, admin = secrets.token_hex(24), secrets.token_hex(24)


def chat(stream):
    body = json.dumps(dict(model=args.model, temperature=0, max_tokens=96,
                      messages=[dict(role="user", content=cfg["public_prompts"][0])],
                      stream=stream)).encode()
    req = urllib.request.Request(base + "/v1/chat/completions", data=body, headers={
        "Authorization": "Bearer " + api, "Content-Type": "application/json",
        "X-Relay-Cache": "use"})
    with http.open(req, timeout=190) as response:
        result = response.headers["X-Relay-Cache"]
        if not stream:
            data = json.load(response)
            answer = data["choices"][0]["message"]["content"]
            finish = data["choices"][0]["finish_reason"]
            assert answer.strip() and finish == "stop", (finish, len(answer))
            return result, answer
        chunks = []
        for raw in response:
            if not raw.startswith(b"data:"):
                continue
            event = raw[5:].strip()
            if event == b"[DONE]":
                assert "".join(chunks).strip()
                return result, len(chunks)
            for choice in json.loads(event)["choices"]:
                content = choice["delta"].get("content")
                if content:
                    chunks.append(content)
        raise AssertionError("stream ended without [DONE]")


with tempfile.TemporaryDirectory() as folder:
    path = pathlib.Path(folder) / "config.json"
    path.write_text(json.dumps(cfg))
    proc = subprocess.Popen([args.binary, "-config", str(path)],
                            env=dict(os.environ, RELAY_API_KEY=api, RELAY_ADMIN_KEY=admin))
    try:
        for _ in range(60):
            if proc.poll() is not None:
                raise RuntimeError("gateway failed to start")
            try:
                with http.open(base + "/healthz", timeout=1) as response:
                    assert json.load(response)["live"]
                break
            except OSError:
                time.sleep(.1)
        else:
            raise RuntimeError("gateway not ready")
        initial, text = chat(False)
        cached, copy = chat(False)
        assert initial == "miss" and cached == "hit" and text == copy
        streamed, chunks = chat(True)
        assert streamed == "bypass"
        with http.open(urllib.request.Request(base + "/metrics", headers={
                "Authorization": "Bearer " + admin}), timeout=3) as response:
            metrics = json.load(response)
        assert metrics["Completed"] == 3 and metrics["Backends"][0]["Calls"] == 2
        print(json.dumps(dict(model=args.model, revision=model["digest"][:12],
                         first=initial, repeat=cached, stream=streamed,
                         content_chunks=chunks, done=True, upstream_calls=2), indent=2))
    finally:
        proc.terminate()
        proc.wait(timeout=15)
