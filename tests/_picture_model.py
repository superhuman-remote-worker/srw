"""Small local embeddings server. Use `with PictureModel() as model:` and
point an OpenAI client at model.base_url. Set model.failure between requests.
"""

import base64
import hashlib
import io
import json
import re
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from PIL import Image, ImageColor

_COLOURS = {
    "red": "red",
    "rot": "red",
    "blue": "blue",
    "blau": "blue",
    "green": "lime",
    "grün": "lime",
    "yellow": "yellow",
    "gelb": "yellow",
    "white": "white",
    "weiß": "white",
    "black": "black",
    "schwarz": "black",
    "orange": "orange",
    "purple": "purple",
    "lila": "purple",
}


def _text(text):
    words = set(re.findall(r"\w+", text.lower()))
    for name, colour in _COLOURS.items():
        if not any(
            name + suffix in words for suffix in ("", "e", "en", "er", "es", "em")
        ):
            continue
        rgb = ImageColor.getrgb(colour)
        xs = (
            (0, 1)
            if words & {"left", "links"}
            else (2, 3)
            if words & {"right", "rechts"}
            else range(4)
        )
        ys = (
            (0, 1)
            if words & {"top", "oben"}
            else (2, 3)
            if words & {"bottom", "unten"}
            else range(4)
        )
        return [
            v / 255 if x in xs and y in ys else 0.0
            for y in range(4)
            for x in range(4)
            for v in rgb
        ]
    return [-(n + 1) / 256 for n in hashlib.sha384(text.encode()).digest()]


class PictureModel:
    """failure can be 500, 429, slow, wrong_length, ignores, refuses,
    half_read (simulate a truncated upload), swapped, invalid or multiple.
    """

    def __init__(self, failure=None, *, bind=("127.0.0.1", 0)):
        self.bind = bind
        self.failure = failure
        self.calls = []
        self.delay = 11

    def __enter__(self):
        model = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_POST(self):
                if self.path != "/v1/embeddings":
                    self.send_error(404)
                    return
                body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                status, result = model._embed(body, self.headers.get("Authorization"))
                encoded = json.dumps(result).encode()
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(encoded)))
                self.end_headers()
                try:
                    self.wfile.write(encoded)
                except (BrokenPipeError, ConnectionResetError):
                    pass

        self.server = ThreadingHTTPServer(self.bind, Handler)
        self.base_url = f"http://127.0.0.1:{self.server.server_port}/v1"
        self.thread = threading.Thread(
            target=self.server.serve_forever, args=(0.02,), daemon=True
        )
        self.thread.start()
        return self

    def __exit__(self, *exc):
        self.server.shutdown()
        self.thread.join()
        self.server.server_close()

    def _embed(self, body, auth):
        item = body["input"]
        picture = isinstance(item, list) and isinstance(item[0], dict)
        call = {
            "form": "content" if picture else "text",
            "model": body["model"],
            "authorization": auth,
        }
        self.calls.append(call)
        failure = self.failure
        if picture:
            (part,) = item
            (content,) = part["content"]
            assert content["type"] == "image_url"
            header, data = content["image_url"]["url"].split(";base64,")
            raw = base64.b64decode(data, validate=True)
            call.update(media_type=header.removeprefix("data:"), bytes=len(raw))
            if failure == "refuses":
                return 400, {"error": "Only text is supported"}
            if failure == "half_read":
                raw = raw[: len(raw) // 2]
            try:
                with Image.open(io.BytesIO(raw)) as im:
                    call["size"] = im.size
                    grid = im.convert("RGB").resize((4, 4), Image.Resampling.BOX)
                    vector = [v / 255 for v in grid.tobytes()]
            except OSError:
                vector = [0.0] * 48
            if failure == "ignores":
                vector = [1.0] * 48
            if failure == "wrong_length":
                vector.pop()
            if failure == "invalid":
                vector[0] = float("nan")
            vectors = [vector, vector] if failure == "multiple" else [vector]
        else:
            call["text"] = item
            texts = [item] if isinstance(item, str) else item
            vectors = [
                _text(t.replace("red", "blue") if failure == "swapped" else t)
                for t in texts
            ]
        if failure == "slow":
            time.sleep(self.delay)
        if failure in (500, 429):
            return failure, {"error": "Try again later"}
        return 200, {
            "object": "list",
            "model": body["model"],
            "data": [
                {"object": "embedding", "embedding": v, "index": i}
                for i, v in enumerate(vectors)
            ],
            "usage": {"prompt_tokens": 1, "total_tokens": 1},
        }
