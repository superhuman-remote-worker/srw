"""One disposable decoder. Report the cost and wait for permission to load pixels."""

import io
import resource
import sys

MB = 1024 * 1024


def reserve(pixels: int, cost: int) -> None:
    print(pixels, cost, flush=True)
    if sys.stdin.buffer.read(1) != b"+":
        raise SystemExit(1)


def decode(length: int, edge: int, quality: int) -> None:
    from PIL import Image, ImageOps, WebPImagePlugin

    data = sys.stdin.buffer.read(length)
    source = io.BytesIO(data)
    # WebP allocates the canvas in open(). Ask before even constructing it.
    webp = data.startswith(b"RIFF")
    if webp:
        w, h = WebPImagePlugin._get_size(data[:30])
        reserve(w * h, 16 * w * h + 32 * MB + 2 * length)
    with Image.open(source, formats=("JPEG", "PNG", "GIF", "WEBP")) as im:
        pixels = im.width * im.height
        if im.format in ("JPEG", "MPO"):
            # Scale both dimensions by the same factor, including panoramas.
            scale = max(im.size) / edge
            im.draft(None, tuple(max(1, int(n / scale)) for n in im.size))
            cost = 32 * MB + 4 * im.width * im.height
            if im.info.get("progressive"):
                cost += 4 * pixels  # libjpeg buffers coefficients for all scans
            reserve(pixels, cost)
        elif webp:
            if im.size != (w, h):
                raise ValueError
        else:
            # Pillow premultiplies alpha on a full-size copy during resize.
            reserve(pixels, (8 if im.mode in ("RGBA", "LA") else 4) * pixels + 48 * MB)
        im.load()
        if im.format == "PNG" and b"IEND\xaeB\x60\x82" not in data[-12:]:
            raise ValueError
        if im.format == "GIF" and not data.endswith(b";"):
            raise ValueError
        im.thumbnail(
            (edge, edge),
            Image.Resampling.LANCZOS,
            reducing_gap=None if im.mode == "I;16" else 2.0,
        )
        ImageOps.exif_transpose(im, in_place=True)
        if im.mode == "I;16":
            rgb = im.point(lambda v: v * (1 / 257)).convert("RGB")
        elif im.has_transparency_data:
            rgba = im.convert("RGBA")
            rgb = Image.new("RGB", im.size, "white")
            rgb.paste(rgba, mask=rgba.getchannel("A"))
        else:
            rgb = im.convert("RGB")
        rgb.info.clear()
        rgb.save(sys.stdout.buffer, "JPEG", quality=quality)


if __name__ == "__main__":
    length, edge, quality, capacity = map(int, sys.argv[1:])
    limit = capacity + 64 * MB
    resource.setrlimit(resource.RLIMIT_AS, (limit, limit))
    resource.setrlimit(resource.RLIMIT_CPU, (10, 10))
    resource.setrlimit(resource.RLIMIT_CORE, (0, 0))
    decode(length, edge, quality)
