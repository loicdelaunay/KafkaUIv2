"""Generates the KafkaUI logo (PNG) and the Windows icon (ICO).

Usage: python tools/gen_icons.py
"""
from pathlib import Path
from PIL import Image, ImageDraw

ROOT = Path(__file__).resolve().parents[1] / "crates" / "kafkaui" / "assets"
SIZE = 1024


def lerp(a, b, t):
    return tuple(int(a[i] + (b[i] - a[i]) * t) for i in range(3))


def logo(size=SIZE):
    top, bottom = (0x7C, 0x5C, 0xD6), (0x3A, 0x4F, 0xC9)
    grad = Image.new("RGB", (size, size))
    px = grad.load()
    for y in range(size):
        for x in range(size):
            t = (x * 0.35 + y * 0.65) / size
            px[x, y] = lerp(top, bottom, min(1, t))
    mask = Image.new("L", (size, size), 0)
    ImageDraw.Draw(mask).rounded_rectangle((0, 0, size - 1, size - 1), radius=int(size * 0.23), fill=255)
    img = Image.new("RGBA", (size, size), (0, 0, 0, 0))
    img.paste(grad, (0, 0), mask)

    d = ImageDraw.Draw(img)
    white = (255, 255, 255, 255)
    s = size / 1024
    w = int(46 * s)
    nodes = {
        "c": (430, 512),
        "t": (430, 250),
        "b": (430, 774),
        "r1": (690, 360),
        "r2": (690, 664),
    }
    def p(k):
        return (nodes[k][0] * s, nodes[k][1] * s)
    for a, b in [("t", "c"), ("c", "b"), ("c", "r1"), ("c", "r2")]:
        d.line([p(a), p(b)], fill=white, width=w)
    radii = {"c": 92, "t": 64, "b": 64, "r1": 64, "r2": 64}
    for k, r in radii.items():
        x, y = p(k)
        r = r * s
        d.ellipse((x - r, y - r, x + r, y + r), fill=white)
    # Inner hole of the main node.
    x, y = p("c")
    r = 40 * s
    d.ellipse((x - r, y - r, x + r, y + r), fill=lerp(top, bottom, 0.5) + (255,))
    return img


def main():
    ROOT.mkdir(parents=True, exist_ok=True)
    big = logo()
    big.resize((256, 256), Image.LANCZOS).save(ROOT / "logo.png")
    big.resize((128, 128), Image.LANCZOS).save(ROOT / "logo-128.png")
    sizes = [(16, 16), (24, 24), (32, 32), (48, 48), (64, 64), (128, 128), (256, 256)]
    big.resize((256, 256), Image.LANCZOS).save(ROOT / "kafkaui.ico", sizes=sizes)
    print("written to", ROOT)


if __name__ == "__main__":
    main()
