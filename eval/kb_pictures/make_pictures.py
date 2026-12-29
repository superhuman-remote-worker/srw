"""Draw the 35 invented examples. Run from any directory with Pillow and the fonts in README.md."""

from pathlib import Path
from textwrap import wrap

from PIL import Image, ImageDraw, ImageFont

PICTURES = Path(__file__).with_name("pictures")
INK = "#162e40"
TEAL = "#00796d"
BLUE = "#2757aa"
RED = "#c23735"
BOLD = "DejaVuSans-Bold.ttf"
MONO = "LiberationMono-Regular.ttf"
PEN = "ComicNeue-Bold.otf"


def label(draw, x, y, text, size, color=INK, face="DejaVuSans.ttf", anchor="lm"):
    draw.text((x, y), text, color, font=ImageFont.truetype(face, size), anchor=anchor)


def receipt(shop, date, items, payment):
    image = Image.new("RGB", (480, 690), "#d8d1c5")
    d = ImageDraw.Draw(image)
    d.rectangle((43, 26, 451, 664), "#b3ada3")
    d.rectangle((36, 20, 444, 656), "#fffff9")
    label(d, 240, 85, shop, 32, INK, BOLD, "mm")
    label(d, 240, 141, date, 24, INK, MONO, "mm")
    for y in (180, 388, 540):
        for x in range(60, 410, 12):
            d.line((x, y, x + 7, y), INK, 2)
    total = sum(price for _, price in items)
    for i, (item, price) in enumerate([*items, ("TOTAL EUR", total)]):
        y = 228 + i * 55 if i < 3 else 435
        label(d, 60, y, item, 25, INK, MONO)
        label(d, 418, y, f"{price // 100},{price % 100:02d}", 26, INK, MONO, "rm")
    label(d, 60, 493, payment, 22, INK, MONO)
    for x in range(114, 365, 6):
        d.line((x, 570, x, 613), INK, 1 + (x * total % 5))
    return image


def diagram(title, start, step, check, yes, no, de=False):
    image = Image.new("RGB", (900, 550), "white")
    d = ImageDraw.Draw(image)
    label(d, 45, 57, title, 36, INK, BOLD)
    for x, word in ((150, start), (443, step)):
        d.rounded_rectangle((x - 114, 128, x + 114, 210), 14, "#e4f0ff", BLUE, 3)
        label(d, x, 169, word, 23, BLUE, BOLD, "mm")
    d.polygon([(443, 260), (580, 347), (443, 434), (306, 347)], "#fff1cb", INK, 3)
    label(d, 443, 347, check, 22, INK, BOLD, "mm")
    for x, word, branch, color in (
        (750, yes, "Ja" if de else "Yes", TEAL),
        (141, no, "Nein" if de else "No", RED),
    ):
        d.rounded_rectangle((x - 121, 306, x + 121, 388), 36, "white", color, 4)
        label(d, x, 347, word, 22, color, BOLD, "mm")
        label(d, x, 275, branch, 20, color, BOLD, "mm")
    for x, y, dx, dy in [
        (264, 169, 62, 0),
        (443, 210, 0, 47),
        (580, 347, 46, 0),
        (306, 347, -41, 0),
    ]:
        end = (x + dx, y + dy)
        d.line([(x, y), end], INK, 4)
        d.polygon(
            [
                end,
                (x + dx * 0.7 + dy * 0.18, y + dy * 0.7 - dx * 0.18),
                (x + dx * 0.7 - dy * 0.18, y + dy * 0.7 + dx * 0.18),
            ],
            INK,
        )
    d.line((44, 480, 856, 480), "#ccd5de", 2)
    label(
        d,
        44,
        509,
        "BETRIEB   /   ABLAUF" if de else "OPERATIONS   /   WORKFLOW",
        16,
        BLUE,
        BOLD,
    )
    return image


def chart(title, unit, values, color, bars):
    image = Image.new("RGB", (850, 560), "#f6f7fa")
    d = ImageDraw.Draw(image)
    label(d, 48, 53, title, 35, INK, BOLD)
    label(d, 50, 101, unit + "   /   2026", 22, color, BOLD)
    for v in range(0, 81, 20):
        y = 470 - v * 4
        label(d, 73, y, str(v), 19, INK, anchor="rm")
        d.line((90, y, 806, y), "#c9d2dc", 2)
    points = [(145 + i * 120, 470 - 4 * v) for i, v in enumerate(values)]
    if not bars:
        d.line(points, color, 7)
    for (x, y), v, m in zip(points, values, ("07", "08", "09", "10", "11", "12")):
        if bars:
            d.rectangle((x - 38, y, x + 38, 470), color)
        else:
            d.circle((x, y), 10, "white", color, 5)
        label(d, x, y - 28, str(v), 21, INK, BOLD, "mm")
        label(d, x, 506, m, 21, INK, anchor="mm")
    return image


def phone(app, title, metric, detail, items, action, color):
    image = Image.new("RGB", (450, 900), "#f0f3f5")
    d = ImageDraw.Draw(image)
    d.rectangle((0, 0, 450, 295), color)
    label(d, 27, 24, "09:41", 16, "white", BOLD)
    for i in range(4):
        d.rectangle((351 + i * 6, 28 - i * 3, 354 + i * 6, 31), "white")
    d.rounded_rectangle((388, 17, 419, 31), 4, outline="white", width=2)
    d.rectangle((392, 21, 411, 27), "white")
    label(d, 26, 86, app, 22, "white", BOLD)
    label(d, 26, 161, title, 38, "white", BOLD)
    d.rounded_rectangle((22, 217, 428, 411), 23, "white")
    label(d, 225, 291, metric, 44, color, BOLD, "mm")
    label(d, 225, 359, detail, 21, INK, anchor="mm")
    for i, (name, value) in enumerate(items):
        y = 474 + i * 87
        d.rounded_rectangle((22, y - 35, 428, y + 35), 12, "white")
        label(d, 39, y, name, 20)
        label(d, 412, y, value, 20, color, BOLD, "rm")
    d.rounded_rectangle((24, 767, 426, 837), 35, color)
    label(d, 225, 802, action, 23, "white", BOLD, "mm")
    d.rounded_rectangle((149, 878, 301, 883), 3, INK)
    return image


def board(title, words, reminder, plan=False):
    image = Image.new("RGB", (880, 535), "#f9fcfb")
    d = ImageDraw.Draw(image)
    d.rectangle((0, 0, 879, 534), outline="#a1b0b3", width=14)
    d.rectangle((0, 0, 879, 534), outline="#425362", width=3)
    label(d, 70, 72, title, 46, BLUE, PEN)
    d.line([(64, 111), (305, 104), (500, 108)], BLUE, 5)
    if plan:
        d.line(
            [(390, 163), (79, 160), (83, 426), (759, 421), (764, 156), (509, 161)],
            INK,
            6,
        )
        d.line([(304, 156), (301, 317), (82, 315)], INK, 5)
        d.line([(521, 427), (527, 265), (764, 262)], INK, 5)
        d.arc((388, 50, 612, 274), 90, 177, TEAL, 4)
        d.line((389, 164, 390, 274), TEAL, 5)
        for word, (x, y) in zip(
            words, [(190, 224), (190, 369), (646, 206), (642, 357)]
        ):
            label(d, x, y, word, 33, BLUE, PEN, "mm")
        d.ellipse((544, 313, 740, 396), outline=RED, width=5)
    else:
        d.line([(65, 268), (349, 260), (800, 265), (764, 239)], BLUE, 6)
        d.line((801, 265, 771, 291), BLUE, 5)
        for i, word in enumerate(words):
            x = 123 + i * 192
            y = 184 if i % 2 == 0 else 346
            d.line((x + 3, 235, x - 2, 292), TEAL, 6)
            label(d, x, y, word, 34, INK, PEN, "mm")
        d.ellipse((401, 140, 600, 221), outline=RED, width=5)
        d.arc((397, 138, 593, 226), 143, 299, RED, 4)
    label(d, 495, 470, reminder, 32, RED, PEN)
    for i, c in enumerate((INK, TEAL, RED)):
        d.rounded_rectangle((63 + i * 110, 501, 160 + i * 110, 519), 6, c)
    return image


def manual(page, title, steps, tip):
    image = Image.new("RGB", (690, 910), "#fffdfa")
    d = ImageDraw.Draw(image)
    d.rectangle((50, 58, 66, 100), TEAL)
    label(d, 82, 80, "FALTWERK     /     FW 210", 23, INK, BOLD)
    label(d, 632, 80, f"{page:02d}", 27, TEAL, BOLD, "rm")
    d.line((50, 136, 640, 136), INK, 2)
    label(d, 50, 209, title, 37, INK, BOLD)
    for i, (heading, body) in enumerate(steps, 1):
        y = 310 + (i - 1) * 142
        d.circle((74, y), 22, TEAL)
        label(d, 74, y, str(i), 21, "white", BOLD, "mm")
        label(d, 118, y, heading, 24, INK, BOLD)
        for j, line in enumerate(wrap(body, 42)):
            label(d, 118, y + 41 + 31 * j, line, 24, INK, "LiberationSerif-Regular.ttf")
    d.rectangle((51, 752, 639, 842), "#e2f1e9")
    label(d, 79, 796, tip, 22, TEAL, BOLD)
    return image


def examples():
    yield (
        "garden-centre",
        receipt(
            "Wurzelbogen",
            "14.03.26   10:34",
            [("Anzuchterde", 590), ("Basilikum", 210), ("Topf 12 cm", 330)],
            "BAR",
        ),
    )
    yield (
        "IMG_2041",
        receipt(
            "Wurzelbogen",
            "21.03.26   09:17",
            [("Anzuchterde", 590), ("Tomatensamen", 270), ("Gartenhandschuhe", 890)],
            "KARTE",
        ),
    )
    yield (
        "bread-rolls",
        receipt(
            "Kruste & Krume",
            "15.04.26   07:25",
            [("Roggenbrot", 420), ("6 Broetchen", 360), ("Mohnschnecke", 240)],
            "BAR",
        ),
    )
    yield (
        "IMG_2076",
        receipt(
            "Kruste & Krume",
            "18.04.26   08:15",
            [("Roggenbrot", 420), ("Apfelkuchen", 320), ("Espresso", 190)],
            "KARTE",
        ),
    )
    yield (
        "paint-shop",
        receipt(
            "Pebble Supply",
            "03 MAY 26   15:06",
            [("Paint - marine", 1430), ("Roller", 750), ("Masking tape", 260)],
            "CASH",
        ),
    )
    yield (
        "IMG_2090",
        receipt(
            "Pebble Supply",
            "06 MAY 26   11:41",
            [("Wood screws", 510), ("Hinges", 420), ("Oak plank", 1680)],
            "CARD",
        ),
    )

    yield (
        "login-flow",
        diagram(
            "Sign in", "Enter email", "Check code", "Valid?", "Open inbox", "Retry"
        ),
    )
    yield (
        "Screenshot_20260412",
        diagram(
            "Order dispatch",
            "New order",
            "Pick items",
            "In stock?",
            "Ship",
            "Back order",
        ),
    )
    yield (
        "backup-check",
        diagram(
            "Nightly backup",
            "Copy files",
            "Verify copy",
            "Match?",
            "Archive",
            "Alert team",
        ),
    )
    yield (
        "Screenshot_20260413",
        diagram(
            "Passwort vergessen",
            "Link senden",
            "Link öffnen",
            "Gültig?",
            "Neu wählen",
            "Abbruch",
            True,
        ),
    )
    yield (
        "retouren",
        diagram(
            "Retoure",
            "Paket öffnen",
            "Ware prüfen",
            "Intakt?",
            "Erstatten",
            "Reparatur",
            True,
        ),
    )
    yield (
        "Screenshot_20260414",
        diagram(
            "Rechnungseingang",
            "PDF lesen",
            "Abgleich",
            "Unter 500?",
            "Buchen",
            "Freigabe",
            True,
        ),
    )

    yield (
        "solar-output",
        chart("Rooftop solar", "Energy in kWh", [74, 64, 69, 42, 19, 12], TEAL, False),
    )
    yield (
        "Screenshot_20260504",
        chart("Heating", "Energy in kWh", [12, 9, 16, 36, 51, 78], RED, False),
    )
    yield (
        "water-usage",
        chart("Garden watering", "Litres per bed", [42, 76, 51, 29, 12, 0], BLUE, True),
    )
    yield (
        "Screenshot_20260505",
        chart("Bestellungen", "Pakete pro Monat", [32, 19, 45, 56, 48, 72], TEAL, True),
    )
    yield (
        "ruecksendungen",
        chart("Rücksendungen", "Pakete pro Monat", [6, 9, 7, 23, 11, 8], RED, True),
    )
    yield (
        "Screenshot_20260506",
        chart("Kundendienst", "Offene Anfragen", [44, 56, 29, 30, 62, 18], BLUE, False),
    )

    yield (
        "Screenshot_20260601",
        phone(
            "Raumfink",
            "Wohnzimmer",
            "21,5 °C",
            "Heizung läuft",
            [("Ziel", "22 °C"), ("Luftfeuchte", "47 %"), ("Absenken", "22:00")],
            "Zeitplan ändern",
            TEAL,
        ),
    )
    yield (
        "bedroom-temp",
        phone(
            "Raumfink",
            "Schlafzimmer",
            "17,0 °C",
            "Fenster offen",
            [("Ziel", "18 °C"), ("Luftfeuchte", "62 %"), ("Absenken", "21:00")],
            "Zeitplan ändern",
            BLUE,
        ),
    )
    yield (
        "Screenshot_20260602",
        phone(
            "Raumfink",
            "Gewächshaus",
            "28,0 °C",
            "Lüften empfohlen",
            [("Ziel", "24 °C"), ("Luftfeuchte", "83 %"), ("Bewässerung", "19:30")],
            "Dach öffnen",
            RED,
        ),
    )
    yield (
        "train-delay",
        phone(
            "Railsprig",
            "North Quay",
            "+18 min",
            "Delayed   /   R 41",
            [("Departs", "10:48"), ("Platform", "7B"), ("To", "Fern Hill")],
            "Other trains",
            RED,
        ),
    )
    yield (
        "Screenshot_20260603",
        phone(
            "Railsprig",
            "North Quay",
            "On time",
            "Local   /   L 12",
            [("Departs", "11:05"), ("Platform", "2"), ("To", "Clay Bay")],
            "Save trip",
            TEAL,
        ),
    )
    yield (
        "ferry-pass",
        phone(
            "Railsprig",
            "Pier West",
            "Boarding",
            "Ferry   /   F 3",
            [("Departs", "09:55"), ("Gate", "C"), ("To", "Clay Bay")],
            "Open ticket",
            BLUE,
        ),
    )

    yield (
        "IMG_2101",
        board("Werkstatt", ["Holz", "Lack", "Büro", "Säge"], "Absaugung!", True),
    )
    yield (
        "kitchen-sketch",
        board("Küche", ["Herd", "Tisch", "Spüle", "Kühlgerät"], "Tür prüfen!", True),
    )
    yield (
        "IMG_2102",
        board("Umzug", ["Packen", "Laden", "Fahrt", "Aufbau"], "Transporter?"),
    )
    yield (
        "launch-timeline",
        board("Spring launch", ["Design", "Build", "Test", "Publish"], "By Friday!"),
    )
    yield (
        "IMG_2103",
        board("Market day", ["Set up", "Bake", "Sell", "Pack up"], "Bring change!"),
    )

    yield (
        "papier-einlegen",
        manual(
            4,
            "Papier einlegen",
            [
                (
                    "Fach öffnen",
                    "Die grüne Taste drücken und die Schublade herausziehen.",
                ),
                (
                    "Stapel einlegen",
                    "Bis zu 80 Blatt mit der weißen Seite nach oben einlegen.",
                ),
                ("Breite einstellen", "Die beiden Schieber an die Kanten schieben."),
            ],
            "Nur trockenes Papier verwenden.",
        ),
    )
    yield (
        "IMG_2120",
        manual(
            5,
            "Papierstau beheben",
            [
                ("Gerät ausschalten", "Den Netzstecker ziehen und kurz warten."),
                (
                    "Klappe anheben",
                    "Die rote Lasche an der Rückseite nach oben ziehen.",
                ),
                (
                    "Blatt entfernen",
                    "Das Blatt mit beiden Händen langsam in Laufrichtung ziehen.",
                ),
            ],
            "Keine spitzen Werkzeuge benutzen.",
        ),
    )
    yield (
        "walzen-reinigen",
        manual(
            6,
            "Walzen reinigen",
            [
                ("Gerät ausschalten", "Den Netzstecker ziehen und das Fach leeren."),
                ("Staub abwischen", "Ein weiches Tuch leicht mit Wasser anfeuchten."),
                ("Trocknen lassen", "Vor dem Einschalten zehn Minuten warten."),
            ],
            "Keine Lösungsmittel verwenden.",
        ),
    )
    yield (
        "IMG_2121",
        manual(
            7,
            "Set the fold",
            [
                (
                    "Choose a guide",
                    "Use the blue guide for a half fold or the yellow guide for thirds.",
                ),
                ("Lock the lever", "Turn the lever until it clicks into place."),
                ("Check the crease", "Feed one test sheet and compare the edges."),
            ],
            "Keep the guides parallel.",
        ),
    )
    yield (
        "sleep-timer",
        manual(
            8,
            "Automatic sleep",
            [
                ("Open settings", "Hold the moon key until the display flashes."),
                ("Choose a delay", "Use the arrows to select 5, 15 or 30 minutes."),
                ("Save the delay", "Press the green key once to confirm."),
            ],
            "Tap any key to wake the machine.",
        ),
    )
    yield (
        "IMG_2122",
        manual(
            9,
            "Read the counter",
            [
                ("Show totals", "Press the key marked with a small stack of paper."),
                ("Switch views", "Tap once to see the number of sheets in this batch."),
                ("Clear the batch", "Hold the key down for four seconds."),
            ],
            "The lifetime total stays intact.",
        ),
    )


if __name__ == "__main__":
    for name, picture in examples():
        picture.save(PICTURES / f"{name}.png", optimize=True)
