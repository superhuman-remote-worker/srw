# Knowledge base picture search

This small regression set measures what comes back through the
[public knowledge API](../../docs/api.md#search). It mixes a fictional
household's records with those of a small paper goods business. Similar
pictures share a subject or a layout. For example, two bakery receipts
include rye bread, but only one includes coffee.

- [60 pictures](pictures.yaml) include 25 photographs and 35 drawn examples.
  Half have descriptive names. The other half use camera or screenshot names.
- [15 notes](notes/) embed 25 different pictures. Some labels help, some
  are empty and some just say “photo” or “Scan”. The other 35 pictures
  have no incoming links. Captions and answers stay local.
- [120 questions](questions.yaml) include 90 with one or more acceptable
  pictures. Each language has 15 short searches, 15 sentences and 15
  searches with a distinguishing detail. Another 15 questions have answers
  in notes only and 15 ask for pictures that are absent.

## Run

From the checkout root, use the project's Python environment with Pillow,
PyYAML, httpx and the SRW packages available. Validation works offline.

```bash
export PYTHONPATH="$PWD/src:$PWD"
python -m eval.kb_pictures.run --validate-only
python -m eval.kb_pictures.run --help
```

For a live measurement use an **empty, disposable project knowledge base**.
Set `SRW` to the server URL before `/api`, `KB` to the project ID and `TOKEN`
to a bearer token with `knowledge:write:<id>`. Pass the name of the token
variable. Configure the picture model on the server for the full arm.

```bash
python -m eval.kb_pictures.run --server "$SRW" --token-env TOKEN --kb "$KB" --arm names --clean
python -m eval.kb_pictures.run --server "$SRW" --token-env TOKEN --kb "$KB" --arm all --clean
# Repeat a measurement using a previous result as the baseline.
python -m eval.kb_pictures.run --server "$SRW" --token-env TOKEN --kb "$KB" --arm all --clean --compare old.json
```

The runner probes ordinary search for `files` before writing. It creates
pictures in `knowledge/pics/` and complete Markdown notes in
`knowledge/notes/` through the [file route](../../docs/api.md#store-a-file).
Existing paths cause an error. It polls search until `pending_files` reaches
zero, with a 15 minute timeout. `--clean` attempts to delete only the versions
created during this invocation, even after an error. Without it the uploads
remain. Deletions leave Git history in the project.

`names` requests `mode: words`, which can use filenames, folders and
labels. `all` leaves mode to the server. It is the model arm for the alarm,
so check that a picture model really ran. A fallback, an unavailable model
or another file in the project can change the results. The ignored
`runs/<UTC time>-<arm>.json` records each query, its acceptable answers,
both ordered lists of paths, each answer's place, the actual modes, notices
and whether the note hits matched.

## Reading the numbers

Each question has two picture searches and a note-only control.

- File-only search asks for up to ten files without the ordinary score
  cutoff. This is the ranking used for comparisons and the alarm.
- Ordinary search leaves out `kind` and uses the server's default limits.
  For each set of 15 negative questions the runner reports how many
  pictures appeared, their mean per question and how often any appeared.
  A similar picture can still be useful when the requested one is missing.
- The control sends `kind: ["note"]` and checks the full ordered `hits`
  against ordinary search. File-only search suppresses note results.
  A mismatch merits investigation even when picture ranking improves.

Both ranking tables use one-based places matched by the full knowledge path. The best
acceptable place counts once per positive question. First and top five
are the fractions with a correct result at place one or within places
one through five. Mean reciprocal rank (MRR) averages 1 / place. A miss
contributes zero to all three and appears as `null` in JSON. Breakdowns
use question language, picture kind and question form.

`--compare` matches IDs and checks the questions and answer keys.
Six or more questions losing first place give exit 1, even if other
questions gained first place. A top-five rate below 95% in the full arm
prints an alarm. The alarm alone leaves exit 0. A failed run or invalid
corpus gives exit 2. Compare the same arm under like conditions for a
release check. The set is small and the questions were written after
viewing the pictures. These results cannot predict performance on a
personal collection or isolate the model's contribution.

## Maintaining the set

Run `python -m eval.kb_pictures.make_pictures` to redraw the PNGs. The
generator uses Pillow with DejaVu Sans (regular and bold), Liberation Mono,
Liberation Serif and Comic Neue Bold installed as system fonts. It uses no
network or randomness. Use the same font and Pillow versions to reproduce
the rendering. The shops, apps and manual are fictional.

The JPEGs were checked individually against the CC0 dedication on each
Wikimedia Commons file page. They were oriented, reduced to at most 760
pixels on the long side and re-encoded without camera metadata. Inspect
each new file and its licence before adding it. Offline validation checks
the manifest, decoded files, metadata, size budget, note links and answer
key. It cannot verify rights or judge whether every plausible answer was
included. The test compares the table below to the manifest. To regenerate
the table, replace everything below its heading with the output of

```bash
python -c 'from eval.kb_pictures import corpus; print(corpus.sources(corpus.load()[0]))'
```

## Sources and licences

| File | Source | Author | Licence |
|---|---|---|---|
| [fruit-and-water.jpg](pictures/fruit-and-water.jpg) | [Wikimedia Commons](https://commons.wikimedia.org/wiki/File:Bowl_of_Fruit_with_Water.jpg) | Alabama Extension | CC0-1.0 |
| [IMG_3102.jpg](pictures/IMG_3102.jpg) | [Wikimedia Commons](https://commons.wikimedia.org/wiki/File:Bowl_of_Fruit.jpg) | Alabama Extension | CC0-1.0 |
| [melon-salad.jpg](pictures/melon-salad.jpg) | [Wikimedia Commons](https://commons.wikimedia.org/wiki/File:Honeydew_melon_and_blueberries_and_strawberries_in_bowl.JPG) | Tomwsulcer | CC0-1.0 |
| [IMG_3104.jpg](pictures/IMG_3104.jpg) | [Wikimedia Commons](https://commons.wikimedia.org/wiki/File:Raspberries-1426859_960_720.jpg) | Pixel 2013 | CC0-1.0 |
| [fresh-raspberries.jpg](pictures/fresh-raspberries.jpg) | [Wikimedia Commons](https://commons.wikimedia.org/wiki/File:Red_raspberries_in_a_bowl.jpg) | Tomwsulcer | CC0-1.0 |
| [berry-bowl.jpg](pictures/berry-bowl.jpg) | [Wikimedia Commons](https://commons.wikimedia.org/wiki/File:Raspberries_in_a_little_bowl.jpg) | Daderot | CC0-1.0 |
| [IMG_3107.jpg](pictures/IMG_3107.jpg) | [Wikimedia Commons](https://commons.wikimedia.org/wiki/File:Blueberries_in_a_little_bowl.jpg) | Daderot | CC0-1.0 |
| [IMG_3110.jpg](pictures/IMG_3110.jpg) | [Wikimedia Commons](https://commons.wikimedia.org/wiki/File:Cactus_en_pots.jpg) | Quinze2001 | CC0-1.0 |
| [IMG_3112.jpg](pictures/IMG_3112.jpg) | [Wikimedia Commons](https://commons.wikimedia.org/wiki/File:Conophytum_calculus_-_Namaqualand_-_South_Africa_6.jpg) | Abu Shawka | CC0-1.0 |
| [tall-cactus.jpg](pictures/tall-cactus.jpg) | [Wikimedia Commons](https://commons.wikimedia.org/wiki/File:Growing_cactus.jpg) | Gladys Wumpini Mumuni | CC0-1.0 |
| [IMG_3114.jpg](pictures/IMG_3114.jpg) | [Wikimedia Commons](https://commons.wikimedia.org/wiki/File:Dudleya_anomala_growing_on_my_roof.jpg) | Toyonbro | CC0-1.0 |
| [snake-plant.jpg](pictures/snake-plant.jpg) | [Wikimedia Commons](https://commons.wikimedia.org/wiki/File:Snake_plant_Sansevieria_growing_in_a_pot_portrait.jpg) | 999real | CC0-1.0 |
| [IMG_3130.jpg](pictures/IMG_3130.jpg) | [Wikimedia Commons](https://commons.wikimedia.org/wiki/File:Long-nosePliers.jpg) | Raysonho @ Open Grid Scheduler / Grid Engine | CC0-1.0 |
| [bent-nails.jpg](pictures/bent-nails.jpg) | [Wikimedia Commons](https://commons.wikimedia.org/wiki/File:Hammer-1629587.jpg) | Grieslightnin | CC0-1.0 |
| [IMG_3132.jpg](pictures/IMG_3132.jpg) | [Wikimedia Commons](https://commons.wikimedia.org/wiki/File:Outils_pour_bois_et_m%C3%A9tal.jpg) | Van Der Meulen Christofle | CC0-1.0 |
| [wet-wooden-bridge.jpg](pictures/wet-wooden-bridge.jpg) | [Wikimedia Commons](https://commons.wikimedia.org/wiki/File:Puente_de_madera_en_sendero.jpg) | UsAcantilado | CC0-1.0 |
| [IMG_3141.jpg](pictures/IMG_3141.jpg) | [Wikimedia Commons](https://commons.wikimedia.org/wiki/File:20200923Steinbachtal1.jpg) | AnRo0002 | CC0-1.0 |
| [broken-bridge.jpg](pictures/broken-bridge.jpg) | [Wikimedia Commons](https://commons.wikimedia.org/wiki/File:Wooden_bridge_in_poor_condition.jpg) | Aktiivimallikansalainen | CC0-1.0 |
| [IMG_3143.jpg](pictures/IMG_3143.jpg) | [Wikimedia Commons](https://commons.wikimedia.org/wiki/File:Wooden_path_in_the_forest_on_the_trail_to_Trebevi%C4%87.jpg) | Michalgwo | CC0-1.0 |
| [creek-crossing.jpg](pictures/creek-crossing.jpg) | [Wikimedia Commons](https://commons.wikimedia.org/wiki/File:Wooden_Footbridge_across_a_Shaded_Creek_-_Murrieta%2C_California.jpg) | Z3lvs | CC0-1.0 |
| [IMG_3145.jpg](pictures/IMG_3145.jpg) | [Wikimedia Commons](https://commons.wikimedia.org/wiki/File:TRAIL_WOOD_BRIDGE.jpg) | Thakerus | CC0-1.0 |
| [windmill-entrance.jpg](pictures/windmill-entrance.jpg) | [Wikimedia Commons](https://commons.wikimedia.org/wiki/File:Zaandplatte_10_Juli_2025.jpg) | Freek Verkerk | CC0-1.0 |
| [IMG_3151.jpg](pictures/IMG_3151.jpg) | [Wikimedia Commons](https://commons.wikimedia.org/wiki/File:Dutch_Windmill_-_San_Francisco%2C_CA.jpg) | Daderot | CC0-1.0 |
| [canal-windmills.jpg](pictures/canal-windmills.jpg) | [Wikimedia Commons](https://commons.wikimedia.org/wiki/File:Dutch_windmill_at_Kinderdijk_pic26.JPG) | Alf van Beem | CC0-1.0 |
| [mill-reflection.jpg](pictures/mill-reflection.jpg) | [Wikimedia Commons](https://commons.wikimedia.org/wiki/File:Dutch_windmill_at_Kinderdijk_pic46.JPG) | Alf van Beem | CC0-1.0 |
| [garden-centre.png](pictures/garden-centre.png) | [Generator](make_pictures.py) | SRW contributors | Apache-2.0 |
| [IMG_2041.png](pictures/IMG_2041.png) | [Generator](make_pictures.py) | SRW contributors | Apache-2.0 |
| [bread-rolls.png](pictures/bread-rolls.png) | [Generator](make_pictures.py) | SRW contributors | Apache-2.0 |
| [IMG_2076.png](pictures/IMG_2076.png) | [Generator](make_pictures.py) | SRW contributors | Apache-2.0 |
| [paint-shop.png](pictures/paint-shop.png) | [Generator](make_pictures.py) | SRW contributors | Apache-2.0 |
| [IMG_2090.png](pictures/IMG_2090.png) | [Generator](make_pictures.py) | SRW contributors | Apache-2.0 |
| [login-flow.png](pictures/login-flow.png) | [Generator](make_pictures.py) | SRW contributors | Apache-2.0 |
| [Screenshot_20260412.png](pictures/Screenshot_20260412.png) | [Generator](make_pictures.py) | SRW contributors | Apache-2.0 |
| [backup-check.png](pictures/backup-check.png) | [Generator](make_pictures.py) | SRW contributors | Apache-2.0 |
| [Screenshot_20260413.png](pictures/Screenshot_20260413.png) | [Generator](make_pictures.py) | SRW contributors | Apache-2.0 |
| [retouren.png](pictures/retouren.png) | [Generator](make_pictures.py) | SRW contributors | Apache-2.0 |
| [Screenshot_20260414.png](pictures/Screenshot_20260414.png) | [Generator](make_pictures.py) | SRW contributors | Apache-2.0 |
| [solar-output.png](pictures/solar-output.png) | [Generator](make_pictures.py) | SRW contributors | Apache-2.0 |
| [Screenshot_20260504.png](pictures/Screenshot_20260504.png) | [Generator](make_pictures.py) | SRW contributors | Apache-2.0 |
| [water-usage.png](pictures/water-usage.png) | [Generator](make_pictures.py) | SRW contributors | Apache-2.0 |
| [Screenshot_20260505.png](pictures/Screenshot_20260505.png) | [Generator](make_pictures.py) | SRW contributors | Apache-2.0 |
| [ruecksendungen.png](pictures/ruecksendungen.png) | [Generator](make_pictures.py) | SRW contributors | Apache-2.0 |
| [Screenshot_20260506.png](pictures/Screenshot_20260506.png) | [Generator](make_pictures.py) | SRW contributors | Apache-2.0 |
| [Screenshot_20260601.png](pictures/Screenshot_20260601.png) | [Generator](make_pictures.py) | SRW contributors | Apache-2.0 |
| [bedroom-temp.png](pictures/bedroom-temp.png) | [Generator](make_pictures.py) | SRW contributors | Apache-2.0 |
| [Screenshot_20260602.png](pictures/Screenshot_20260602.png) | [Generator](make_pictures.py) | SRW contributors | Apache-2.0 |
| [train-delay.png](pictures/train-delay.png) | [Generator](make_pictures.py) | SRW contributors | Apache-2.0 |
| [Screenshot_20260603.png](pictures/Screenshot_20260603.png) | [Generator](make_pictures.py) | SRW contributors | Apache-2.0 |
| [ferry-pass.png](pictures/ferry-pass.png) | [Generator](make_pictures.py) | SRW contributors | Apache-2.0 |
| [IMG_2101.png](pictures/IMG_2101.png) | [Generator](make_pictures.py) | SRW contributors | Apache-2.0 |
| [kitchen-sketch.png](pictures/kitchen-sketch.png) | [Generator](make_pictures.py) | SRW contributors | Apache-2.0 |
| [IMG_2102.png](pictures/IMG_2102.png) | [Generator](make_pictures.py) | SRW contributors | Apache-2.0 |
| [launch-timeline.png](pictures/launch-timeline.png) | [Generator](make_pictures.py) | SRW contributors | Apache-2.0 |
| [IMG_2103.png](pictures/IMG_2103.png) | [Generator](make_pictures.py) | SRW contributors | Apache-2.0 |
| [papier-einlegen.png](pictures/papier-einlegen.png) | [Generator](make_pictures.py) | SRW contributors | Apache-2.0 |
| [IMG_2120.png](pictures/IMG_2120.png) | [Generator](make_pictures.py) | SRW contributors | Apache-2.0 |
| [walzen-reinigen.png](pictures/walzen-reinigen.png) | [Generator](make_pictures.py) | SRW contributors | Apache-2.0 |
| [IMG_2121.png](pictures/IMG_2121.png) | [Generator](make_pictures.py) | SRW contributors | Apache-2.0 |
| [sleep-timer.png](pictures/sleep-timer.png) | [Generator](make_pictures.py) | SRW contributors | Apache-2.0 |
| [IMG_2122.png](pictures/IMG_2122.png) | [Generator](make_pictures.py) | SRW contributors | Apache-2.0 |
