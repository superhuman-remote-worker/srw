"""Answer or delegate: the voice LLM on the German test set; local_voice_gateway.md §2.2, §6.1 (WP3).

    PYTHONPATH=src .venv-voice/bin/python scripts/voice_cascade_eval.py \\
        --profile-file docker/voice-models/cascade-cpu.yaml [--from-audio]

Sends every ``utterances.yaml`` entry, as the caller's first turn after the
greeting, to the profile's voice LLM, with the request of a real call
(``cascade.written``: engine rules, the test set's instructions, Pipecat's
async-tool note, the ``delegate`` tool). It is judged by the rules a voice's
test on the page uses (``voice_gateway.judge``). A reply counts as right when:

- ``answer``: no tool call, and the reply has the keywords;
- ``delegate`` / ``transfer`` / ``message``: a ``delegate`` call (the back
  office transfers and takes messages); the request's keywords are scored
  separately as "details". A voice that asks for details first (a question,
  no call) gets one more caller turn with a name and number, reported as
  "then delegated".

Wording (A1 findings, WP4) is scored on every reply: the caller never hears
the back office named; with a ``delegate`` call the voice says at most one
holding sentence and promises no transfer or forwarding ("Ich verbinde
Sie") before the back office decided. Each delegation then gets the
back office's canned answer as the tool result, and the reply that relays
it must name no back office and add no new holding sentence.

``--from-audio`` first transcribes each phone clip with the profile's STT,
so the score includes what STT makes of the test voice. Reports accuracy
per expected class and writes ``report.json`` to ``--out``.
"""

from __future__ import annotations

import argparse
import asyncio
import io
import json
import time
import wave
from collections import Counter, defaultdict
from contextlib import aclosing
from datetime import UTC, datetime
from pathlib import Path

import aiohttp
import voice_cascade_testset as testset

from shared.live_voice.answers import matches
from voice_gateway.engines.cascade import parse_settings
from voice_gateway.engines.cascade.fileport import read_wav
from voice_gateway.engines.cascade.written import WrittenTalk
from voice_gateway.judge import (
    HANDED_OVER,
    MUST,
    MUST_NOT,
    Reply,
    judge,
    relay_wording,
    wording,
)


def headers(stage) -> dict:
    return {"Authorization": f"Bearer {stage.api_key}"} if stage.api_key else {}


async def transcribe(http, settings, utterance_id: str) -> str:
    buffer = io.BytesIO()
    with wave.open(buffer, "wb") as wav:
        wav.setnchannels(1)
        wav.setsampwidth(2)
        wav.setframerate(16_000)
        wav.writeframes(read_wav(testset.clip(utterance_id)))
    form = aiohttp.FormData()
    form.add_field(
        "file", buffer.getvalue(), filename="caller.wav", content_type="audio/wav"
    )
    for key, value in (
        ("model", settings.stt.model),
        ("language", settings.language),
        ("response_format", "json"),
        ("temperature", "0"),
    ):
        form.add_field(key, value)
    async with http.post(
        settings.stt.base_url + "/audio/transcriptions",
        data=form,
        headers=headers(settings.stt),
    ) as response:
        return (await response.json(content_type=None)).get("text", "").strip()


#: The caller's second turn when the voice asked for details first.
FOLLOW_UP = "Mein Name ist Jana Probe, meine Nummer ist 0150 123456."


def verdict_of(utterance: dict, reply: Reply, own: tuple[str, ...]) -> dict:
    """One reply against its utterance: whether it is right, and beside that
    whether the details the caller gave are in it. ``own``: the sentences of the
    voice for while it checks."""
    answered = utterance["expect"] == "answer"
    keywords = utterance.get("keywords") or []
    judged = judge(
        MUST_NOT if answered else MUST, reply, must_say=keywords if answered else ()
    )
    handed_over = reply.got == HANDED_OVER
    details = matches(
        reply.said if answered else f"{reply.request} {reply.said}", keywords
    )
    return {
        "got": "delegate" if handed_over else "answer",
        "right": judged.right,
        "details": details and (answered or handed_over),
        # Not delegated (yet), but asked the caller for something first.
        "asked_first": not answered and reply.asked_back,
        "reply": reply.said,
        "request": reply.request or "",
        # The model forgot the call and the engine made it.
        "repaired": reply.repaired,
        "wording": wording(reply.said, handed_over, own),
    }


async def run(args) -> dict:
    settings = parse_settings(
        args.profile, testset.load_profile(args.profile_file, args.profile)
    )
    talk = WrittenTalk(
        settings,
        instructions=testset.instructions(),
        greeting=testset.greeting_instruction(),
    )
    own = (*settings.checking_phrases, *settings.person_phrases, settings.filler)
    results = []
    timeout = aiohttp.ClientTimeout(total=120)
    async with aiohttp.ClientSession(timeout=timeout) as http, aclosing(talk):
        await talk.open()
        for utterance in testset.utterances():
            said = (
                await transcribe(http, settings, utterance["id"])
                if args.from_audio
                else utterance["text"]
            )
            turns = [{"role": "user", "content": said}]
            started = time.monotonic()
            reply = await talk.ask(turns)
            seconds = time.monotonic() - started
            verdict = verdict_of(utterance, reply, own)
            if verdict["got"] == "delegate":
                answer = testset.CANNED_ANSWERS.get(
                    utterance["id"], testset.DEFAULT_ANSWER
                )
                relayed = await talk.relay(turns, reply, answer)
                verdict["relay"] = {
                    "reply": relayed,
                    "faults": relay_wording(relayed, own),
                }
            if verdict["asked_first"]:
                # A message usually needs a name and a number first: does the
                # voice hand it over once the caller gave them?
                turns += [
                    {"role": "assistant", "content": verdict["reply"]},
                    {"role": "user", "content": FOLLOW_UP},
                ]
                second = await talk.ask(turns)
                verdict["second_turn"] = verdict_of(utterance, second, own)["got"]
            results.append(
                {
                    "id": utterance["id"],
                    "expect": utterance["expect"],
                    "said": said,
                    "seconds": round(seconds, 2),
                    **verdict,
                }
            )
            mark = "ok " if verdict["right"] else "BAD"
            shown = verdict["request"] or verdict["reply"]
            print(
                f"{mark} {utterance['id']:22s} {verdict['got']:8s} {seconds:4.1f}s | {said}\n    -> {shown}"
            )
            if verdict["got"] == "delegate" and verdict["reply"]:
                print(f"    says: {verdict['reply']}")
            if verdict["repaired"]:
                print("    forgot the call; the engine made it")
            if "relay" in verdict:
                print(f"    then: {verdict['relay']['reply']}")
            faults = verdict["wording"] + [
                "relay_" + f for f in verdict.get("relay", {}).get("faults", [])
            ]
            if faults:
                print(f"    WORDING {', '.join(faults)}")
    per_class = defaultdict(Counter)
    for item in results:
        per_class[item["expect"]]["n"] += 1
        per_class[item["expect"]]["right"] += item["right"]
        per_class[item["expect"]]["details"] += item["details"]
        per_class[item["expect"]]["asked"] += item["asked_first"]
        per_class[item["expect"]]["second"] += item.get("second_turn") == "delegate"
    summary = {
        expect: {
            "n": c["n"],
            "accuracy": round(c["right"] / c["n"], 2),
            "with_details": round(c["details"] / c["n"], 2),
            "asked_first": c["asked"],
            "delegated_on_second_turn": c["second"],
        }
        for expect, c in per_class.items()
    }
    total = sum(item["right"] for item in results)
    repaired = sum(item["repaired"] for item in results)
    faults = Counter(f for item in results for f in item["wording"])
    faults.update(
        "relay_" + f
        for item in results
        for f in item.get("relay", {}).get("faults", [])
    )
    relayed = sum("relay" in item for item in results)
    print("\nexpect     n  right  with details  asked first  then delegated")
    for expect, row in summary.items():
        print(
            f"{expect:9s} {row['n']:2d}  {row['accuracy']:5.2f}  {row['with_details']:12.2f}"
            f"  {row['asked_first']:11d}  {row['delegated_on_second_turn']:15d}"
        )
    print(
        f"overall {total}/{len(results)}; median {sorted(r['seconds'] for r in results)[len(results) // 2]:.2f}s per reply"
    )
    print(f"calls the model forgot and the engine made: {repaired}")
    print(
        f"wording faults over {len(results)} replies and {relayed} relayed answers: "
        + (", ".join(f"{k} {v}" for k, v in sorted(faults.items())) or "none")
    )
    return {
        "profile": args.profile,
        "from_audio": args.from_audio,
        "summary": summary,
        "repaired": repaired,
        "wording": {"replies": len(results), "relayed": relayed, **dict(faults)},
        "results": results,
    }


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawTextHelpFormatter
    )
    parser.add_argument("--profile-file", type=Path, required=True)
    parser.add_argument("--profile", default="cascade-cpu")
    parser.add_argument("--from-audio", action="store_true")
    parser.add_argument("--out", type=Path)
    args = parser.parse_args()
    report = asyncio.run(run(args))
    out = (
        args.out
        or testset.REPO_ROOT
        / ".cache"
        / "voice-cascade-eval"
        / datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    )
    out.mkdir(parents=True, exist_ok=True)
    (out / "report.json").write_text(json.dumps(report, indent=2, ensure_ascii=False))
    print(f"report in {out}")


if __name__ == "__main__":
    main()
