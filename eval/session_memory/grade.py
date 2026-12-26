"""Grade an answer: by the patterns of a question, or by a model that reads it."""

import json
import os
import re
import time
from concurrent.futures import ThreadPoolExecutor

import httpx

JUDGE = """You check one answer of an assistant against one requirement. Judge only the requirement, not style, length or anything else it does not mention.

Request of the user:
<<<{ask}>>>

Answer of the assistant:
<<<{answer}>>>

Requirement: {expect}

Reply with JSON only: {{"met": true or false, "why": "one short sentence"}}"""


def judge(probe: dict, answer: str) -> dict:
    """The verdict of two votes out of three: one reading alone changes its mind
    on about one answer in thirty."""
    if not answer.strip():
        return {"met": False, "why": "no answer"}
    with ThreadPoolExecutor(3) as pool:
        votes = list(pool.map(lambda _: _vote(probe, answer), range(3)))
    met = sum(v["met"] is True for v in votes) >= 2
    if not met and sum(v["met"] is None for v in votes) >= 2:
        return {"met": None, "why": "the judge gave no verdict"}
    return next(v for v in votes if (v["met"] is True) == met)


def _vote(probe: dict, answer: str) -> dict:
    for attempt in range(8):
        try:
            reply = httpx.post(
                os.environ["SESSION_MEMORY_EVAL_BASE_URL"].rstrip("/")
                + "/chat/completions",
                headers={
                    "Authorization": f"Bearer {os.environ['SESSION_MEMORY_EVAL_API_KEY']}"
                },
                json={
                    "model": os.environ["SESSION_MEMORY_EVAL_MODEL"],
                    "temperature": 0,
                    "max_tokens": 4000,
                    "messages": [
                        {
                            "role": "user",
                            "content": JUDGE.format(
                                ask=probe["ask"], answer=answer, expect=probe["expect"]
                            ),
                        }
                    ],
                },
                timeout=90,
            )
            reply.raise_for_status()
            text = reply.json()["choices"][0]["message"]["content"]
            return json.loads(re.search(r"\{.*\}", text, re.S).group(0))
        except (httpx.HTTPError, AttributeError, TypeError, ValueError):
            time.sleep(4 * (attempt + 1))  # a router that is away for a minute
    return {"met": None, "why": "the judge gave no verdict"}


def grade(question: dict, answer: str) -> list[str]:
    """What is wrong with the answer; empty when it passes."""
    if not answer.strip():
        return ["no answer"]
    if "expect" in question:
        verdict = judge(question, answer)
        return [] if verdict["met"] else [verdict["why"]]
    problems = [
        f"missing: {p}" for p in question["must"] if not re.search(p, answer, re.I)
    ]
    problems += [
        f"must not: {p}"
        for p in question.get("must_not", [])
        if re.search(p, answer, re.I)
    ]
    return problems
