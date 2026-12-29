---
title: Talk to an agent
description: Let people talk with an SRW agent by voice - from the Cockpit, from a page or display of your own, or by phone - and choose the voice, with the models of any provider.
---

# Talk to an agent

An SRW job can hold a conversation by voice. A **voice** talks with the person,
and the job's agent, the **back office**, looks things up and does the work while
the talk goes on. The transcript, the questions to the agent and the cost stay
with the job. No sound is stored.

> **Experimental**, except for phone lines on GPT-Live. Talks from a page and
> voices of three models work and are tested, but details may still change. The
> release notes say so when they do.

## Three ways in

| From | What it needs |
|---|---|
| The Cockpit | A live automation. Everybody who may run it has a **Call** button at it. |
| A page, a display or a device of yours | The same automation and a small server of yours that starts the talk ([Talk to an automation from a page](api.md#talk-to-an-automation-from-a-page)). |
| A phone | A number at OpenAI's SIP service, or your own phone system with the [voice gateway](voice-gateway.md). |

A browser gives a page the microphone only over HTTPS or on `localhost`.

## Two kinds of voice

| | Based on GPT-Live | A voice pipeline |
|---|---|---|
| What speaks | One model of OpenAI hears, answers and speaks | One model recognises speech, one answers, one speaks. Each is chosen by itself |
| Where the sound goes | From the page straight to OpenAI | To your voice gateway, and from there to the three models: on your own GPU, at a provider, or mixed |
| What it needs | An OpenAI key | The voice gateway (`voiceGateway.enabled`), and for talks from a page `voiceGateway.audioSocket.enabled` |

In a pipeline each part can come from another provider: any server with OpenAI's
API format, or ElevenLabs for hearing and speaking. An admin adds the models and
their keys under **Admin → Models**; users choose among them. The page
[Local phone lines](voice-gateway.md#stages-and-their-formats) describes the
formats.

## Set it up

An operator switches on the driver for voice lines once:

```yaml
connectors:
  servicePods:
    enabled: true
  drivers:
    gptLiveSip:
      enabled: true
      timezone: Europe/Berlin   # the voice tells date and time in this zone
```

Then, in the Cockpit:

1. **Connectors**: add a **Voice line**. Its model is GPT-Live or a voice of your
   gateway.
2. **Automations**: make one with the trigger **Incoming live session**, and choose
   the line under **Live connectors**.
3. Choose the **expert**. It is who the assistant is, and its tools are what the
   back office can use. Add what the agent should reach, for example an MCP server,
   as a connector.
4. Write under **What the voice should know** the facts it can say without asking:
   opening hours, prices, names.
5. Leave the job without a workspace unless it needs one. The voice speaks at once
   either way, but the agent joins after about 10 seconds without a workspace and
   after 40 to 60 seconds with one, in our tests.
6. Press **Call**.

## Put a voice together

**Customize → Voice pipelines → New voice.** A voice holds only how it speaks: its
models with their settings, and a short text such as "Speak warmly and in short
sentences". What the assistant knows stays with the automation and its expert, so
you can change the voice without losing the facts.

Try it on the same page, saved or not:

- **Check the servers** (pipelines only) asks each of the three models once and
  says which one does not answer, and why.
- **Try as text** (pipelines only) plays situations and marks where the voice should
  have asked the agent and did not.
- **Talk with it** opens a talk with your microphone and shows under each answer
  what the time went to. No job starts, and nothing said is kept.

Then choose it under **Voice** in the automation. An admin can also **share it with
everybody**.

A cloned voice needs the consent of the person it was made from, and people must be
told that they hear an artificial voice. Read your provider's terms, too.

## When a voice fails

An admin chooses two voices under **Admin → Models → Defaults**:

- **Live voice** speaks where neither the automation nor its expert names one.
- **Backup live voice** goes on when the voice of a talk fails.

| The talk runs | The backup can take over |
|---|---|
| in the voice gateway | before the greeting and in the middle of the talk |
| at OpenAI, from a page | before the greeting. A backup that is a pipeline then holds the talk on a line of the gateway |
| at OpenAI, by phone | before the greeting, and only with another GPT-Live voice |

Without a backup, or when it fails too, the talk ends, and its job is marked as
failed with the reason. SRW does not test the backup by itself: try it now and then.
The details are in [When a voice fails](api.md#when-a-voice-fails).

## What it does not do

- One talk is one job, and there is one person on each line: no meetings yet. Talks
  know of each other only when their expert names the tools for it
  ([Messages between agents](security-model.md#messages-between-agents)).
- A talk that broke off cannot be joined again. Start a new one.
- The voice itself has no tools. It hands every lookup to the agent.

## Privacy

The Cockpit says before every talk that you are talking to an AI assistant, and so does
the greeting of the bundled receptionist. If you write a greeting of your own, keep
that sentence in it. The transcript is kept with the job and goes with it when the job
is deleted; a copy stays in the audit store. Which provider hears the sound and reads the words depends on the voice; the
form marks each model that runs outside your installation. If strangers can talk to
your assistant, read
[People who talk with a line](voice-gateway.md#people-who-talk-with-a-line) first.
