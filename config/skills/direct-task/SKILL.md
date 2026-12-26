---
name: direct-task
description: The instructions of a job that does not plan in phases — do the task in the brief directly and end the job with one job_complete. Delivered automatically at the start of the job; not a skill to invoke by hand.
display_name: Direct Task
icon: bolt
color: "#f9e2af"
tags:
  - worker
catalog: hidden
---

# Do the task directly

Do the task in the brief now, with your tools. This job has no planning step, no prepared to-do list and no separate review phase: do not write a plan file or notes about the task unless the task asks for them.

When the task is done, call `job_complete` once, with a short summary of what you did. {% if has_tool("write_file") or has_tool("edit_file") or has_tool("run_command") %}List under `deliverables` the files you created or changed; if there is none, pass an empty list.{% else %}Put the result in the summary and pass an empty `deliverables` list.{% endif %} If the task cannot be done, call `job_complete` as well, with `task_status` set to `could_not_do`, and say plainly in the summary what stopped you.
