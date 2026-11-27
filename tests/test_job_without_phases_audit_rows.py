"""A job without phases writes no phase label on its audit and chat rows.

The graph alternates strategic and tactical phases and every node passes the
current one along with the rows it writes. A job that was not given
``next_phase_todos`` never leaves the first phase, so all its rows said
"strategic" (phase 0): the Cockpit's workbench showed a STRATEGIC badge on
every turn of a job whose own settings say it has no phases.

The worker follows its bound tools: ``UniversalAgent._setup_job_tools`` tells
the audit record whether the job has the phase tool
(``agent.core.archiver.declare_job_phases``), and the rows of a job without it
carry no phase and no phase number. A job with the phase tool keeps its labels
exactly, and so does a job nobody declared.

These run the compiled graph (``tests/_job_without_phases_harness.py``) over a
writer that captures the rows.
"""

from __future__ import annotations

from uuid import uuid4

import pytest

from agent.core import archiver as archiver_module
from agent.core.archiver import LLMArchiver, declare_job_phases
from agent.tools.core.job import _final_phase_data, _missing_deliverable_refused
from tests._job_without_phases_harness import (
    DIRECT_TASK_TOOLS,
    JOB_ID,
    PHASED_TOOLS,
    build_job,
    job_complete_call,
    write_file_call,
)
from tests.test_archiver_pg import FakeWriter


@pytest.fixture(autouse=True)
def _clean_process_caches():
    _final_phase_data.clear()
    _missing_deliverable_refused.clear()
    yield
    _final_phase_data.clear()
    _missing_deliverable_refused.clear()


@pytest.fixture
def rows(monkeypatch):
    """The audit record of this process, over a writer that keeps the rows."""
    writer = FakeWriter()
    monkeypatch.setattr(archiver_module, "_default_archiver", LLMArchiver(writer))
    return writer


async def _run(tmp_path, tool_names, *, declare: bool = True):
    job = build_job(
        tmp_path,
        [write_file_call("call_write"), job_complete_call()],
        tool_names=tool_names,
    )
    if declare:
        # What UniversalAgent._setup_job_tools does once the tools are loaded.
        declare_job_phases(JOB_ID, [tool.name for tool in job.tools])
    out = await job.start()
    assert out["should_stop"] is True and out.get("error") is None
    return job


class TestRowsOfAJobRunThroughTheGraph:
    @pytest.mark.asyncio
    async def test_a_job_without_the_phase_tool_writes_no_phase(self, tmp_path, rows):
        await _run(tmp_path, DIRECT_TASK_TOOLS)

        kinds = {row["step_type"] for row in rows.pre_rows}
        assert {"initialize", "llm", "tool"} <= kinds
        assert [
            (row["step_type"], row["phase"], row["phase_number"])
            for row in rows.pre_rows
            if row["phase"] is not None or row["phase_number"] is not None
        ] == []
        assert len(rows.chat_rows) == 2
        assert [(row["phase"], row["phase_number"]) for row in rows.chat_rows] == [
            (None, None),
            (None, None),
        ]

    @pytest.mark.asyncio
    async def test_a_job_with_the_phase_tool_keeps_its_labels(self, tmp_path, rows):
        await _run(tmp_path, PHASED_TOOLS)

        steps = [row for row in rows.pre_rows if row["step_type"] in ("llm", "tool")]
        assert steps
        assert {(row["phase"], row["phase_number"]) for row in steps} == {
            ("strategic", 0)
        }
        assert [(row["phase"], row["phase_number"]) for row in rows.chat_rows] == [
            ("strategic", 0),
            ("strategic", 0),
        ]

    @pytest.mark.asyncio
    async def test_a_job_nobody_declared_keeps_what_the_graph_passes(
        self, tmp_path, rows
    ):
        await _run(tmp_path, DIRECT_TASK_TOOLS, declare=False)

        assert {row["phase"] for row in rows.chat_rows} == {"strategic"}


class TestDeclaringAJob:
    def test_the_phase_tool_decides(self):
        writer = FakeWriter()
        archiver = LLMArchiver(writer)
        without, with_phases, undeclared = str(uuid4()), str(uuid4()), str(uuid4())
        archiver.set_job_phased(without, False)
        archiver.set_job_phased(with_phases, True)

        for job in (without, with_phases, undeclared):
            archiver.audit_step(
                job,
                "worker",
                "check",
                "check_todos",
                3,
                phase="tactical",
                phase_number=2,
            )
            archiver.audit_tool_call(
                job,
                "worker",
                3,
                "read_file",
                "c1",
                {},
                phase="tactical",
                phase_number=2,
            )
            archiver.audit_llm_call(
                job, "worker", 3, "m", 4, 4, phase="tactical", phase_number=2
            )
        labels = {
            job: {
                (r["phase"], r["phase_number"])
                for r in writer.pre_rows
                if r["job_id"] == job
            }
            for job in (without, with_phases, undeclared)
        }
        assert labels == {
            without: {(None, None)},
            with_phases: {("tactical", 2)},
            undeclared: {("tactical", 2)},
        }

    def test_a_job_can_be_declared_again(self):
        # The same process may run a job again after its settings changed.
        writer = FakeWriter()
        archiver = LLMArchiver(writer)
        job = str(uuid4())
        archiver.set_job_phased(job, False)
        archiver.set_job_phased(job, True)
        archiver.audit_step(
            job, "worker", "check", "n", 1, phase="strategic", phase_number=0
        )
        assert writer.pre_rows[-1]["phase"] == "strategic"

    def test_declared_jobs_do_not_pile_up_in_a_long_lived_process(self):
        archiver = LLMArchiver(FakeWriter())
        first = str(uuid4())
        archiver.set_job_phased(first, False)
        for _ in range(archiver_module._UNPHASED_JOBS_KEPT + 10):
            archiver.set_job_phased(str(uuid4()), False)
        assert len(archiver._unphased_jobs) == archiver_module._UNPHASED_JOBS_KEPT
        assert first not in archiver._unphased_jobs

    def test_declare_reads_the_loaded_tools(self, monkeypatch):
        writer = FakeWriter()
        monkeypatch.setattr(archiver_module, "_default_archiver", LLMArchiver(writer))
        archiver = archiver_module.get_archiver()
        direct, phased, unknown = str(uuid4()), str(uuid4()), str(uuid4())
        declare_job_phases(direct, ["job_complete", "write_file"])
        declare_job_phases(
            phased, ["job_complete", "next_phase_todos", "todo_complete"]
        )
        # An unknown tool list counts as bound (agent.core.bound_tools).
        declare_job_phases(unknown, None)
        declare_job_phases(None, ["job_complete"])  # no job: nothing to declare
        assert set(archiver._unphased_jobs) == {direct}

    def test_declare_without_an_audit_store_does_nothing(self, monkeypatch):
        monkeypatch.setattr(archiver_module, "_default_archiver", None)
        monkeypatch.setattr(LLMArchiver, "from_env", classmethod(lambda cls: None))
        declare_job_phases(str(uuid4()), ["job_complete"])
