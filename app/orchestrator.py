from __future__ import annotations

import asyncio
import contextlib
import json
import uuid
from typing import List, Optional

from .llm_service import LLMService
from .models import SessionState, SessionStatus, Step, StepOutcome, StepType
from .state_store import StateStore
from .thinking_validator import ThinkingValidator
from .tools import ToolExecutionError, ToolRegistry


class ReasoningOrchestrator:
    """
    High-level orchestrator for a multi-step AI reasoning workflow.

    It manages:
    - Planning: getting a step plan from the LLMService.
    - Execution: running tools in sequence, with basic retry/pivot logic.
    - Thinking: streaming internal-monologue style updates in parallel.
    - Recovery: resuming / surfacing state from Redis for reconnecting clients.
    """

    def __init__(self, state_store: StateStore, llm: LLMService, tools: ToolRegistry):
        self.state_store = state_store
        self.llm = llm
        self.tools = tools
        self.validator = ThinkingValidator()

    async def start_session(self, query: str) -> SessionState:
        session_id = str(uuid.uuid4())
        state = await self.state_store.create_session(session_id, query)
        # Fire-and-forget the orchestration; the HTTP endpoint just returns
        # the session id immediately.
        asyncio.create_task(self._run_full_session(state.session_id))
        return state

    async def _run_full_session(self, session_id: str) -> None:
        state = await self.state_store.get_session(session_id)
        if not state:
            return

        # Schedule thinking loop in parallel to planning/execution.
        thinking_task = asyncio.create_task(self._thinking_loop(session_id))

        try:
            await self._plan(state)
            await self._execute(state)
            if state.status != SessionStatus.FAILED:
                state.status = SessionStatus.COMPLETED
            await self.state_store.save_session(state)
            await self.state_store.publish_status(session_id, state)
        except Exception as exc:
            state.status = SessionStatus.FAILED
            state.error = f"Unexpected orchestration error: {exc}"
            await self.state_store.save_session(state)
            await self.state_store.publish_status(session_id, state)
        finally:
            # Let thinking loop exit cleanly by flipping status to non-running.
            final_state = await self.state_store.get_session(session_id)
            if final_state and final_state.status in {
                SessionStatus.PLANNING,
                SessionStatus.EXECUTING,
                SessionStatus.RECOVERING,
            }:
                final_state.status = SessionStatus.COMPLETED
                await self.state_store.save_session(final_state)
                await self.state_store.publish_status(session_id, final_state)
            # Cancel the thinking loop if still running.
            if not thinking_task.done():
                thinking_task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await thinking_task

    async def _plan(self, state: SessionState) -> None:
        state.status = SessionStatus.PLANNING
        await self.state_store.save_session(state)
        await self.state_store.publish_status(state.session_id, state)

        steps = await self.llm.generate_plan(state.query)
        state.steps = steps
        state.current_step_index = 0

        state.status = SessionStatus.EXECUTING
        await self.state_store.save_session(state)
        await self.state_store.publish_status(state.session_id, state)

    async def _execute(self, state: SessionState) -> None:
        """
        Execute planned steps with simple adaptive error handling:

        - On FetchData source_unavailable -> pivot to FetchBackupData.
        - On timeout -> retry once before failing.
        """
        tool_context: dict = {}

        for idx, step in enumerate(state.steps):
            state.current_step_index = idx
            step.outcome = StepOutcome.RUNNING
            await self.state_store.save_session(state)
            await self.state_store.publish_status(state.session_id, state)

            try:
                if step.type == StepType.FETCH_DATA:
                    result = await self._run_with_retry(
                        tool_name="FetchData",
                        params={},
                        on_pivot=lambda err: self._pivot_to_backup(state, idx, err),
                    )
                    tool_context["rows"] = result["rows"]
                elif step.type == StepType.CALCULATE_RISK:
                    rows = tool_context.get("rows", [])
                    result = await self.tools.run_tool("CalculateRisk", {"rows": rows})
                    tool_context["scored_customers"] = result["scored_customers"]
                elif step.type == StepType.FORMAT_RESPONSE:
                    scored = tool_context.get("scored_customers", [])
                    result = await self.tools.run_tool("FormatResponse", {"scored_customers": scored})
                    state.final_answer = result.get("answer")
                elif step.type == StepType.FETCH_BACKUP_DATA:
                    result = await self.tools.run_tool("FetchBackupData", {})
                    tool_context["rows"] = result["rows"]
                else:
                    raise RuntimeError(f"Unsupported step type: {step.type}")

                step.outcome = StepOutcome.SUCCESS
                step.result = result

            except ToolExecutionError as tool_err:
                step.outcome = StepOutcome.FAILED
                step.error = f"{tool_err.kind}: {tool_err}"
                state.status = SessionStatus.FAILED
                state.error = f"Tool failure at step {step.id}: {tool_err}"
                await self.state_store.save_session(state)
                await self.state_store.publish_status(state.session_id, state)
                return
            except Exception as exc:
                step.outcome = StepOutcome.FAILED
                step.error = str(exc)
                state.status = SessionStatus.FAILED
                state.error = f"Unexpected failure at step {step.id}: {exc}"
                await self.state_store.save_session(state)
                await self.state_store.publish_status(state.session_id, state)
                return

            await self.state_store.save_session(state)
            await self.state_store.publish_status(state.session_id, state)

    async def _run_with_retry(self, tool_name: str, params: dict, on_pivot):
        """
        Run a tool with a single retry for timeouts and a pivot strategy for
        specific business failures.
        """
        try:
            return await self.tools.run_tool(tool_name, params)
        except ToolExecutionError as err:
            if err.kind == "timeout":
                # Single retry for transient timeouts.
                return await self.tools.run_tool(tool_name, params)
            if err.kind == "source_unavailable":
                # Invoke pivot strategy, e.g. add a backup data step.
                return await on_pivot(err)
            raise

    async def _pivot_to_backup(self, state: SessionState, step_index: int, err: ToolExecutionError):
        """
        Pivot strategy when the primary data source is unavailable:
        - Insert a FetchBackupData step immediately after the failing FetchData.
        - Execute it to populate the tool context.
        """
        backup_step = Step(
            id=f"{state.steps[step_index].id}-backup",
            type=StepType.FETCH_BACKUP_DATA,
            description="Fetch data from backup analytical store.",
        )
        state.steps.insert(step_index + 1, backup_step)
        await self.state_store.save_session(state)

        result = await self.tools.run_tool("FetchBackupData", {})
        backup_step.outcome = StepOutcome.SUCCESS
        backup_step.result = result
        await self.state_store.save_session(state)
        return result

    async def _thinking_loop(self, session_id: str) -> None:
        """
        Continuously generates and streams thinking messages for a session,
        running independently from planning/execution logic.
        """
        try:
            while True:
                state = await self.state_store.get_session(session_id)
                if not state:
                    return
                if state.status in {SessionStatus.COMPLETED, SessionStatus.FAILED}:
                    return

                prompt = json.dumps(
                    {
                        "query": state.query,
                        "status": state.status,
                        "current_step_index": state.current_step_index,
                        "total_steps": len(state.steps),
                    }
                )
                raw_thought = await self.llm.generate_thought(prompt)
                sanitised = self.validator.validate_and_sanitise(raw_thought)
                if sanitised:
                    await self.state_store.append_thinking(session_id, sanitised)

                await asyncio.sleep(2.0)
        except asyncio.CancelledError:
            # Expected when orchestration completes.
            return

