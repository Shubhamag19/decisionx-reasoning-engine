from __future__ import annotations

import random
from typing import List

from .models import Step, StepType


class LLMService:
    """
    Mocked LLM service.

    In a real system this would call OpenAI/Anthropic etc. Here we just
    return deterministic plans and semi-random thoughts so that the
    orchestrator logic can be exercised.
    """

    async def generate_plan(self, query: str) -> List[Step]:
        # In a real implementation this would examine the query.
        # We keep it simple and always return the same high-level plan.
        base_id = random.randint(1000, 9999)
        return [
            Step(
                id=f"{base_id}-fetch",
                type=StepType.FETCH_DATA,
                description="Fetch raw customer and payments data for the current month.",
            ),
            Step(
                id=f"{base_id}-risk",
                type=StepType.CALCULATE_RISK,
                description="Calculate risk scores per customer based on payment behaviour.",
            ),
            Step(
                id=f"{base_id}-format",
                type=StepType.FORMAT_RESPONSE,
                description="Format the list of riskiest customers into an explanation.",
            ),
        ]

    async def generate_thought(self, prompt: str) -> str:
        # Very lightweight "reasoning style" messages.
        candidates = [
            "Deliberating analytical approach and validating feature importance for risk scoring.",
            "Mapping payment delay buckets and chargeback events to risk concepts.",
            "Cross-checking customer segments to avoid over-penalising low-activity accounts.",
            "Reconciling anomalies between transactions and customer metadata for consistency.",
            "Synthesising current intermediate results into a coherent risk narrative.",
            "Evaluating distribution of late payments across cohorts to surface outliers.",
            "Comparing behaviour of recent sign-ups versus long-tenured customers.",
            "Checking whether extreme risk scores are driven by data quality issues.",
            "Balancing precision and recall to avoid flagging too many low-risk customers.",
            "Stress-testing the risk logic against edge-case transaction patterns.",
            "Reviewing whether current thresholds align with typical portfolio behaviour.",
        ]
        # Mix in the prompt lightly so thoughts feel contextual.
        base = random.choice(candidates)
        return f"{base} (context: {prompt[:80]}...)"

