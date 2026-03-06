from __future__ import annotations

import asyncio
import random
from typing import Any, Dict


class ToolExecutionError(Exception):
    def __init__(self, message: str, kind: str = "generic"):
        super().__init__(message)
        self.kind = kind


class ToolRegistry:
    """
    Mock registry of tools used by the orchestrator.

    Tools are intentionally simplistic and just simulate latency and
    occasional random failures so the orchestration logic can reason
    about retries and pivots.
    """

    async def run_tool(self, name: str, params: Dict[str, Any]) -> Dict[str, Any]:
        # Simulate network or compute latency
        await asyncio.sleep(random.uniform(0.8, 2.5))

        # Inject some controlled failures to exercise error handling
        failure_roll = random.random()
        if failure_roll < 0.1:
            raise ToolExecutionError("Transient timeout from downstream system", kind="timeout")
        if 0.1 <= failure_roll < 0.18 and name == "FetchData":
            raise ToolExecutionError("Primary data source is unavailable", kind="source_unavailable")

        # Success paths with mocked results
        if name == "FetchData":
            rows = []
            for i in range(1, 51):
                rows.append(
                    {
                        "customer_id": f"C{i:03d}",
                        "late_payments": random.randint(0, 6),
                        "chargebacks": random.randint(0, 3),
                    }
                )
            return {"rows": rows, "source": "primary"}

        if name == "FetchBackupData":
            await asyncio.sleep(random.uniform(0.6, 1.2))
            rows = []
            for i in range(60, 90):
                rows.append(
                    {
                        "customer_id": f"C{i:03d}",
                        "late_payments": random.randint(0, 6),
                        "chargebacks": random.randint(0, 3),
                    }
                )
            return {"rows": rows, "source": "backup"}

        if name == "CalculateRisk":
            rows = params.get("rows", [])
            scored = []
            for row in rows:
                score = row.get("late_payments", 0) * 0.4 + row.get("chargebacks", 0) * 0.6
                scored.append({**row, "risk_score": round(score, 2)})
            scored.sort(key=lambda r: r["risk_score"], reverse=True)
            return {"scored_customers": scored}

        if name == "FormatResponse":
            scored = params.get("scored_customers", [])
            top = scored[:5]
            explanation = [
                f"Customer {r['customer_id']} with risk score {r['risk_score']}"
                for r in top
            ]
            return {
                "answer": "Top risky customers this month:\n- " + "\n- ".join(explanation)
            }

        raise ToolExecutionError(f"Unknown tool: {name}")

