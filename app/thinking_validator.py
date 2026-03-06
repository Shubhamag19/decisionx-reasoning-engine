from __future__ import annotations

import re
from typing import Iterable


class ThinkingValidator:
    """
    Applies enterprise guardrails to internal thinking messages.

    - Redacts raw SQL fragments.
    - Avoids hallucinated table names that are not part of the allowed schema.
    """

    # Very small mocked schema; in a real system this would be loaded
    # from a catalog or metadata store.
    ALLOWED_TABLES = {"payments", "customers", "transactions"}

    RAW_SQL_PATTERN = re.compile(
        r"\b(SELECT|INSERT|UPDATE|DELETE|FROM|WHERE|JOIN)\b", re.IGNORECASE
    )

    TABLE_NAME_PATTERN = re.compile(r"\b([a-zA-Z_][a-zA-Z0-9_]*)\b")

    def __init__(self, allowed_tables: Iterable[str] | None = None) -> None:
        if allowed_tables is not None:
            self.ALLOWED_TABLES = set(allowed_tables)

    def validate_and_sanitise(self, message: str) -> str | None:
        """
        Returns a sanitised message, or None if it should not be sent.

        Strategy:
        - If we detect raw SQL keywords, we redact that fragment.
        - If we detect tokens that look like table names and are not in the
          allowed schema, we replace them with a generic placeholder.
        """
        if not message:
            return None

        # Redact potential raw SQL snippets.
        if self.RAW_SQL_PATTERN.search(message):
            message = self.RAW_SQL_PATTERN.sub("[REDACTED_SQL]", message)

        def replace_token(match: re.Match[str]) -> str:
            token = match.group(1)
            lower = token.lower()
            if lower in self.ALLOWED_TABLES:
                return token
            # Leave obviously non-table words alone by whitelisting a few
            # common English connectors.
            if lower in {"and", "or", "the", "to", "of", "in", "for", "on"}:
                return token
            # Otherwise, only treat tokens that clearly look like technical
            # identifiers (contain underscores or digits) as table-like and
            # replace them with a neutral description. This keeps natural
            # language largely intact while still guarding schema names.
            if re.match(r"^[a-zA-Z_]+[0-9_][a-zA-Z0-9_]*$", token):
                return "a permitted dataset"
            return token

        message = self.TABLE_NAME_PATTERN.sub(replace_token, message)

        return message.strip() or None

