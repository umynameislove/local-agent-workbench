from __future__ import annotations

import httpx

from local_agent_workbench.local_access import ACTION_HEADER


class WorkbenchClient(httpx.AsyncClient):
    """Use the same session bootstrap as the browser for authorized API tests."""

    async def __aenter__(self):
        await super().__aenter__()
        await self.get("/api/session")
        self.headers[ACTION_HEADER] = "1"
        return self
