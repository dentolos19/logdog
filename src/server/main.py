import logging
import threading
import time
from contextlib import asynccontextmanager
from datetime import UTC, datetime

import uvicorn
from fastapi import Depends, FastAPI

from lib.database import DataError
from parsers.orchestrator import fail_interrupted_processes, register_pipelines
from routes.auth import get_current_user
from routes.auth import router as auth_router
from routes.logs import router as logs_router
from routes.stats import router as stats_router

logger = logging.getLogger(__name__)


def recover_processes(started: datetime):
    # The Worker connects the data bridge just after the container starts, so the first attempts can fail.
    for _ in range(20):
        try:
            count = fail_interrupted_processes(started)
        except DataError:
            time.sleep(3)
            continue
        if count:
            logger.warning("Failed %d interrupted processes.", count)
        return
    logger.error("Could not check for interrupted processes.")


@asynccontextmanager
async def lifespan(_: FastAPI):
    register_pipelines()
    threading.Thread(
        target=recover_processes, args=(datetime.now(UTC),), daemon=True
    ).start()
    yield


# The API is only for the app, so it does not publish its documentation.
app = FastAPI(lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None)

app.include_router(auth_router)
app.include_router(logs_router)
app.include_router(stats_router)


@app.get("/")
async def root(_: object = Depends(get_current_user)):
    return "Logdog"


if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=3001)
