import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI

import config
from database import init_db
from scheduler_engine import get_scheduler, load_tasks_on_startup
from resource_monitor import start_resource_monitor, stop_resource_monitor

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI):
    await init_db()
    logger.info("Database initialized")

    scheduler = get_scheduler()
    scheduler.start()
    logger.info("Scheduler started")

    await load_tasks_on_startup()

    await start_resource_monitor()

    yield

    await stop_resource_monitor()
    scheduler.shutdown(wait=False)
    logger.info("Scheduler shut down")


app = FastAPI(
    title="Distributed Task Scheduler",
    description="自研分布式定时任务调度服务",
    version="2.0.0",
    lifespan=lifespan,
)

from api import router
app.include_router(router)


@app.get("/health")
async def health_check():
    return {"status": "ok"}


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(
        "main:app",
        host=config.API_HOST,
        port=config.API_PORT,
        reload=False,
    )
