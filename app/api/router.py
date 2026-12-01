from fastapi import APIRouter

from app.api import health, ingest, jobs, records

api_router = APIRouter(prefix="/v1")
api_router.include_router(ingest.router)
api_router.include_router(jobs.router)
api_router.include_router(records.router)

root_router = APIRouter()
root_router.include_router(health.router)
