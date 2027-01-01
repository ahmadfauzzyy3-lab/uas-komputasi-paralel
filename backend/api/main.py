# Layanan API Booking Unit Perumahan Naila Residence
import logging
from contextlib import asynccontextmanager

import asyncpg
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

import database
from broker import close_broker
from routes.report import router as report_router
from routes.resource import router as resource_router
from routes.transaction import router as transaction_router

log = logging.getLogger("uvicorn.error")


@asynccontextmanager
async def lifespan(app: FastAPI):
    # Pool dibuat sekali saat aplikasi start, ditutup saat berhenti
    await database.connect_db()
    await database.init_db()
    yield
    await close_broker()
    await database.close_db()


app = FastAPI(title="API Naila Residence - UAS KPT", version="2.0.0", lifespan=lifespan)
app.include_router(resource_router)
app.include_router(transaction_router)
app.include_router(report_router)


# Database mati atau tidak bisa dihubungi -> 503, bukan 500
@app.exception_handler(OSError)
@app.exception_handler(asyncpg.PostgresConnectionError)
@app.exception_handler(asyncpg.CannotConnectNowError)
@app.exception_handler(asyncpg.AdminShutdownError)
@app.exception_handler(asyncpg.InterfaceError)
async def database_tidak_tersedia(request: Request, exc: Exception):
    log.error("Database tidak tersedia: %s", exc)
    return JSONResponse(status_code=503, content={"detail": "Layanan database tidak tersedia"})


@app.get("/health")
async def health():
    return {"status": "ok"}
