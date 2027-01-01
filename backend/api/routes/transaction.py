# Endpoint booking. API hanya mencatat dan mengantrekan, stok dikurangi oleh worker
from typing import Literal

from fastapi import APIRouter, Depends, HTTPException, Path, Query, Request

import broker
import cache
import database
from models import TransactionCreate, TransactionResponse

router = APIRouter(prefix="/transactions", tags=["Transaksi Booking"])


async def batasi_request(request: Request) -> None:
    # Rate limiter per alamat IP
    tunggu = await cache.rate_limit(request.client.host)
    if tunggu:
        raise HTTPException(
            429, "Terlalu banyak request, coba lagi nanti", headers={"Retry-After": str(tunggu)}
        )


@router.post(
    "",
    response_model=TransactionResponse,
    status_code=202,
    dependencies=[Depends(batasi_request)],
)
async def create_transaction(data: TransactionCreate):
    async with database.pool.acquire() as conn:
        stok = await conn.fetchval("SELECT stok FROM resources WHERE id = $1", data.house_id)
        if stok is None:
            raise HTTPException(404, "Unit perumahan tidak ditemukan")
        if stok < data.jumlah_unit:
            raise HTTPException(409, "Stok unit perumahan habis atau tidak mencukupi")
        # Disimpan dulu (status pending) supaya worker bisa menemukan datanya
        row = await conn.fetchrow(
            "INSERT INTO transactions (house_id, jumlah_unit) VALUES ($1, $2) RETURNING *",
            data.house_id, data.jumlah_unit,
        )
    try:
        await broker.publish_transaction(row["id"])
    except broker.BrokerUnavailable:
        # Gagal masuk antrean: hapus supaya tidak ada "pending" yang tidak akan diproses
        async with database.pool.acquire() as conn:
            await conn.execute(
                "DELETE FROM transactions WHERE id = $1 AND status = 'pending'", row["id"]
            )
        raise HTTPException(503, "Antrean pesan tidak tersedia, transaksi dibatalkan")
    return dict(row)


@router.get("", response_model=list[TransactionResponse])
async def list_transactions(
    status: Literal["pending", "processing", "completed", "failed"] | None = None,
    skip: int = Query(0, ge=0, le=1_000_000),
    limit: int = Query(20, ge=1, le=100),
):
    async with database.pool.acquire() as conn:
        rows = await conn.fetch(
            """SELECT * FROM transactions
               WHERE $1::text IS NULL OR status = $1
               ORDER BY id DESC OFFSET $2 LIMIT $3""",
            status, skip, limit,
        )
    return [dict(row) for row in rows]


@router.get("/{id}", response_model=TransactionResponse)
async def get_transaction(id: int = Path(..., ge=1, le=2_147_483_647)):
    async with database.pool.acquire() as conn:
        row = await conn.fetchrow("SELECT * FROM transactions WHERE id = $1", id)
    if not row:
        raise HTTPException(404, "Transaksi tidak ditemukan")
    return dict(row)
