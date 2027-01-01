# Endpoint CRUD unit perumahan. Semua query memakai await (tidak memblokir event loop)
from fastapi import APIRouter, HTTPException, Path, Query

import database
from models import ResourceCreate, ResourceResponse

router = APIRouter(prefix="/resource", tags=["Unit Perumahan"])

TIDAK_ADA = "Unit perumahan tidak ditemukan"
# Batas atas ID mengikuti tipe INTEGER di PostgreSQL
ID = Path(..., ge=1, le=2_147_483_647)


@router.get("", response_model=list[ResourceResponse])
async def list_resources(
    skip: int = Query(0, ge=0, le=1_000_000), limit: int = Query(10, ge=1, le=100)
):
    # Koneksi dipinjam dari pool, dikembalikan otomatis setelah selesai
    async with database.pool.acquire() as conn:
        rows = await conn.fetch(
            "SELECT * FROM resources ORDER BY id OFFSET $1 LIMIT $2", skip, limit
        )
    return [dict(row) for row in rows]


@router.get("/{id}", response_model=ResourceResponse)
async def get_resource(id: int = ID):
    async with database.pool.acquire() as conn:
        row = await conn.fetchrow("SELECT * FROM resources WHERE id = $1", id)
    if not row:
        raise HTTPException(404, TIDAK_ADA)
    return dict(row)


@router.post("", response_model=ResourceResponse, status_code=201)
async def create_resource(data: ResourceCreate):
    async with database.pool.acquire() as conn:
        row = await conn.fetchrow(
            """INSERT INTO resources (tipe_rumah, lokasi_blok, harga, deskripsi, stok)
               VALUES ($1, $2, $3, $4, $5) RETURNING *""",
            data.tipe_rumah, data.lokasi_blok, data.harga, data.deskripsi, data.stok,
        )
    return dict(row)


@router.put("/{id}", response_model=ResourceResponse)
async def update_resource(data: ResourceCreate, id: int = ID):
    async with database.pool.acquire() as conn:
        row = await conn.fetchrow(
            """UPDATE resources
               SET tipe_rumah = $1, lokasi_blok = $2, harga = $3, deskripsi = $4, stok = $5
               WHERE id = $6 RETURNING *""",
            data.tipe_rumah, data.lokasi_blok, data.harga, data.deskripsi, data.stok, id,
        )
    if not row:
        raise HTTPException(404, TIDAK_ADA)
    return dict(row)


@router.delete("/{id}")
async def delete_resource(id: int = ID):
    async with database.pool.acquire() as conn:
        deleted = await conn.fetchval("DELETE FROM resources WHERE id = $1 RETURNING id", id)
    if not deleted:
        raise HTTPException(404, TIDAK_ADA)
    return {"message": f"Unit perumahan dengan ID {id} berhasil dihapus permanen"}
