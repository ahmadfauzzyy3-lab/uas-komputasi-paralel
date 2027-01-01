# Laporan agregat booking
from fastapi import APIRouter

import database

router = APIRouter(prefix="/reports", tags=["Laporan"])


@router.get("/ringkasan")
async def ringkasan():
    async with database.pool.acquire() as conn:
        rows = await conn.fetch(
            """SELECT status, count(*) AS jumlah, sum(jumlah_unit) AS unit
               FROM transactions GROUP BY status"""
        )
        sisa_stok = await conn.fetchval("SELECT coalesce(sum(stok), 0) FROM resources")
    per_status = {s: 0 for s in ("pending", "processing", "completed", "failed")}
    per_status.update({r["status"]: r["jumlah"] for r in rows})
    return {
        "total_transaksi": sum(per_status.values()),
        "per_status": per_status,
        "unit_terjual": next((r["unit"] for r in rows if r["status"] == "completed"), 0),
        "sisa_stok": sisa_stok,
    }
