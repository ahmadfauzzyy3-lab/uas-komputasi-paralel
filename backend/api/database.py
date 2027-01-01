# Koneksi PostgreSQL secara asinkron memakai asyncpg dan connection pool
import os

import asyncpg

# Minimal 2 koneksi selalu siap, maksimal 10 per proses Uvicorn.
# Dengan 4 worker berarti paling banyak 40 koneksi (batas default PostgreSQL 100).
POOL_MIN = int(os.getenv("DB_POOL_MIN", "2"))
POOL_MAX = int(os.getenv("DB_POOL_MAX", "10"))

pool: asyncpg.Pool | None = None


async def connect_db() -> asyncpg.Pool:
    # Data login diambil dari environment (.env), tidak ditulis di kode
    global pool
    pool = await asyncpg.create_pool(
        host=os.getenv("POSTGRES_HOST", "postgres"),
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
        database=os.environ["POSTGRES_DB"],
        min_size=POOL_MIN,
        max_size=POOL_MAX,
    )
    return pool


async def close_db() -> None:
    if pool:
        await pool.close()


async def init_db() -> None:
    async with pool.acquire() as conn:
        async with conn.transaction():
            # Advisory lock supaya 4 worker tidak membuat tabel secara bersamaan
            await conn.execute("SELECT pg_advisory_xact_lock(1001)")
            await conn.execute("""
                CREATE TABLE IF NOT EXISTS resources (
                    id SERIAL PRIMARY KEY,
                    tipe_rumah TEXT NOT NULL,
                    lokasi_blok TEXT NOT NULL,
                    harga BIGINT NOT NULL CHECK (harga > 0),
                    deskripsi TEXT NOT NULL,
                    stok INTEGER NOT NULL CHECK (stok >= 0)
                )
            """)
            # Booking ikut terhapus kalau unitnya dihapus permanen
            await conn.execute("""
                CREATE TABLE IF NOT EXISTS transactions (
                    id SERIAL PRIMARY KEY,
                    house_id INTEGER NOT NULL
                        REFERENCES resources (id) ON DELETE CASCADE,
                    jumlah_unit INTEGER NOT NULL CHECK (jumlah_unit > 0),
                    status TEXT NOT NULL DEFAULT 'pending'
                        CHECK (status IN ('pending', 'processing', 'completed', 'failed')),
                    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
                    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
                )
            """)
            # Indeks untuk kolom yang sering difilter
            await conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_transactions_status ON transactions (status)"
            )
