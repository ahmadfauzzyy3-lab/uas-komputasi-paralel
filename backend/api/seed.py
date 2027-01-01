# Mengisi 10 data awal unit Perumahan Naila Residence
import asyncio

import database

TIPE = "Naila Residence Tipe 50+"
STANDAR = "2 Kamar Tidur, 1 Kamar Mandi"

HOUSES = [
    (TIPE, "Blok A1", 350_000_000, f"{STANDAR}, Dapur Standar", 5),
    (TIPE, "Blok A2", 350_000_000, f"{STANDAR}, Carport", 3),
    (TIPE, "Blok A3", 355_000_000, f"{STANDAR}, Taman Depan", 4),
    (f"{TIPE} Hook", "Blok B1", 380_000_000, f"{STANDAR}, Tanah Ekstra Hook", 2),
    (TIPE, "Blok B2", 350_000_000, f"{STANDAR}, Minimalis Modern", 6),
    (TIPE, "Blok B3", 350_000_000, f"{STANDAR}, Kanopi Samping", 4),
    (f"{TIPE} Premium", "Blok C1", 395_000_000, "3 Kamar Tidur, 2 Kamar Mandi, Finishing Premium", 2),
    (TIPE, "Blok C2", 350_000_000, f"{STANDAR}, Listrik 1300W", 3),
    (TIPE, "Blok C3", 350_000_000, f"{STANDAR}, Air Bersih PDAM", 5),
    (f"{TIPE} Hook", "Blok D1", 385_000_000, "3 Kamar Tidur, 2 Kamar Mandi, Posisi Hook Eksklusif", 1),
]


async def seed() -> None:
    pool = await database.connect_db()
    await database.init_db()
    async with pool.acquire() as conn:
        jumlah = await conn.fetchval("SELECT count(*) FROM resources")
        if jumlah:
            print(f"Data sudah ada ({jumlah} unit), seed dilewati.")
        else:
            await conn.executemany(
                """INSERT INTO resources (tipe_rumah, lokasi_blok, harga, deskripsi, stok)
                   VALUES ($1, $2, $3, $4, $5)""",
                HOUSES,
            )
            print(f"SUCCESS: {len(HOUSES)} data unit berhasil dimasukkan!")
    await database.close_db()


if __name__ == "__main__":
    asyncio.run(seed())
