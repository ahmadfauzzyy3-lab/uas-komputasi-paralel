# Skema Pydantic untuk validasi request dan response
from datetime import datetime

from pydantic import BaseModel, Field


class ResourceCreate(BaseModel):
    tipe_rumah: str = Field(..., min_length=1, max_length=100, examples=["Naila Residence Tipe 50+"])
    lokasi_blok: str = Field(..., min_length=1, max_length=30, examples=["Blok A1"])
    harga: int = Field(..., gt=0, le=100_000_000_000, examples=[350_000_000])
    deskripsi: str = Field(..., min_length=1, max_length=500, examples=["2 Kamar Tidur, 1 Kamar Mandi"])
    stok: int = Field(..., ge=0, le=100_000, examples=[5])


class ResourceResponse(ResourceCreate):
    id: int


class TransactionCreate(BaseModel):
    house_id: int = Field(..., ge=1, le=2_147_483_647, examples=[1])
    jumlah_unit: int = Field(..., gt=0, le=100_000, examples=[1])


class TransactionResponse(BaseModel):
    id: int
    house_id: int
    jumlah_unit: int
    status: str
    created_at: datetime
    updated_at: datetime
