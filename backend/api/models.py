# Skema Pydantic untuk validasi request dan response
from pydantic import BaseModel, Field


class ResourceCreate(BaseModel):
    tipe_rumah: str = Field(..., min_length=1, max_length=100, examples=["Naila Residence Tipe 50+"])
    lokasi_blok: str = Field(..., min_length=1, max_length=30, examples=["Blok A1"])
    harga: int = Field(..., gt=0, le=100_000_000_000, examples=[350_000_000])
    deskripsi: str = Field(..., min_length=1, max_length=500, examples=["2 Kamar Tidur, 1 Kamar Mandi"])
    stok: int = Field(..., ge=0, le=100_000, examples=[5])


class ResourceResponse(ResourceCreate):
    id: int
