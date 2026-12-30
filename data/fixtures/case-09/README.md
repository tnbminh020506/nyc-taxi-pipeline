# case-09 — W7 Sustained High-Volume Multi-Window Stress

Fixture sinh tự động bằng `scripts/generate_stress_fixture.py` (seed `20250120`).

- **Khung thời gian**: `2025-01-20T08:00:00-05:00` → `2025-01-20T09:00:00-05:00` (4 cửa sổ 15 phút: `w0..w3`)
- **Tốc độ khuyến nghị**: `10x`
- **Quy mô**: `23936` sự kiện trong khung + 1 sentinel = **`23937`** sự kiện (`1760` trip/cửa sổ)
- **Vùng**: 20 zone (`161..180`), hot zone `161` chiếm ~30%
- **Cơ cấu trip**: ~70% solo trong cửa sổ, ~20% shared 2 khách (`1408` trip, trong đó `352` trip trả đồng thời 2 zone khác nhau), ~10% xuyên cửa sổ (`528` trip)
- **Phân bố thời gian**: rải liên tục trên từng giây `[0, 840)` mỗi cửa sổ + 2 burst 3× tại `+04:00..+04:10` và `+10:00..+10:10`

## Sinh lại Mức 2 (tải nặng hơn cho stress 1× cục bộ)

```powershell
.\.venv\Scripts\python.exe scripts/generate_stress_fixture.py `
  --out data/fixtures/case-09-l2 --windows 6 --trips-per-window 8800 --recommended-speed 1
```
