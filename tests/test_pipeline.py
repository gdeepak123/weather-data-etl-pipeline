from src.pipeline import generate_synthetic_raw, transform, fahrenheit_to_celsius
import pandas as pd

def test_fahrenheit_to_celsius():
    s = pd.Series([32.0, 212.0])
    out = fahrenheit_to_celsius(s)
    assert round(out[0], 1) == 0.0
    assert round(out[1], 1) == 100.0

def test_transform_rejects_bad_rows():
    raw = generate_synthetic_raw(n_stations=2, n_days=5)
    clean, errors = transform(raw)
    assert len(errors) >= 1
    assert len(clean) > 0

def test_transform_schema():
    raw = generate_synthetic_raw(n_stations=1, n_days=3)
    clean, _ = transform(raw)
    for col in ["station_id", "obs_date", "tmax_c", "tmin_c", "precip_mm", "solar_rad_mj_m2", "rh_pct"]:
        assert col in clean.columns
