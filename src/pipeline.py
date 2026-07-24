"""
Weather Data ETL Pipeline
-------------------------
Ingests daily weather station observations (temperature, precipitation, solar
radiation, humidity), validates schema/ranges, harmonizes units, and loads a
clean, model-ready daily weather table into a PostgreSQL warehouse.

This mirrors the "weather data" input stream required by ecosystem /
biogeochemical models (e.g. daily min/max temp, precip, PAR) referenced in
Arva Intelligence's Data Engineer JD.
"""
from __future__ import annotations
import numpy as np
import pandas as pd
from dataclasses import dataclass
from datetime import date, timedelta
from typing import Optional

RAW_COLUMNS = ["station_id", "obs_date", "tmax_f", "tmin_f", "precip_in", "solar_rad_wm2", "rh_pct"]


@dataclass
class WeatherRecord:
    station_id: str
    obs_date: date
    tmax_c: float
    tmin_c: float
    precip_mm: float
    solar_rad_mj_m2: float
    rh_pct: float

    def validate(self) -> Optional[str]:
        if self.tmax_c < self.tmin_c:
            return f"tmax < tmin for {self.station_id} on {self.obs_date}"
        if not (-60 <= self.tmin_c <= 60) or not (-60 <= self.tmax_c <= 60):
            return f"temperature out of physical range for {self.station_id} on {self.obs_date}"
        if self.precip_mm < 0:
            return f"negative precipitation for {self.station_id} on {self.obs_date}"
        if not (0 <= self.rh_pct <= 100):
            return f"relative humidity out of range for {self.station_id} on {self.obs_date}"
        return None


def fahrenheit_to_celsius(f: pd.Series) -> pd.Series:
    return (f - 32) * 5.0 / 9.0


def inches_to_mm(inches: pd.Series) -> pd.Series:
    return inches * 25.4


def wm2_to_mj_m2_day(wm2: pd.Series) -> pd.Series:
    # Average W/m2 over a day -> MJ/m2/day (approx, assumes daily mean irradiance)
    return wm2 * 86400 / 1_000_000


def generate_synthetic_raw(n_stations: int = 5, n_days: int = 90, seed: int = 7) -> pd.DataFrame:
    rng = np.random.default_rng(seed)
    rows = []
    start = date(2025, 1, 1)
    for s in range(n_stations):
        station_id = f"STN-{s:03d}"
        base_temp = rng.uniform(45, 75)
        for day in range(n_days):
            obs_date = start + timedelta(days=day)
            tmin = base_temp - rng.uniform(5, 15)
            tmax = tmin + rng.uniform(10, 25)
            rows.append({
                "station_id": station_id,
                "obs_date": obs_date,
                "tmax_f": round(tmax, 1),
                "tmin_f": round(tmin, 1),
                "precip_in": round(max(0, rng.normal(0.05, 0.15)), 3),
                "solar_rad_wm2": round(rng.uniform(80, 260), 1),
                "rh_pct": round(rng.uniform(30, 95), 1),
            })
    # inject a couple of bad rows to prove validation works
    rows.append({"station_id": "STN-000", "obs_date": start, "tmax_f": 40, "tmin_f": 90,
                  "precip_in": 0.1, "solar_rad_wm2": 150, "rh_pct": 50})
    return pd.DataFrame(rows, columns=RAW_COLUMNS)


def transform(raw: pd.DataFrame) -> tuple[pd.DataFrame, list[str]]:
    df = raw.copy()
    df["tmax_c"] = fahrenheit_to_celsius(df["tmax_f"])
    df["tmin_c"] = fahrenheit_to_celsius(df["tmin_f"])
    df["precip_mm"] = inches_to_mm(df["precip_in"])
    df["solar_rad_mj_m2"] = wm2_to_mj_m2_day(df["solar_rad_wm2"])
    df = df.rename(columns={"rh_pct": "rh_pct"})

    errors = []
    clean_rows = []
    for _, r in df.iterrows():
        rec = WeatherRecord(
            station_id=r["station_id"], obs_date=r["obs_date"],
            tmax_c=r["tmax_c"], tmin_c=r["tmin_c"], precip_mm=r["precip_mm"],
            solar_rad_mj_m2=r["solar_rad_mj_m2"], rh_pct=r["rh_pct"],
        )
        err = rec.validate()
        if err:
            errors.append(err)
            continue
        clean_rows.append(rec.__dict__)

    clean_df = pd.DataFrame(clean_rows)
    return clean_df, errors


def load_to_postgres(df: pd.DataFrame, conn_str: str, table: str = "weather_daily") -> None:
    """Load clean weather data into PostgreSQL. Requires a running Postgres instance."""
    from sqlalchemy import create_engine
    engine = create_engine(conn_str)
    df.to_sql(table, engine, if_exists="append", index=False)


def run_pipeline(load: bool = False, conn_str: str = "postgresql://user:pass@localhost:5432/arva") -> pd.DataFrame:
    raw = generate_synthetic_raw()
    clean, errors = transform(raw)
    print(f"Ingested {len(raw)} raw records, {len(clean)} passed validation, {len(errors)} rejected.")
    for e in errors:
        print(f"  REJECTED: {e}")
    if load:
        load_to_postgres(clean, conn_str)
        print(f"Loaded {len(clean)} rows into weather_daily.")
    return clean


if __name__ == "__main__":
    run_pipeline(load=False)
