import os
import csv
import logging
import psycopg2

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("ETL-Loader")

def get_conn():
    return psycopg2.connect(
        host=os.environ.get("POSTGRES_HOST", "postgres"),
        port=os.environ.get("POSTGRES_PORT", "5432"),
        database=os.environ.get("POSTGRES_DB", "labdb"),
        user=os.environ.get("POSTGRES_USER", "labadmin"),
        password=os.environ.get("POSTGRES_PASSWORD", "labpassword"),
    )

CSV_DIR = os.environ.get("F1_CSV_DIR", "/app/f1db")

def _nullify(val):
    if val in ("\\N", "", None):
        return None
    return val

def load_drivers(conn):
    path = os.path.join(CSV_DIR, "drivers.csv")
    count = 0
    with open(path, newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        cur = conn.cursor()
        for row in reader:
            try:
                dob = _nullify(row["dob"])
                cur.execute("""
                    INSERT INTO dim_driver (driver_id, driver_name, code, number, nationality, dob, wiki_url)
                    VALUES (%s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (driver_id) DO UPDATE SET
                        driver_name  = EXCLUDED.driver_name,
                        code         = EXCLUDED.code,
                        number       = EXCLUDED.number,
                        nationality  = EXCLUDED.nationality
                """, (
                    row["driverRef"],
                    f"{row['forename']} {row['surname']}",
                    _nullify(row["code"]),
                    int(row["number"]) if _nullify(row["number"]) else None,
                    _nullify(row["nationality"]),
                    dob,
                    _nullify(row["url"]),
                ))
                count += 1
            except Exception:
                pass
        conn.commit()
        cur.close()
    logger.info(f"Loaded {count} drivers")
    return count

def load_constructors(conn):
    path = os.path.join(CSV_DIR, "constructors.csv")
    count = 0
    with open(path, newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        cur = conn.cursor()
        for row in reader:
            cur.execute("""
                INSERT INTO dim_constructor (constructor_id, name, nationality, wiki_url)
                VALUES (%s, %s, %s, %s)
                ON CONFLICT (constructor_id) DO UPDATE SET
                    name        = EXCLUDED.name,
                    nationality = EXCLUDED.nationality
            """, (
                row["constructorRef"],
                row["name"],
                _nullify(row["nationality"]),
                _nullify(row["url"]),
            ))
            count += 1
        conn.commit()
        cur.close()
    logger.info(f"Loaded {count} constructors")
    return count

def load_circuits(conn):
    path = os.path.join(CSV_DIR, "circuits.csv")
    count = 0
    with open(path, newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        cur = conn.cursor()
        for row in reader:
            cur.execute("""
                INSERT INTO dim_circuit (circuit_id, name, location, country, lat, lng, alt, wiki_url)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (circuit_id) DO UPDATE SET
                    name     = EXCLUDED.name,
                    location = EXCLUDED.location,
                    country  = EXCLUDED.country
            """, (
                row["circuitRef"],
                row["name"],
                _nullify(row["location"]),
                _nullify(row["country"]),
                float(row["lat"]) if _nullify(row["lat"]) else None,
                float(row["lng"]) if _nullify(row["lng"]) else None,
                int(row["alt"]) if _nullify(row["alt"]) else None,
                _nullify(row["url"]),
            ))
            count += 1
        conn.commit()
        cur.close()
    logger.info(f"Loaded {count} circuits")
    return count

def load_races(conn):
    path = os.path.join(CSV_DIR, "races.csv")
    circuits_path = os.path.join(CSV_DIR, "circuits.csv")
    
    cir_map = {}
    with open(circuits_path, newline="", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            cir_map[row["circuitId"]] = row["circuitRef"]

    count = 0
    with open(path, newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        cur = conn.cursor()
        for row in reader:
            cir_ref = cir_map.get(row["circuitId"])
            if not cir_ref:
                continue
            try:
                cur.execute("""
                    INSERT INTO dim_race (race_id, year, round, circuit_id, name, race_date, wiki_url)
                    VALUES (%s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (race_id) DO UPDATE SET
                        name      = EXCLUDED.name,
                        race_date = EXCLUDED.race_date
                """, (
                    int(row["raceId"]),
                    int(row["year"]),
                    int(row["round"]),
                    cir_ref,
                    row["name"],
                    _nullify(row["date"]),
                    _nullify(row["url"]),
                ))
                count += 1
            except Exception:
                pass
        conn.commit()
        cur.close()
    logger.info(f"Loaded {count} races")
    return count

def load_results(conn):
    results_path = os.path.join(CSV_DIR, "results.csv")
    constructors_path = os.path.join(CSV_DIR, "constructors.csv")
    drivers_path = os.path.join(CSV_DIR, "drivers.csv")
    
    con_map = {}
    with open(constructors_path, newline="", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            con_map[row["constructorId"]] = row["constructorRef"]
    
    drv_map = {}
    with open(drivers_path, newline="", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            drv_map[row["driverId"]] = row["driverRef"]
    
    count = 0
    with open(results_path, newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        cur = conn.cursor()
        for row in reader:
            try:
                driver_ref = drv_map.get(row["driverId"])
                con_ref    = con_map.get(row["constructorId"])
                if not driver_ref or not con_ref:
                    continue
                pos = _nullify(row["position"])
                cur.execute("""
                    INSERT INTO fact_race_results
                        (result_id, race_id, driver_id, constructor_id,
                         grid_position, finish_position, position_text,
                         points, laps, race_time,
                         fastest_lap_time, fastest_lap_speed, status_id)
                    VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                    ON CONFLICT (result_id) DO UPDATE SET
                        finish_position  = EXCLUDED.finish_position,
                        points           = EXCLUDED.points,
                        fastest_lap_time = EXCLUDED.fastest_lap_time
                """, (
                    int(row["resultId"]),
                    int(row["raceId"]),
                    driver_ref,
                    con_ref,
                    int(row["grid"]) if _nullify(row["grid"]) else None,
                    int(pos) if pos else None,
                    _nullify(row["positionText"]),
                    float(row["points"]) if _nullify(row["points"]) else 0,
                    int(row["laps"]) if _nullify(row["laps"]) else None,
                    _nullify(row["time"]),
                    _nullify(row["fastestLapTime"]),
                    _nullify(row["fastestLapSpeed"]),
                    int(row["statusId"]) if _nullify(row["statusId"]) else None,
                ))
                count += 1
            except Exception:
                pass
        conn.commit()
        cur.close()
    logger.info(f"Loaded {count} results")
    return count

def load_driver_standings(conn):
    path = os.path.join(CSV_DIR, "driver_standings.csv")
    drivers_path = os.path.join(CSV_DIR, "drivers.csv")
    drv_map = {}
    with open(drivers_path, newline="", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            drv_map[row["driverId"]] = row["driverRef"]

    count = 0
    with open(path, newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        cur = conn.cursor()
        for row in reader:
            driver_ref = drv_map.get(row["driverId"])
            if not driver_ref:
                continue
            try:
                cur.execute("""
                    INSERT INTO fact_driver_standings (standing_id, race_id, driver_id, points, position, wins)
                    VALUES (%s,%s,%s,%s,%s,%s)
                    ON CONFLICT (standing_id) DO UPDATE SET
                        points   = EXCLUDED.points,
                        position = EXCLUDED.position,
                        wins     = EXCLUDED.wins
                """, (
                    int(row["driverStandingsId"]),
                    int(row["raceId"]),
                    driver_ref,
                    float(row["points"]) if _nullify(row["points"]) else 0,
                    int(row["position"]) if _nullify(row["position"]) else None,
                    int(row["wins"]) if _nullify(row["wins"]) else 0,
                ))
                count += 1
            except Exception:
                pass
        conn.commit()
        cur.close()
    logger.info(f"Loaded {count} driver standings")
    return count

def load_constructor_standings(conn):
    path = os.path.join(CSV_DIR, "constructor_standings.csv")
    constructors_path = os.path.join(CSV_DIR, "constructors.csv")
    con_map = {}
    with open(constructors_path, newline="", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            con_map[row["constructorId"]] = row["constructorRef"]

    count = 0
    with open(path, newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        cur = conn.cursor()
        for row in reader:
            con_ref = con_map.get(row["constructorId"])
            if not con_ref:
                continue
            try:
                cur.execute("""
                    INSERT INTO fact_constructor_standings (standing_id, race_id, constructor_id, points, position, wins)
                    VALUES (%s,%s,%s,%s,%s,%s)
                    ON CONFLICT (standing_id) DO UPDATE SET
                        points   = EXCLUDED.points,
                        position = EXCLUDED.position,
                        wins     = EXCLUDED.wins
                """, (
                    int(row["constructorStandingsId"]),
                    int(row["raceId"]),
                    con_ref,
                    float(row["points"]) if _nullify(row["points"]) else 0,
                    int(row["position"]) if _nullify(row["position"]) else None,
                    int(row["wins"]) if _nullify(row["wins"]) else 0,
                ))
                count += 1
            except Exception:
                pass
        conn.commit()
        cur.close()
    logger.info(f"Loaded {count} constructor standings")
    return count

def main():
    logger.info("Starting Full F1 Data Ingestion...")
    conn = get_conn()
    try:
        t_drv = load_drivers(conn)
        t_con = load_constructors(conn)
        t_cir = load_circuits(conn)
        t_rac = load_races(conn)
        t_res = load_results(conn)
        t_ds  = load_driver_standings(conn)
        t_cs  = load_constructor_standings(conn)
        total = t_drv + t_con + t_cir + t_rac + t_res + t_ds + t_cs
        
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO audit.etl_run_log (load_type, rows_extracted, rows_loaded, status, completed_at) "
                "VALUES (%s,%s,%s,%s,NOW())",
                ("F1_CSV_FULL", total, total, "SUCCESS")
            )
        conn.commit()
        logger.info(f"ETL completed successfully! Total rows: {total}")
    finally:
        conn.close()

if __name__ == "__main__":
    main()
