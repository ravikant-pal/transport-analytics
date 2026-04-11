import json
import os
import snowflake.connector
from dotenv import load_dotenv
from datetime import datetime

load_dotenv()

def get_snowflake_conn():
    return snowflake.connector.connect(
        account=os.getenv("SNOWFLAKE_ACCOUNT"),
        user=os.getenv("SNOWFLAKE_USER"),
        password=os.getenv("SNOWFLAKE_PASSWORD"),
        database=os.getenv("SNOWFLAKE_DATABASE"),
        warehouse=os.getenv("SNOWFLAKE_WAREHOUSE"),
        schema="RAW"
    )

def parse_date(date_str: str):
    """Convert RDW date format 'YYYYMMDD' to 'YYYY-MM-DD'."""
    if not date_str or len(date_str) != 8:
        return None
    try:
        return datetime.strptime(date_str, "%Y%m%d").strftime("%Y-%m-%d")
    except:
        return None

def load_rdw():
    print("Reading rdw_raw.json...")
    with open("/tmp/rdw_raw.json", "r") as f:
        records = json.load(f)
    print(f"Loaded {len(records)} records")

    # Clean and deduplicate by kenteken
    seen = set()
    cleaned = []
    for r in records:
        kenteken = r.get("kenteken", "").upper().strip()
        if not kenteken or kenteken in seen:
            continue
        seen.add(kenteken)
        cleaned.append({
            "kenteken": kenteken,
            "voertuigsoort": r.get("voertuigsoort"),
            "merk": r.get("merk"),
            "handelsbenaming": r.get("handelsbenaming"),
            "eerste_kleur": r.get("eerste_kleur"),
            "inrichting": r.get("inrichting"),
            "aantal_deuren": int(r["aantal_deuren"]) if r.get("aantal_deuren") else None,
            "aantal_zitplaatsen": int(r["aantal_zitplaatsen"]) if r.get("aantal_zitplaatsen") else None,
            "cilinderinhoud": int(r["cilinderinhoud"]) if r.get("cilinderinhoud") else None,
            "massa_rijklaar": int(r["massa_rijklaar"]) if r.get("massa_rijklaar") else None,
            "catalogusprijs": int(r["catalogusprijs"]) if r.get("catalogusprijs") else None,
            "datum_eerste_toelating": parse_date(r.get("datum_eerste_toelating")),
            "vervaldatum_apk": parse_date(r.get("vervaldatum_apk")),
            "taxi_indicator": r.get("taxi_indicator"),
            "wam_verzekerd": r.get("wam_verzekerd"),
            "export_indicator": r.get("export_indicator")
        })

    print(f"Cleaned to {len(cleaned)} unique vehicles")

    conn = get_snowflake_conn()
    cursor = conn.cursor()

    # Clear old data first
    cursor.execute("TRUNCATE TABLE rdw_vehicles")

    # Insert in batches of 500
    batch_size = 500
    total_inserted = 0
    for i in range(0, len(cleaned), batch_size):
        batch = cleaned[i:i+batch_size]
        cursor.executemany("""
            INSERT INTO rdw_vehicles (
                kenteken, voertuigsoort, merk, handelsbenaming,
                eerste_kleur, inrichting, aantal_deuren, aantal_zitplaatsen,
                cilinderinhoud, massa_rijklaar, catalogusprijs,
                datum_eerste_toelating, vervaldatum_apk,
                taxi_indicator, wam_verzekerd, export_indicator
            ) VALUES (
                %(kenteken)s, %(voertuigsoort)s, %(merk)s, %(handelsbenaming)s,
                %(eerste_kleur)s, %(inrichting)s, %(aantal_deuren)s, %(aantal_zitplaatsen)s,
                %(cilinderinhoud)s, %(massa_rijklaar)s, %(catalogusprijs)s,
                %(datum_eerste_toelating)s, %(vervaldatum_apk)s,
                %(taxi_indicator)s, %(wam_verzekerd)s, %(export_indicator)s
            )
        """, batch)
        total_inserted += len(batch)
        print(f"Inserted {total_inserted}/{len(cleaned)} rows...")

    conn.commit()
    conn.close()
    print(f"Done! {total_inserted} vehicles loaded into Snowflake.")

if __name__ == "__main__":
    load_rdw()