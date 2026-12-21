"""
Kaelo Telecoms — Synthetic Data Generator
Generates and loads data for all four source systems:
  1. Salesforce CRM  → NC_Subscriber__c, NC_Dealer__c, NC_SIM_Activation__c
  2. Neon PostgreSQL → network_events (NOS), recharge_events (RVMS)
  3. Flat files      → billing records (BRMS)
"""

import os
import json
import csv
import hashlib
import random
import logging
from datetime import datetime, timedelta, date
from typing import Optional
import pandas as pd
import numpy as np
from faker import Faker
from dotenv import load_dotenv
from simple_salesforce import Salesforce
import jwt
import requests
import time
import psycopg2
from psycopg2.extras import execute_batch

# ── Setup ────────────────────────────────────────────────────────────────────
load_dotenv()
fake = Faker("en_GB")
Faker.seed(42)
random.seed(42)
np.random.seed(42)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)
log = logging.getLogger(__name__)

# ── Constants ─────────────────────────────────────────────────────────────────
START_DATE        = date(2026, 1, 1)
END_DATE          = date(2026, 2, 10)
NUM_SUBSCRIBERS   = 1_000
NUM_DEALERS       = 150
NUM_ACTIVATIONS   = 500
NUM_NETWORK_DAYS  = 90
EVENTS_PER_DAY    = 12_000
RECHARGE_PER_DAY  = 5_000
BILLING_PER_DAY   = 20_000

# SIM Box fraud injection
SIM_BOX_COUNT     = 50
UNBILLED_RATE     = 0.08   # 8% of CDRs have no billing record
DORMANT_DEALERS   = 15     # dealers with >30% dormant activations

# Nigerian states + LGAs (sample)
NIGERIAN_STATES = [
    ("LA", "Lagos"), ("AB", "Abuja"), ("KN", "Kano"), ("RV", "Rivers"),
    ("OY", "Oyo"), ("KD", "Kaduna"), ("AN", "Anambra"), ("IM", "Imo"),
    ("OG", "Ogun"), ("EN", "Enugu"), ("DE", "Delta"), ("ED", "Edo"),
    ("PL", "Plateau"), ("KW", "Kwara"), ("SO", "Sokoto"), ("BO", "Borno"),
    ("AD", "Adamawa"), ("BY", "Bayelsa"), ("BN", "Benue"), ("CR", "Cross River"),
    ("EB", "Ebonyi"), ("EK", "Ekiti"), ("GO", "Gombe"), ("JG", "Jigawa"),
    ("KB", "Kebbi"), ("KO", "Kogi"), ("NA", "Nasarawa"), ("NG", "Niger"),
    ("ON", "Ondo"), ("OS", "Osun"), ("TRB", "Taraba"), ("YB", "Yobe"),
    ("ZM", "Zamfara"), ("AK", "Akwa Ibom"), ("BU", "Bauchi"), ("GB", "Gombe"),
]

LGAS = {
    "LA": ["Ikeja", "Lagos Island", "Surulere", "Eti-Osa", "Alimosho"],
    "AB": ["Abuja Municipal", "Gwagwalada", "Kuje", "Bwari", "Kwali"],
    "KN": ["Kano Municipal", "Fagge", "Dala", "Gwale", "Tarauni"],
    "RV": ["Port Harcourt", "Obio-Akpor", "Eleme", "Ikwerre", "Oyigbo"],
}

TARIFF_PLANS = ["TP001", "TP002", "TP003", "TP004", "TP005"]
EVENT_TYPES  = ["VOICE_CALL", "DATA_SESSION", "SMS"]
BUNDLE_TYPES = ["500MB", "1GB", "2GB", "5GB", "10GB", None]

OUTPUT_DIR = "src/data_generation/output"
os.makedirs(OUTPUT_DIR, exist_ok=True)


# ── Helpers ───────────────────────────────────────────────────────────────────
def sha256(value: str) -> str:
    return hashlib.sha256(value.encode()).hexdigest()

def random_msisdn() -> str:
    prefixes = ["0703", "0706", "0803", "0806", "0810", "0813",
                "0814", "0816", "0903", "0906", "0913"]
    return random.choice(prefixes) + str(random.randint(1000000, 9999999))

def random_state():
    return random.choice(NIGERIAN_STATES)

def random_lga(state_code: str) -> str:
    lgas = LGAS.get(state_code, ["Central LGA", "North LGA", "South LGA"])
    return random.choice(lgas)

def random_date(start: date, end: date) -> date:
    delta = (end - start).days
    return start + timedelta(days=random.randint(0, delta))

def random_ts(start: date, end: date) -> datetime:
    d = random_date(start, end)
    return datetime(d.year, d.month, d.day,
                    random.randint(0, 23),
                    random.randint(0, 59),
                    random.randint(0, 59))


# ── 1. Generate Subscribers ───────────────────────────────────────────────────
def generate_subscribers() -> list[dict]:
    log.info(f"Generating {NUM_SUBSCRIBERS} subscribers...")
    segments = random.choices(
        ["PREPAID", "POSTPAID", "ENTERPRISE"],
        weights=[70, 25, 5],
        k=NUM_SUBSCRIBERS
    )
    statuses = random.choices(
        ["ACTIVE", "SUSPENDED", "PORTED_OUT", "TERMINATED"],
        weights=[85, 8, 4, 3],
        k=NUM_SUBSCRIBERS
    )
    subscribers = []
    msisdns = set()
    for i in range(NUM_SUBSCRIBERS):
        msisdn = random_msisdn()
        while msisdn in msisdns:
            msisdn = random_msisdn()
        msisdns.add(msisdn)
        state_code, state_name = random_state()
        lga = random_lga(state_code)
        dealer_id = f"DLR{str(random.randint(1, NUM_DEALERS)).zfill(4)}"
        sub = {
            "Name":                     f"SUB{str(i+1).zfill(6)}",
            "MSISDN__c":                msisdn,
            "Subscriber_Segment__c":    segments[i],
            "Tariff_Plan_ID__c":        random.choice(TARIFF_PLANS),
            "Home_LGA_Code__c":         lga,
            "Home_State_Code__c":       state_code[:5],
            "Activation_Date__c":       str(random_date(date(2021,1,1), END_DATE)),
            "Status__c":                statuses[i],
            "Dealer_ID__c":             dealer_id,
        }
        subscribers.append(sub)
    log.info(f"Generated {len(subscribers)} subscribers")
    return subscribers


# ── 2. Generate Dealers ───────────────────────────────────────────────────────
def generate_dealers() -> list[dict]:
    log.info(f"Generating {NUM_DEALERS} dealers...")
    tiers = random.choices(
        ["STANDARD", "SILVER", "GOLD", "PLATINUM"],
        weights=[50, 30, 15, 5],
        k=NUM_DEALERS
    )
    rates = {"STANDARD": 0.0200, "SILVER": 0.0250, "GOLD": 0.0300, "PLATINUM": 0.0400}
    types = random.choices(
        ["MASTER_DEALER", "SUB_DEALER", "AGENT"],
        weights=[10, 30, 60],
        k=NUM_DEALERS
    )
    dealers = []
    for i in range(NUM_DEALERS):
        state_code, state_name = random_state()
        lga = random_lga(state_code)
        tier = tiers[i]

        # Inject dormant dealer fraud for first DORMANT_DEALERS
        status = "ACTIVE"
        if i < DORMANT_DEALERS:
            status = "ACTIVE"  # active but activating dormant SIMs

        dealer = {
            "Name":                 f"DLR{str(i+1).zfill(4)}",
            "Dealer_Name__c":       fake.company(),
            "Dealer_Type__c":       types[i],
            "LGA_Code__c":          lga,
            "State_Code__c":        state_code[:5],
            "Commission_Tier__c":   tier,
            "Commission_Rate__c":   rates[tier],
            "Status__c":            status,
            "Activation_Date__c":   str(random_date(date(2011,1,1), date(2024,12,31))),
        }
        dealers.append(dealer)
    log.info(f"Generated {len(dealers)} dealers")
    return dealers


# ── 3. Generate SIM Activations ───────────────────────────────────────────────
def generate_activations(subscribers: list, dealers: list) -> list[dict]:
    log.info(f"Generating {NUM_ACTIVATIONS} SIM activations...")
    commission_base = {"STANDARD": 500, "SILVER": 750, "GOLD": 1000, "PLATINUM": 1500}
    activations = []
    for i in range(NUM_ACTIVATIONS):
        sub     = random.choice(subscribers)
        dealer  = random.choice(dealers)
        tier    = dealer["Commission_Tier__c"]
        state_code, _ = random_state()
        lga     = random_lga(state_code)
        ts      = random_ts(START_DATE, END_DATE)
        act = {
            "Name":                         f"ACT{str(i+1).zfill(7)}",
            "Subscriber_ID__c":             sub["Name"],
            "Dealer_ID__c":                 dealer["Name"],
            "LGA_Code__c":                  lga,
            "State_Code__c":                state_code[:5],
            "SIM_Type__c":                  sub["Subscriber_Segment__c"],
            "Activation_Commission_NGN__c": commission_base[tier] + random.randint(-50, 50),
            "Activation_Timestamp__c":      ts.strftime("%Y-%m-%dT%H:%M:%S.000+0000"),
        }
        activations.append(act)
    log.info(f"Generated {len(activations)} activations")
    return activations


# ── 4. Generate Network Events (NOS → Neon) ───────────────────────────────────
def generate_network_events() -> pd.DataFrame:
    log.info("Generating network events...")
    records = []
    sim_box_msisdns = [random_msisdn() for _ in range(SIM_BOX_COUNT)]

    current_date = START_DATE
    while current_date <= END_DATE:
        for _ in range(EVENTS_PER_DAY):
            # Inject SIM Box traffic
            if random.random() < 0.005:
                msisdn      = random.choice(sim_box_msisdns)
                event_type  = "VOICE_CALL"
                duration    = random.randint(30, 180)
                is_incoming = random.random() < 0.02
            else:
                msisdn      = random_msisdn()
                event_type  = random.choice(EVENT_TYPES)
                duration    = random.randint(10, 3600) if event_type != "SMS" else 0
                is_incoming = random.random() < 0.45

            session_id  = f"SES{sha256(msisdn + str(current_date) + str(random.random()))[:12].upper()}"
            cdr_id      = None if random.random() < UNBILLED_RATE else f"CDR{session_id[3:]}"
            state_code, _ = random_state()

            record = {
                "session_id":           session_id,
                "cdr_id":               cdr_id,
                "msisdn_hash":          sha256(msisdn),
                "event_type":           event_type,
                "origin_cell_id":       f"CELL{random.randint(1000, 9999)}",
                "destination_msisdn_hash": sha256(random_msisdn()) if event_type in ["VOICE_CALL", "SMS"] else None,
                "event_date":           str(current_date),
                "event_start_ts":       datetime(current_date.year, current_date.month, current_date.day,
                                                  random.randint(0,23), random.randint(0,59), random.randint(0,59)),
                "duration_seconds":     duration,
                "data_volume_kb":       round(random.uniform(100, 50000), 3) if event_type == "DATA_SESSION" else None,
                "state_code":           state_code,
                "is_sim_box":           msisdn in sim_box_msisdns,
                "firmware_version":     random.choice(["v23.1", "v24.2"]),
            }
            records.append(record)
        current_date += timedelta(days=1)

    df = pd.DataFrame(records)
    log.info(f"Generated {len(df):,} network events")
    return df


# ── 5. Generate Recharge Events (RVMS → Neon) ────────────────────────────────
def generate_recharge_events() -> pd.DataFrame:
    log.info("Generating recharge events...")
    records = []
    current_date = START_DATE
    while current_date <= END_DATE:
        for _ in range(RECHARGE_PER_DAY):
            msisdn      = random_msisdn()
            event_type  = random.choices(
                ["VOUCHER_REDEEMED", "AIRTIME_TRANSFER", "BUNDLE_PURCHASE"],
                weights=[50, 20, 30]
            )[0]
            bundle = random.choice(BUNDLE_TYPES) if event_type == "BUNDLE_PURCHASE" else None
            amount = {
                "VOUCHER_REDEEMED":  random.choice([100, 200, 500, 1000, 2000]),
                "AIRTIME_TRANSFER":  random.randint(50, 500),
                "BUNDLE_PURCHASE":   random.choice([300, 500, 1000, 2000, 5000]),
            }[event_type]
            state_code, _ = random_state()
            record = {
                "event_id":             f"RCH{sha256(msisdn + str(current_date) + str(random.random()))[:12].upper()}",
                "op_type":              "INSERT",
                "msisdn_hash":          sha256(msisdn),
                "event_type":           event_type,
                "voucher_pin_hash":     sha256(str(random.randint(100000000000000, 999999999999999))),
                "redemption_cell_id":   f"CELL{random.randint(1000, 9999)}",
                "amount_ngn":           amount,
                "bundle_type":          bundle,
                "event_date":           str(current_date),
                "event_ts":             datetime(current_date.year, current_date.month, current_date.day,
                                                  random.randint(0,23), random.randint(0,59), random.randint(0,59)),
                "state_code":           state_code,
            }
            records.append(record)
        current_date += timedelta(days=1)
    df = pd.DataFrame(records)
    log.info(f"Generated {len(df):,} recharge events")
    return df


# ── 6. Generate Billing Records (BRMS → flat file) ───────────────────────────
def generate_billing_records(network_events: pd.DataFrame) -> pd.DataFrame:
    log.info("Generating billing records...")
    # Only billed events (cdr_id is not null)
    billed = network_events[network_events["cdr_id"].notna()].copy()
    rates  = {"VOICE_CALL": 8.0, "DATA_SESSION": 0.5, "SMS": 4.0}
    records = []
    for _, row in billed.iterrows():
        rate   = rates.get(row["event_type"], 8.0)
        amount = round(row["duration_seconds"] * rate / 60, 2) if row["event_type"] != "SMS" else rate
        record = {
            "invoice_line_id":  f"INV{row['cdr_id'][3:]}",
            "cdr_id":           row["cdr_id"],
            "msisdn_hash":      row["msisdn_hash"],
            "service_type":     row["event_type"],
            "rated_amount_ngn": amount,
            "billing_date":     row["event_date"],
            "tariff_plan_id":   random.choice(TARIFF_PLANS),
            "rating_status":    random.choices(["RATED", "ADJUSTED"], weights=[95, 5])[0],
        }
        records.append(record)
    df = pd.DataFrame(records)
    log.info(f"Generated {len(df):,} billing records")
    return df


# ── 7. Push to Salesforce ─────────────────────────────────────────────────────
def get_salesforce_jwt_token():
    """Authenticate to Salesforce using JWT Bearer Flow."""
    consumer_key      = os.getenv("SF_CONSUMER_KEY")
    username          = os.getenv("SF_USERNAME")
    private_key_path  = os.getenv("SF_PRIVATE_KEY_PATH")
    login_url         = os.getenv("SF_LOGIN_URL", "https://login.salesforce.com")

    with open(private_key_path, "r") as f:
        private_key = f.read()

    payload = {
        "iss": consumer_key,
        "sub": username,
        "aud": login_url,
        "exp": int(time.time()) + 300,
    }
    signed_jwt = jwt.encode(payload, private_key, algorithm="RS256")

    response = requests.post(
        f"{login_url}/services/oauth2/token",
        data={
            "grant_type": "urn:ietf:params:oauth:grant-type:jwt-bearer",
            "assertion": signed_jwt,
        },
    )
    response.raise_for_status()
    token_data = response.json()
    return token_data["access_token"], token_data["instance_url"]


def push_to_salesforce(subscribers: list, dealers: list, activations: list):
    log.info("Connecting to Salesforce via JWT Bearer Flow...")
    access_token, instance_url = get_salesforce_jwt_token()
    sf = Salesforce(instance_url=instance_url, session_id=access_token)
    log.info("Connected to Salesforce")

    # Push in batches of 200 (Salesforce bulk limit per call)
    def bulk_insert(records: list, obj_name: str):
        batch_size = 200
        total = len(records)
        inserted = 0
        for i in range(0, total, batch_size):
            batch = records[i:i + batch_size]
            result = getattr(sf.bulk, obj_name).insert(batch)
            batch_success = len([r for r in result if r.get("success")])
            inserted += batch_success
            if batch_success < len(batch):
                failed = [r for r in result if not r.get("success")]
                log.warning(f"{obj_name}: {len(failed)} failures in this batch — first error: {failed[0].get('errors')}")
            log.info(f"{obj_name}: {inserted}/{total} inserted")
        log.info(f"✅ {obj_name}: {inserted} records loaded")

    bulk_insert(dealers,     "NC_Dealer__c")
    bulk_insert(subscribers, "NC_Subscriber__c")
    bulk_insert(activations, "NC_SIM_Activation__c")


# ── 8. Push to Neon PostgreSQL ────────────────────────────────────────────────
def push_to_neon(network_events: pd.DataFrame, recharge_events: pd.DataFrame):
    log.info("Connecting to Neon PostgreSQL...")
    conn = psycopg2.connect(
        host     = os.getenv("NEON_HOST"),
        database = os.getenv("NEON_DATABASE"),
        user     = os.getenv("NEON_USER"),
        password = os.getenv("NEON_PASSWORD"),
        port     = int(os.getenv("NEON_PORT", 5432)),
        sslmode  = "require"
    )
    cur = conn.cursor()
    log.info("Connected to Neon")

    # Create NOS schema
    cur.execute("""
        CREATE SCHEMA IF NOT EXISTS ncon_nos;
        CREATE TABLE IF NOT EXISTS ncon_nos.network_events (
            session_id               VARCHAR(50)     PRIMARY KEY,
            cdr_id                   VARCHAR(50),
            msisdn_hash              VARCHAR(64)     NOT NULL,
            event_type               VARCHAR(20)     NOT NULL,
            origin_cell_id           VARCHAR(20),
            destination_msisdn_hash  VARCHAR(64),
            event_date               DATE            NOT NULL,
            event_start_ts           TIMESTAMP       NOT NULL,
            duration_seconds         INTEGER,
            data_volume_kb           NUMERIC(12,3),
            state_code               VARCHAR(5),
            is_sim_box               BOOLEAN         DEFAULT FALSE,
            firmware_version         VARCHAR(10),
            created_at               TIMESTAMP       DEFAULT NOW()
        );
    """)

    # Create RVMS schema
    cur.execute("""
        CREATE SCHEMA IF NOT EXISTS ncon_rvms;
        CREATE TABLE IF NOT EXISTS ncon_rvms.recharge_events (
            event_id             VARCHAR(50)     PRIMARY KEY,
            op_type              VARCHAR(10)     NOT NULL,
            msisdn_hash          VARCHAR(64)     NOT NULL,
            event_type           VARCHAR(30)     NOT NULL,
            voucher_pin_hash     VARCHAR(64),
            redemption_cell_id   VARCHAR(20),
            amount_ngn           NUMERIC(12,2)   NOT NULL,
            bundle_type          VARCHAR(20),
            event_date           DATE            NOT NULL,
            event_ts             TIMESTAMP       NOT NULL,
            state_code           VARCHAR(5),
            created_at           TIMESTAMP       DEFAULT NOW()
        );
    """)
    conn.commit()

    # Insert network events in batches
    log.info("Loading network events to Neon...")
    nos_cols = ["session_id","cdr_id","msisdn_hash","event_type","origin_cell_id",
                "destination_msisdn_hash","event_date","event_start_ts",
                "duration_seconds","data_volume_kb","state_code","is_sim_box","firmware_version"]
    nos_df = network_events[nos_cols].where(pd.notnull(network_events[nos_cols]), None)
    nos_data = [tuple(row) for row in nos_df.values]
    execute_batch(cur,
        """INSERT INTO ncon_nos.network_events
           (session_id,cdr_id,msisdn_hash,event_type,origin_cell_id,
            destination_msisdn_hash,event_date,event_start_ts,
            duration_seconds,data_volume_kb,state_code,is_sim_box,firmware_version)
           VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
           ON CONFLICT (session_id) DO NOTHING""",
        nos_data, page_size=1000
    )

    # Insert recharge events
    log.info("Loading recharge events to Neon...")
    rvms_cols = ["event_id","op_type","msisdn_hash","event_type","voucher_pin_hash",
                 "redemption_cell_id","amount_ngn","bundle_type","event_date","event_ts","state_code"]
    rvms_df = recharge_events[rvms_cols].where(pd.notnull(recharge_events[rvms_cols]), None)
    rvms_data = [tuple(row) for row in rvms_df.values]
    execute_batch(cur,
        """INSERT INTO ncon_rvms.recharge_events
           (event_id,op_type,msisdn_hash,event_type,voucher_pin_hash,
            redemption_cell_id,amount_ngn,bundle_type,event_date,event_ts,state_code)
           VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
           ON CONFLICT (event_id) DO NOTHING""",
        rvms_data, page_size=1000
    )
    conn.commit()
    cur.close()
    conn.close()
    log.info("✅ Neon PostgreSQL: all events loaded")


# ── 9. Write Billing Flat Files ───────────────────────────────────────────────
def write_billing_files(billing_records: pd.DataFrame):
    log.info("Writing BRMS billing flat files...")
    billing_dir = os.path.join(OUTPUT_DIR, "brms")
    os.makedirs(billing_dir, exist_ok=True)
    for billing_date, group in billing_records.groupby("billing_date"):
        filename = os.path.join(billing_dir, f"brms_billing_{str(billing_date).replace('-','')}.txt")
        group.to_csv(filename, sep="|", index=False)
    log.info(f"✅ BRMS: billing files written to {billing_dir}")


# ── Main ──────────────────────────────────────────────────────────────────────
if __name__ == "__main__":
    log.info("=" * 60)
    log.info("Kaelo Telecoms Data Generator — Starting")
    log.info("=" * 60)

    # Generate all data
    subscribers     = generate_subscribers()
    dealers         = generate_dealers()
    activations     = generate_activations(subscribers, dealers)
    network_events  = generate_network_events()
    recharge_events = generate_recharge_events()
    billing_records = generate_billing_records(network_events)

    # Load to sources
    push_to_salesforce(subscribers, dealers, activations)
    push_to_neon(network_events, recharge_events)
    write_billing_files(billing_records)

    log.info("=" * 60)
    log.info("✅ Kaelo Telecoms Data Generator — Complete")
    log.info("=" * 60)