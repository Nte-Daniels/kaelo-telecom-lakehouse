"""
Kaelo Telecoms — Synthetic Data Generator
Generates and loads data for all four source systems:
  1. Salesforce CRM  → NC_Subscriber__c, NC_Dealer__c, NC_SIM_Activation__c
  2. Neon PostgreSQL → network_events (NOS), recharge_events (RVMS)
  3. Flat files      → billing records (BRMS)
"""

import os
import sys
import hashlib
import random
import logging
from bisect import bisect_left
from collections import defaultdict
from datetime import datetime, timedelta, date
from typing import Optional
import pandas as pd
from faker import Faker
from dotenv import load_dotenv
from simple_salesforce import Salesforce
import jwt
import requests
import time
import psycopg2
from psycopg2.extras import execute_batch

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "ingestion"))
from privacy import hash_msisdn

# ── Setup ────────────────────────────────────────────────────────────────────
load_dotenv()
SEED = 42
fake = Faker("en_GB")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)
log = logging.getLogger(__name__)

# ── Constants ─────────────────────────────────────────────────────────────────
START_DATE        = date(2026, 1, 1)
END_DATE          = date(2026, 2, 10)
NUM_SUBSCRIBERS   = 1_000
DUPLICATE_SUBSCRIBERS = 20   # stale second records for an existing MSISDN
NUM_DEALERS       = 150
NUM_ACTIVATIONS   = 500
NUM_NETWORK_DAYS  = 90
EVENTS_PER_DAY    = 12_000
RECHARGE_PER_DAY  = 5_000
BILLING_PER_DAY   = 20_000

# SIM Box fraud injection
SIM_BOX_COUNT     = 5
HEAVY_USER_COUNT  = 3      # legitimate enterprise lines, busy all day but no SIM box
# From this day they also make over 200 calls themselves, so volume alone would catch them. Before it they had
# over 200 calls only with the incoming ones counted. Earlier days are already loaded, so they stay as they were.
HEAVY_USERS_BUSIER_FROM = date(2026, 2, 24)
ON_NET_SHARE      = 0.40   # share of calls/SMS whose other party is also a Kaelo subscriber
UNBILLED_RATE     = 0.08   # 8% of billable (MO) events have no billing record

# Dealer commission fraud injection: 50 dealers x 10 activations = NUM_ACTIVATIONS
ACTIVATING_DEALERS    = 50
FRAUD_DEALERS         = 15   # dealers with >30% dormant activations
CLEAN_DEALERS_WITH_ONE_DORMANT = 10   # so "any dormancy" is not enough to flag a dealer
DORMANCY_DAYS         = 30
JUDGEABLE_PER_DEALER  = 8    # activated early enough for a full 30-day window
TOO_NEW_PER_DEALER    = 2    # activated later: Silver must not judge these yet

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
    ("ZM", "Zamfara"), ("AK", "Akwa Ibom"), ("BU", "Bauchi"), ("AI", "Abia"),
]

LGAS = {
    "LA": ["Ikeja", "Lagos Island", "Surulere", "Eti-Osa", "Alimosho"],
    "AB": ["Abuja Municipal", "Gwagwalada", "Kuje", "Bwari", "Kwali"],
    "KN": ["Kano Municipal", "Fagge", "Dala", "Gwale", "Tarauni"],
    "RV": ["Port Harcourt", "Obio-Akpor", "Eleme", "Ikwerre", "Oyigbo"],
}

# Rough population/economic weights for subscribers, dealers and towers:
# directionally realistic, not census-accurate. States not listed default to 1.
STATE_WEIGHTS = {
    "LA": 18, "KN": 12, "RV": 8, "OY": 7, "KD": 6, "AN": 5,
    "AB": 5, "DE": 4, "ED": 4, "OG": 4, "EN": 3, "IM": 3,
    "ON": 2, "OS": 2, "PL": 2, "KW": 2, "SO": 2, "BO": 2,
    "AD": 2, "BY": 2, "BN": 2, "CR": 2, "AK": 2, "BU": 2,
}
HOME_CELLS_PER_SUBSCRIBER = 3
HOME_CELL_SHARE           = 0.90   # the rest of a subscriber's events happen on any tower

# Naira rates per plan. MO only: incoming (MT) usage is never billed.
TARIFF_RATES = {
    #         plan name        voice/min  data/MB  per SMS
    "TP001": ("Kaelo Basic",      12.00,    0.50,    4.00),
    "TP002": ("Kaelo Plus",       10.00,    0.40,    4.00),
    "TP003": ("Kaelo Flex",        9.00,    0.35,    3.00),
    "TP004": ("Kaelo Premium",     8.00,    0.30,    3.00),
    "TP005": ("Kaelo Max",         6.50,    0.25,    2.00),
}
TARIFF_EFFECTIVE_FROM = date(2021, 1, 1)
TARIFF_PLANS = list(TARIFF_RATES)

# Relative activity of ordinary subscribers by hour of day, 00:00 to 23:00
HOUR_WEIGHTS = [1, 1, 1, 1, 1, 2, 4, 6, 8, 9, 9, 9, 9, 9, 8, 8, 9, 10, 10, 9, 8, 6, 4, 2]
EVENT_TYPES  = ["VOICE_CALL", "DATA_SESSION", "SMS"]
BUNDLE_TYPES = ["500MB", "1GB", "2GB", "5GB", "10GB", None]

OUTPUT_DIR = "src/data_generation/output"
os.makedirs(OUTPUT_DIR, exist_ok=True)


# ── Helpers ───────────────────────────────────────────────────────────────────
def sha256(value: str) -> str:
    return hashlib.sha256(value.encode()).hexdigest()

def stage_rng(stage: str) -> random.Random:
    """One seeded generator per stage, so changing one stage never shifts another."""
    return random.Random(f"{SEED}-{stage}")

def random_msisdn(rng: random.Random) -> str:
    prefixes = ["0703", "0706", "0803", "0806", "0810", "0813",
                "0814", "0816", "0903", "0906", "0913"]
    return rng.choice(prefixes) + str(rng.randint(1000000, 9999999))

def random_state(rng: random.Random):
    weights = [STATE_WEIGHTS.get(code, 1) for code, _ in NIGERIAN_STATES]
    return rng.choices(NIGERIAN_STATES, weights=weights)[0]

def random_lga(rng: random.Random, state_code: str) -> str:
    lgas = LGAS.get(state_code, ["Central LGA", "North LGA", "South LGA"])
    return rng.choice(lgas)

def random_date(rng: random.Random, start: date, end: date) -> date:
    delta = (end - start).days
    return start + timedelta(days=rng.randint(0, delta))

def random_ts(rng: random.Random, start: date, end: date) -> datetime:
    d = random_date(rng, start, end)
    return datetime(d.year, d.month, d.day,
                    rng.randint(0, 23),
                    rng.randint(0, 59),
                    rng.randint(0, 59))


# What the network team changed in the list of 1 February 2026
TOWER_CHANGES_FROM = date(2026, 2, 1)
MOVED_CELLS  = {"CELL7257": "Surulere"}   # was Ikeja; a busy cell, with events before and after
KATSINA_LGAS = ["Katsina", "Daura", "Funtua"]
KATSINA_CELLS = 40


def tower_reference_rows(on: date = START_DATE) -> list[dict]:
    """Every cell with its LGA and state, as the monthly list in force on that day has it.

    The single source of location: the landed lists and every event's state_code both come from here.
    Events are placed on the January cells. A move stays inside its state, so their state_code holds.
    """
    rng  = stage_rng("tower_reference")
    rows = []
    for cell_num in range(1000, 10000):
        state_code, state_name = random_state(rng)
        lga = random_lga(rng, state_code)
        rows.append({
            "cell_id":    f"CELL{cell_num}",
            "lga_code":   lga,   # same value as Home_LGA_Code__c in CRM
            "lga_name":   lga,
            "state_code": state_code,
            "state_name": state_name,
        })
    if on >= TOWER_CHANGES_FROM:
        for row in rows:
            if row["cell_id"] in MOVED_CELLS:
                row["lga_code"] = row["lga_name"] = MOVED_CELLS[row["cell_id"]]
        for i in range(KATSINA_CELLS):
            lga = KATSINA_LGAS[i % len(KATSINA_LGAS)]
            rows.append({"cell_id": f"CELL{10000 + i}", "lga_code": lga, "lga_name": lga,
                         "state_code": "KT", "state_name": "Katsina"})
    return rows


def tariff_reference_rows() -> list[dict]:
    """One rate per plan and service. The landed tariff_reference.csv and BRMS amounts both use it."""
    rows = []
    for plan_id, (plan_name, voice, data, sms) in TARIFF_RATES.items():
        for service_type, unit, rate in [("VOICE_CALL", "MIN", voice), ("DATA_SESSION", "MB", data), ("SMS", "SMS", sms)]:
            rows.append({
                "tariff_plan_id": plan_id,
                "plan_name":      plan_name,
                "service_type":   service_type,
                "unit":           unit,
                "rate_ngn":       rate,
                "effective_from": str(TARIFF_EFFECTIVE_FROM),
                "effective_to":   "",   # blank = current rate
            })
    return rows


def rated_amount(rate: dict, duration_seconds: int, data_volume_kb: float) -> float:
    """Price one billable event: voice per second of the minute rate, data per MB, SMS per message."""
    units = {"MIN": duration_seconds / 60, "MB": data_volume_kb / 1024, "SMS": 1}[rate["unit"]]
    return round(units * rate["rate_ngn"], 2)


def random_time(rng: random.Random, day: date) -> datetime:
    """A time of day weighted towards waking hours."""
    hour = rng.choices(range(24), weights=HOUR_WEIGHTS)[0]
    return datetime(day.year, day.month, day.day, hour, rng.randint(0, 59), rng.randint(0, 59))


def with_directions(rng: random.Random, count: int, mt_share: float) -> list[str]:
    """An exact MT share in random order, so no single day drifts past a threshold by chance."""
    mt = round(count * mt_share)
    directions = ["MT"] * mt + ["MO"] * (count - mt)
    rng.shuffle(directions)
    return directions


def sim_box_day(rng: random.Random, day: date) -> list[tuple]:
    """A machine: 220-280 calls, almost none incoming, one back-to-back burst in nearly every hour."""
    count = rng.randint(220, 280)
    hours = sorted(rng.sample(range(24), rng.randint(22, 24)))
    per_hour, extra = divmod(count, len(hours))
    directions = iter(with_directions(rng, count, 0.02))
    calls = []
    for i, hour in enumerate(hours):
        # Longest burst is 13 calls x (90s + 15s), under 23 minutes, so it stays inside the hour
        start = datetime(day.year, day.month, day.day, hour, rng.randint(0, 35), rng.randint(0, 59))
        for _ in range(per_hour + (i < extra)):
            duration = rng.randint(20, 90)
            calls.append(("VOICE_CALL", next(directions), start, duration))
            start += timedelta(seconds=duration + rng.randint(2, 15))
    return calls


def heavy_user_day(rng: random.Random, day: date) -> list[tuple]:
    """A legitimate enterprise line: SIM box volume, but two-way, daytime and not in bursts."""
    busier = day >= HEAVY_USERS_BUSIER_FROM
    count = rng.randint(350, 400) if busier else rng.randint(210, 250)  # 40% of them incoming
    longest = 120 if busier else 300  # so that many calls still fit in the day
    opening = datetime(day.year, day.month, day.day, 7)
    return [
        ("VOICE_CALL", direction, opening + timedelta(seconds=rng.randint(0, 13 * 3600 - 1)), rng.randint(30, longest))
        for direction in with_directions(rng, count, 0.40)
    ]


def ordinary_event(rng: random.Random, day: date) -> tuple:
    event_type = rng.choice(EVENT_TYPES)
    # Data sessions are always started by the subscriber, so they are MO
    direction  = "MT" if event_type != "DATA_SESSION" and rng.random() < 0.45 else "MO"
    duration   = rng.randint(10, 3600) if event_type != "SMS" else 0
    return event_type, direction, random_time(rng, day), duration


def current_subscribers(subscribers: list) -> list[dict]:
    """One record per MSISDN. For duplicates, the latest activation date wins, as Silver must do."""
    latest = {}
    for s in sorted(subscribers, key=lambda s: s["Activation_Date__c"]):
        latest[s["MSISDN__c"]] = s
    return list(latest.values())


class SubscriberPool:
    """The CRM subscribers allowed to generate usage. NOS and RVMS draw from here only."""

    def __init__(self, subscribers: list, dormant: list):
        self.crm_msisdns = {s["MSISDN__c"] for s in subscribers}
        self.active = sorted(
            (s for s in current_subscribers(subscribers) if s["Status__c"] == "ACTIVE" and s["MSISDN__c"] not in set(dormant)),
            key=lambda s: (s["Activation_Date__c"], s["Name"]),
        )
        self.activation_dates = [s["Activation_Date__c"] for s in self.active]
        self.hashes = {s["MSISDN__c"]: hash_msisdn(s["MSISDN__c"]) for s in self.active}

        towers = tower_reference_rows()
        self.cell_state = {t["cell_id"]: t["state_code"] for t in towers}
        self.all_cells  = list(self.cell_state)
        cells_by_lga = defaultdict(list)
        for t in towers:
            cells_by_lga[t["state_code"], t["lga_code"]].append(t["cell_id"])
        # Own seed, so NOS and RVMS agree on where each subscriber lives
        rng = stage_rng("home_cells")
        self.home_cells = {
            s["MSISDN__c"]: rng.sample(
                cells_by_lga[s["Home_State_Code__c"], s["Home_LGA_Code__c"]], HOME_CELLS_PER_SUBSCRIBER)
            for s in self.active
        }

        self.fixed_location = set()

    def install_sim_boxes(self, msisdns: list):
        """A SIM box is a machine in a room: it only ever uses its nearest two cells."""
        self.fixed_location = set(msisdns)
        for m in msisdns:
            self.home_cells[m] = self.home_cells[m][:2]

    def on(self, day: date) -> list:
        """MSISDNs usable on a day: activated on an earlier day."""
        n = bisect_left(self.activation_dates, str(day))
        return [s["MSISDN__c"] for s in self.active[:n]]

    def location(self, rng: random.Random, msisdn: str) -> tuple[str, str]:
        """The cell an event happens on, and that cell's state."""
        if msisdn in self.fixed_location:
            cells = self.home_cells[msisdn]
        else:
            cells = self.home_cells[msisdn] if rng.random() < HOME_CELL_SHARE else self.all_cells
        cell = rng.choice(cells)
        return cell, self.cell_state[cell]

    def other_party_hash(self, rng: random.Random, msisdn: str, usable: list) -> str:
        """The far end of a call or SMS: another active subscriber, or a number on another network."""
        if rng.random() < ON_NET_SHARE:
            other = rng.choice(usable)
            while other == msisdn:
                other = rng.choice(usable)
            return self.hashes[other]
        other = random_msisdn(rng)
        while other in self.crm_msisdns:
            other = random_msisdn(rng)
        return hash_msisdn(other)


# ── 1. Generate Subscribers ───────────────────────────────────────────────────
def generate_subscribers() -> list[dict]:
    log.info(f"Generating {NUM_SUBSCRIBERS} subscribers...")
    rng = stage_rng("subscribers")
    segments = rng.choices(
        ["PREPAID", "POSTPAID", "ENTERPRISE"],
        weights=[70, 25, 5],
        k=NUM_SUBSCRIBERS
    )
    statuses = rng.choices(
        ["ACTIVE", "SUSPENDED", "PORTED_OUT", "TERMINATED"],
        weights=[85, 8, 4, 3],
        k=NUM_SUBSCRIBERS
    )
    subscribers = []
    msisdns = set()
    for i in range(NUM_SUBSCRIBERS):
        msisdn = random_msisdn(rng)
        while msisdn in msisdns:
            msisdn = random_msisdn(rng)
        msisdns.add(msisdn)
        state_code, state_name = random_state(rng)
        lga = random_lga(rng, state_code)
        dealer_id = f"DLR{str(rng.randint(1, NUM_DEALERS)).zfill(4)}"
        sub = {
            "Name":                     f"SUB{str(i+1).zfill(6)}",
            "MSISDN__c":                msisdn,
            "Subscriber_Segment__c":    segments[i],
            "Tariff_Plan_ID__c":        rng.choice(TARIFF_PLANS),
            "Home_LGA_Code__c":         lga,
            "Home_State_Code__c":       state_code[:5],
            "Activation_Date__c":       str(random_date(rng, date(2021,1,1), START_DATE - timedelta(days=1))),
            "Status__c":                statuses[i],
            "Dealer_ID__c":             dealer_id,
        }
        subscribers.append(sub)
    log.info(f"Generated {len(subscribers)} subscribers")
    return subscribers


# ── 2. Generate Dealers ───────────────────────────────────────────────────────
def generate_dealers() -> list[dict]:
    log.info(f"Generating {NUM_DEALERS} dealers...")
    rng = stage_rng("dealers")
    fake.seed_instance(SEED)
    tiers = rng.choices(
        ["STANDARD", "SILVER", "GOLD", "PLATINUM"],
        weights=[50, 30, 15, 5],
        k=NUM_DEALERS
    )
    rates = {"STANDARD": 0.0200, "SILVER": 0.0250, "GOLD": 0.0300, "PLATINUM": 0.0400}
    types = rng.choices(
        ["MASTER_DEALER", "SUB_DEALER", "AGENT"],
        weights=[10, 30, 60],
        k=NUM_DEALERS
    )
    dealers = []
    for i in range(NUM_DEALERS):
        state_code, state_name = random_state(rng)
        lga = random_lga(rng, state_code)
        tier = tiers[i]

        dealer = {
            "Name":                 f"DLR{str(i+1).zfill(4)}",
            "Dealer_Name__c":       fake.company(),
            "Dealer_Type__c":       types[i],
            "LGA_Code__c":          lga,
            "State_Code__c":        state_code[:5],
            "Commission_Tier__c":   tier,
            "Commission_Rate__c":   rates[tier],
            "Status__c":            "ACTIVE",   # fraud shows in SIM behaviour, never in dealer status
            "Activation_Date__c":   str(random_date(rng, date(2011,1,1), date(2024,12,31))),
        }
        dealers.append(dealer)
    log.info(f"Generated {len(dealers)} dealers")
    return dealers


# ── 3. Generate SIM Activations ───────────────────────────────────────────────
def generate_activations(subscribers: list, dealers: list) -> tuple[list[dict], dict]:
    """Activate 500 subscribers through 50 dealers, 15 of them fraudulent.

    Updates each activated subscriber's dealer and activation date to match.
    Dormant SIMs stay ACTIVE in CRM; they are recognisable only by having no usage.
    """
    log.info(f"Generating {NUM_ACTIVATIONS} SIM activations...")
    rng = stage_rng("activations")
    commission_base = {"STANDARD": 500, "SILVER": 750, "GOLD": 1000, "PLATINUM": 1500}

    chosen   = rng.sample(dealers, ACTIVATING_DEALERS)
    fraud    = chosen[:FRAUD_DEALERS]
    one_off  = chosen[FRAUD_DEALERS:FRAUD_DEALERS + CLEAN_DEALERS_WITH_ONE_DORMANT]
    new_sims = iter(rng.sample([s for s in subscribers if s["Status__c"] == "ACTIVE"], NUM_ACTIVATIONS))
    last_judgeable = END_DATE - timedelta(days=DORMANCY_DAYS)

    sales, dormant = [], []
    for dealer in chosen:
        # How many of this dealer's judgeable and too-new SIMs never get used
        idle_old, idle_new = (5, 1) if dealer in fraud else (1, 0) if dealer in one_off else (0, 0)
        for count, idle, first, last in [
            (JUDGEABLE_PER_DEALER, idle_old, START_DATE, last_judgeable),
            (TOO_NEW_PER_DEALER,   idle_new, last_judgeable + timedelta(days=1), END_DATE),
        ]:
            for i in range(count):
                sub = next(new_sims)
                ts  = random_ts(rng, first, last)
                sub["Dealer_ID__c"]       = dealer["Name"]
                sub["Activation_Date__c"] = str(ts.date())
                if i < idle:
                    dormant.append(sub["MSISDN__c"])
                sales.append((ts, sub, dealer))

    activations = []
    # Number activations in time order, so an ID says nothing about its dealer
    for i, (ts, sub, dealer) in enumerate(sorted(sales, key=lambda s: (s[0], s[1]["Name"]))):
        activations.append({
            "Name":                         f"ACT{str(i+1).zfill(7)}",
            "Subscriber_ID__c":             sub["Name"],
            "Dealer_ID__c":                 dealer["Name"],
            "LGA_Code__c":                  dealer["LGA_Code__c"],
            "State_Code__c":                dealer["State_Code__c"],
            "SIM_Type__c":                  sub["Subscriber_Segment__c"],
            "Activation_Commission_NGN__c": commission_base[dealer["Commission_Tier__c"]] + rng.randint(-50, 50),
            "Activation_Timestamp__c":      ts.strftime("%Y-%m-%dT%H:%M:%S.000+0000"),
        })
    log.info(f"Generated {len(activations)} activations")
    return activations, {"fraud_dealers": [d["Name"] for d in fraud], "dormant": dormant}


def generate_duplicate_subscribers(subscribers: list, truth: dict) -> list[dict]:
    """Stale duplicate records: same MSISDN, older activation date, different tariff plan.

    Joining usage to CRM without resolving these would count the usage twice.
    """
    rng = stage_rng("duplicate_subscribers")
    special = set(truth["sim_boxes"]) | set(truth["heavy_users"])
    ordinary = [s for s in subscribers
                if s["Status__c"] == "ACTIVE" and s["Activation_Date__c"] < str(START_DATE)
                and s["MSISDN__c"] not in special]
    duplicates = []
    for i, original in enumerate(rng.sample(ordinary, DUPLICATE_SUBSCRIBERS)):
        duplicates.append({
            **original,
            "Name":               f"SUB{str(NUM_SUBSCRIBERS + i + 1).zfill(6)}",
            "Tariff_Plan_ID__c":  rng.choice([p for p in TARIFF_PLANS if p != original["Tariff_Plan_ID__c"]]),
            "Activation_Date__c": str(random_date(rng, date(2018,1,1), date(2020,12,31))),
            "Dealer_ID__c":       f"DLR{str(rng.randint(1, NUM_DEALERS)).zfill(4)}",
        })
    return duplicates


def generate_port_events(subscribers: list, activations: list, truth: dict) -> tuple[list[dict], dict]:
    """Requests to bring a number in from another network, or take it to one (brief, 4.1).

    Three concern a SIM that was never used, to test who may be blamed for it:
      left      went on day 12, so nobody can say whether it would have been used
      refused   asked on day 12 and was refused, so the SIM stayed and is still dormant
      too_late  went on day 31, after the 30 days, so it is still dormant
    """
    rng = stage_rng("port_events")
    by_name = {s["Name"]: s for s in subscribers}
    events = []

    def add(subscriber, direction, asked, completed):
        events.append({
            "Subscriber_ID__c":  subscriber,
            "Direction__c":      direction,
            "Other_Network__c":  rng.choice(["NETWORK_A", "NETWORK_B", "NETWORK_C"]),
            "Status__c":         "COMPLETED" if completed else "REJECTED",
            "Requested_Date__c": str(asked),
            "Completed_Date__c": str(completed) if completed else None,
        })

    before = START_DATE - timedelta(days=1)
    for s in subscribers:
        if s["Status__c"] == "PORTED_OUT":
            joined = date.fromisoformat(s["Activation_Date__c"])
            left = random_date(rng, min(joined + timedelta(days=30), before), before)
            add(s["Name"], "OUT", max(joined, left - timedelta(days=2)), left)
    older = [s for s in subscribers if s["Status__c"] == "ACTIVE" and s["Activation_Date__c"] < str(START_DATE)]
    chosen = rng.sample(older, 35)
    for s in chosen[:30]:
        joined = date.fromisoformat(s["Activation_Date__c"])
        add(s["Name"], "IN", joined - timedelta(days=1), joined)
    for s in chosen[30:]:
        add(s["Name"], "OUT", random_date(rng, date(2025, 6, 1), before), None)

    # Never used, judged by the end of the backfill, and not part of another planted case
    unused = [a for a in activations if by_name[a["Subscriber_ID__c"]]["MSISDN__c"] in truth["dormant"]
              and a["Activation_Timestamp__c"][:10] <= str(END_DATE - timedelta(days=DORMANCY_DAYS + 1))
              and a["Subscriber_ID__c"] not in ("SUB000006", "SUB000177", "SUB000445")]
    honest = [a for a in unused if a["Dealer_ID__c"] not in truth["fraud_dealers"]]
    cases = {"left": honest[0], "refused": honest[1], "too_late": next(a for a in unused if a["Dealer_ID__c"] in truth["fraud_dealers"])}
    for case, days in (("left", 12), ("refused", 12), ("too_late", DORMANCY_DAYS + 1)):
        name = cases[case]["Subscriber_ID__c"]
        day = date.fromisoformat(cases[case]["Activation_Timestamp__c"][:10]) + timedelta(days=days)
        add(name, "OUT", day - timedelta(days=2), None if case == "refused" else day)
        if case != "refused":
            by_name[name]["Status__c"] = "PORTED_OUT"

    events.sort(key=lambda e: (e["Requested_Date__c"], e["Subscriber_ID__c"]))
    events = [{"Name": f"PRT{i + 1:06d}", **e} for i, e in enumerate(events)]
    log.info(f"Generated {len(events)} port events")
    return events, {case: a["Subscriber_ID__c"] for case, a in cases.items()}


# ── 4. Generate Network Events (NOS → Neon) ───────────────────────────────────
def choose_special_sims(subscribers: list) -> dict:
    """Pick the SIM boxes and the legitimate heavy users from established, active subscribers."""
    rng = stage_rng("special_sims")
    established = [s for s in subscribers
                   if s["Status__c"] == "ACTIVE" and s["Activation_Date__c"] < str(START_DATE)]
    def pick(segment, count):
        return rng.sample([s["MSISDN__c"] for s in established if s["Subscriber_Segment__c"] == segment], count)
    return {"sim_boxes": pick("PREPAID", SIM_BOX_COUNT), "heavy_users": pick("ENTERPRISE", HEAVY_USER_COUNT)}


def generate_network_events(subscribers: list, truth: dict, only_day: Optional[date] = None) -> pd.DataFrame:
    """The whole backfill, or one later day with its own seed (see simulate_day.py)."""
    log.info("Generating network events...")
    rng = stage_rng(f"network_events-{only_day}" if only_day else "network_events")
    pool = SubscriberPool(subscribers, truth["dormant"])
    pool.install_sim_boxes(truth["sim_boxes"])
    sim_boxes = set(truth["sim_boxes"])
    special   = sim_boxes | set(truth["heavy_users"])
    records = []

    current_date, last_date = (only_day, only_day) if only_day else (START_DATE, END_DATE)
    while current_date <= last_date:
        usable   = pool.on(current_date)
        ordinary = [m for m in usable if m not in special]

        events  = [(m, *e) for m in truth["sim_boxes"] for e in sim_box_day(rng, current_date)]
        events += [(m, *e) for m in truth["heavy_users"] for e in heavy_user_day(rng, current_date)]
        # Ordinary subscribers fill the rest, so the daily total never changes
        while len(events) < EVENTS_PER_DAY:
            events.append((rng.choice(ordinary), *ordinary_event(rng, current_date)))
        events.sort(key=lambda e: e[3])

        for msisdn, event_type, direction, start, duration in events:
            session_id = f"SES{sha256(msisdn + str(current_date) + str(rng.random()))[:12].upper()}"
            cell_id, state_code = pool.location(rng, msisdn)
            records.append({
                "session_id":           session_id,
                "cdr_id":               f"CDR{session_id[3:]}",
                "msisdn_hash":          pool.hashes[msisdn],
                "event_type":           event_type,
                "call_direction":       direction,
                "origin_cell_id":       cell_id,
                "destination_msisdn_hash": pool.other_party_hash(rng, msisdn, usable) if event_type != "DATA_SESSION" else None,
                "event_date":           str(current_date),
                "event_start_ts":       start,
                "duration_seconds":     duration,
                "data_volume_kb":       round(rng.uniform(100, 50000), 3) if event_type == "DATA_SESSION" else None,
                "state_code":           state_code,
                "is_sim_box":           msisdn in sim_boxes,
                "firmware_version":     rng.choice(["v23.1", "v24.2"]),
            })
        current_date += timedelta(days=1)

    df = pd.DataFrame(records)
    log.info(f"Generated {len(df):,} network events")
    return df


# ── 5. Generate Recharge Events (RVMS → Neon) ────────────────────────────────
def generate_recharge_events(subscribers: list, truth: dict, only_day: Optional[date] = None) -> pd.DataFrame:
    log.info("Generating recharge events...")
    rng = stage_rng(f"recharge_events-{only_day}" if only_day else "recharge_events")
    pool = SubscriberPool(subscribers, truth["dormant"])
    records = []
    current_date, last_date = (only_day, only_day) if only_day else (START_DATE, END_DATE)
    while current_date <= last_date:
        usable = pool.on(current_date)
        for _ in range(RECHARGE_PER_DAY):
            msisdn      = rng.choice(usable)
            event_type  = rng.choices(
                ["VOUCHER_REDEEMED", "AIRTIME_TRANSFER", "BUNDLE_PURCHASE"],
                weights=[50, 20, 30]
            )[0]
            bundle = rng.choice(BUNDLE_TYPES) if event_type == "BUNDLE_PURCHASE" else None
            amount = {
                "VOUCHER_REDEEMED":  rng.choice([100, 200, 500, 1000, 2000]),
                "AIRTIME_TRANSFER":  rng.randint(50, 500),
                "BUNDLE_PURCHASE":   rng.choice([300, 500, 1000, 2000, 5000]),
            }[event_type]
            cell_id, state_code = pool.location(rng, msisdn)
            record = {
                "event_id":             f"RCH{sha256(msisdn + str(current_date) + str(rng.random()))[:12].upper()}",
                "op_type":              "INSERT",
                "msisdn_hash":          pool.hashes[msisdn],
                "event_type":           event_type,
                "voucher_pin_hash":     sha256(str(rng.randint(100000000000000, 999999999999999))),
                "redemption_cell_id":   cell_id,
                "amount_ngn":           amount,
                "bundle_type":          bundle,
                "event_date":           str(current_date),
                "event_ts":             random_time(rng, current_date),
                "state_code":           state_code,
            }
            records.append(record)
        current_date += timedelta(days=1)
    df = pd.DataFrame(records)
    log.info(f"Generated {len(df):,} recharge events")
    return df


# ── 6. Generate Billing Records (BRMS → flat file) ───────────────────────────
def generate_billing_records(network_events: pd.DataFrame, subscribers: list,
                             only_day: Optional[date] = None) -> pd.DataFrame:
    log.info("Generating billing records...")
    rng = stage_rng(f"billing_records-{only_day}" if only_day else "billing_records")
    plans = {hash_msisdn(s["MSISDN__c"]): s["Tariff_Plan_ID__c"] for s in current_subscribers(subscribers)}
    # Only MO events are billable. A leaked event is a billable one with no record here.
    billable = network_events[network_events["call_direction"] == "MO"]
    billed = billable[[rng.random() >= UNBILLED_RATE for _ in range(len(billable))]]
    rates  = {(r["tariff_plan_id"], r["service_type"]): r for r in tariff_reference_rows()}
    records = []
    for _, row in billed.iterrows():
        plan   = plans[row["msisdn_hash"]]
        amount = rated_amount(rates[plan, row["event_type"]], row["duration_seconds"], row["data_volume_kb"])
        record = {
            "invoice_line_id":  f"INV{row['cdr_id'][3:]}",
            "cdr_id":           row["cdr_id"],
            "msisdn_hash":      row["msisdn_hash"],
            "service_type":     row["event_type"],
            "rated_amount_ngn": amount,
            "billing_date":     row["event_date"],
            "tariff_plan_id":   plan,
            "rating_status":    rng.choices(["RATED", "ADJUSTED"], weights=[95, 5])[0],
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


def same_value(generated, stored) -> bool:
    """Salesforce returns numbers as decimals and times as 2026-01-02T10:00:00.000+0000."""
    if generated is None or stored is None:
        return generated is stored
    if isinstance(generated, (int, float)):
        return float(generated) == float(stored)
    if str(stored)[10:11] == "T":
        return str(generated)[:19] == str(stored)[:19]
    return str(generated) == str(stored)


def load_object(sf, obj_name: str, records: list, overwrite: bool = False, dry_run: bool = False) -> int:
    """Add the records that Salesforce lacks, matched on Name. Returns how many failed.

    Records that differ are only reported: they are usually later changes made on purpose
    (dealer terms, plans, numbers that left), and overwriting them would undo that history.
    """
    fields = [f for f in records[0] if f != "Name"]
    stored = {r["Name"]: r for r in sf.query_all(f"SELECT Id, Name, {', '.join(fields)} FROM {obj_name}")["records"]}
    new = [r for r in records if r["Name"] not in stored]
    changed = [r for r in records if r["Name"] in stored
               and not all(same_value(r[f], stored[r["Name"]][f]) for f in fields)]
    log.info(f"{obj_name}: {len(new)} to add, {len(changed)} differ{' and will be overwritten' if overwrite else ', left as they are'}")
    if dry_run:
        return 0
    failed = []
    bulk = getattr(sf.bulk, obj_name)
    updates = [{**r, "Id": stored[r["Name"]]["Id"]} for r in changed] if overwrite else []
    for action, batch in ((bulk.insert, new), (bulk.update, updates)):
        for i in range(0, len(batch), 200):  # Salesforce bulk limit per call
            failed += [r for r in action(batch[i:i + 200]) if not r.get("success")]
    if failed:
        log.error(f"{obj_name}: {len(failed)} failed. First error: {failed[0].get('errors')}")
    return len(failed)


def push_to_salesforce(crm: dict, overwrite: bool = False, dry_run: bool = False):
    """Safe to repeat: a load that stopped halfway carries on where it was."""
    access_token, instance_url = get_salesforce_jwt_token()
    sf = Salesforce(instance_url=instance_url, session_id=access_token)
    failed = sum(load_object(sf, obj_name, crm[key], overwrite, dry_run) for key, obj_name in (
        ("dealers", "NC_Dealer__c"), ("subscribers", "NC_Subscriber__c"),
        ("activations", "NC_SIM_Activation__c"), ("port_events", "NC_Port_Event__c")))
    if failed:
        raise RuntimeError(f"{failed} CRM records were not loaded. Fix the error above and run it again")


# ── 8. Push to Neon PostgreSQL ────────────────────────────────────────────────
def to_db_rows(df: pd.DataFrame) -> list[tuple]:
    """Rows for psycopg2 with real None for missing values.

    The cast to object matters: pandas 3 string and float columns turn None
    back into NaN, which Postgres would store as the text "NaN".
    """
    clean = df.astype(object).where(df.notna(), None)
    return list(clean.itertuples(index=False, name=None))


# RVMS stamps every change itself, so no program can forget to. The export uses it
# to find late changes. Safe to run again, and it upgrades a table made before this
# existed: those rows get the time they were loaded, the last change we know of.
RVMS_CHANGE_TRACKING = """
    ALTER TABLE ncon_rvms.recharge_events ADD COLUMN IF NOT EXISTS updated_at TIMESTAMPTZ;
    UPDATE ncon_rvms.recharge_events SET updated_at = coalesce(created_at AT TIME ZONE 'UTC', now())
        WHERE updated_at IS NULL;
    ALTER TABLE ncon_rvms.recharge_events ALTER COLUMN updated_at SET NOT NULL;
    CREATE OR REPLACE FUNCTION ncon_rvms.stamp_updated_at() RETURNS trigger LANGUAGE plpgsql AS
        $$ BEGIN NEW.updated_at := clock_timestamp(); RETURN NEW; END $$;
    CREATE OR REPLACE TRIGGER stamp_updated_at BEFORE INSERT OR UPDATE ON ncon_rvms.recharge_events
        FOR EACH ROW EXECUTE FUNCTION ncon_rvms.stamp_updated_at();
"""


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
            cdr_id                   VARCHAR(50)     NOT NULL,
            msisdn_hash              VARCHAR(64)     NOT NULL,
            event_type               VARCHAR(20)     NOT NULL,
            call_direction           VARCHAR(2)      NOT NULL,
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
    cur.execute(RVMS_CHANGE_TRACKING)
    conn.commit()

    # Insert network events in batches
    log.info("Loading network events to Neon...")
    nos_cols = ["session_id","cdr_id","msisdn_hash","event_type","call_direction","origin_cell_id",
                "destination_msisdn_hash","event_date","event_start_ts",
                "duration_seconds","data_volume_kb","state_code","is_sim_box","firmware_version"]
    nos_data = to_db_rows(network_events[nos_cols])
    execute_batch(cur,
        """INSERT INTO ncon_nos.network_events
           (session_id,cdr_id,msisdn_hash,event_type,call_direction,origin_cell_id,
            destination_msisdn_hash,event_date,event_start_ts,
            duration_seconds,data_volume_kb,state_code,is_sim_box,firmware_version)
           VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
           ON CONFLICT (session_id) DO NOTHING""",
        nos_data, page_size=1000
    )

    # Insert recharge events
    log.info("Loading recharge events to Neon...")
    rvms_cols = ["event_id","op_type","msisdn_hash","event_type","voucher_pin_hash",
                 "redemption_cell_id","amount_ngn","bundle_type","event_date","event_ts","state_code"]
    rvms_data = to_db_rows(recharge_events[rvms_cols])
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


# ── 10. Build everything in memory (no loading) ───────────────────────────────
def build_crm() -> dict:
    subscribers = generate_subscribers()
    dealers     = generate_dealers()
    activations, dealer_truth = generate_activations(subscribers, dealers)
    truth = {**dealer_truth, **choose_special_sims(subscribers)}
    port_events, truth["ported"] = generate_port_events(subscribers, activations, truth)
    subscribers += generate_duplicate_subscribers(subscribers, truth)
    return {
        "subscribers": subscribers, "dealers": dealers, "activations": activations, "port_events": port_events,
        # Who is fraudulent or legitimately busy. Used to generate and to score, never loaded to a source.
        "ground_truth": truth,
    }


def build_all() -> dict:
    data = build_crm()
    data["network_events"]  = generate_network_events(data["subscribers"], data["ground_truth"])
    data["recharge_events"] = generate_recharge_events(data["subscribers"], data["ground_truth"])
    data["billing_records"] = generate_billing_records(data["network_events"], data["subscribers"])
    return data


# ── Main ──────────────────────────────────────────────────────────────────────
if __name__ == "__main__":
    log.info("=" * 60)
    log.info("Kaelo Telecoms Data Generator — Starting")
    log.info("=" * 60)

    data = build_all()

    # Load to sources
    push_to_salesforce(data)
    push_to_neon(data["network_events"], data["recharge_events"])
    write_billing_files(data["billing_records"])

    log.info("=" * 60)
    log.info("✅ Kaelo Telecoms Data Generator — Complete")
    log.info("=" * 60)