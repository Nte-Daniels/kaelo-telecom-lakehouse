"""
Generates a static cell tower reference table — maps each possible
cell_id (CELL1000-CELL9999) to a fixed LGA/State, matching the brief's
requirement to resolve origin_cell_id/redemption_cell_id to a
geographic location via a reference table join.

Tower distribution is population/economic-weighted across states
(Lagos, Kano, Rivers get proportionally more towers) rather than
uniform random, for geographic plausibility.
"""
import csv
import os
import random

random.seed(42)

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

# Rough population/economic-weight approximation across states —
# not census-accurate, directionally realistic. States not listed
# default to weight 1.
STATE_WEIGHTS = {
    "LA": 18, "KN": 12, "RV": 8, "OY": 7, "KD": 6, "AN": 5,
    "AB": 5, "DE": 4, "ED": 4, "OG": 4, "EN": 3, "IM": 3,
    "ON": 2, "OS": 2, "PL": 2, "KW": 2, "SO": 2, "BO": 2,
    "AD": 2, "BY": 2, "BN": 2, "CR": 2, "AK": 2, "BU": 2,
}

OUTPUT_DIR = "src/data_generation/output"
os.makedirs(OUTPUT_DIR, exist_ok=True)


def generate_tower_reference():
    state_codes = [s[0] for s in NIGERIAN_STATES]
    state_lookup = dict(NIGERIAN_STATES)
    weights = [STATE_WEIGHTS.get(code, 1) for code in state_codes]

    rows = []
    for cell_num in range(1000, 10000):
        cell_id = f"CELL{cell_num}"
        state_code = random.choices(state_codes, weights=weights, k=1)[0]
        state_name = state_lookup[state_code]
        lga_options = LGAS.get(state_code, ["Central LGA", "North LGA", "South LGA"])
        lga = random.choice(lga_options)
        rows.append({
            "cell_id": cell_id,
            "lga_code": lga[:10],
            "lga_name": lga,
            "state_code": state_code,
            "state_name": state_name,
        })

    filepath = os.path.join(OUTPUT_DIR, "tower_reference.csv")
    with open(filepath, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=rows[0].keys())
        writer.writeheader()
        writer.writerows(rows)

    print(f"Generated {len(rows)} tower reference records → {filepath}")
    return filepath


if __name__ == "__main__":
    generate_tower_reference()