"""
SportSphere — Cloud-Based Sports Event Management & Ticketing Platform
Single-file Flask backend supporting:
  - AWS Mode: Amazon DynamoDB + Amazon SNS via Boto3 (IAM Role / Instance Profile)
  - Local Demo Mode: Persistent JSON storage inside instance/demo_data.json with simulated SNS
"""

from __future__ import annotations

import json
import logging
import os
import re
import secrets
import threading
import time
import uuid
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from decimal import Decimal
from functools import wraps
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from flask import (
    Flask,
    g,
    jsonify,
    redirect,
    render_template,
    request,
    session,
    url_for,
)
from werkzeug.security import check_password_hash, generate_password_hash

try:
    from dotenv import load_dotenv

    load_dotenv()
except ImportError:
    pass

try:
    import boto3
    from botocore.config import Config as BotoConfig
    from botocore.exceptions import (
        BotoCoreError,
        ClientError,
        NoCredentialsError,
        PartialCredentialsError,
    )

    BOTO3_AVAILABLE = True
except ImportError:
    BOTO3_AVAILABLE = False
    boto3 = None  # type: ignore
    BotoConfig = None  # type: ignore
    BotoCoreError = Exception  # type: ignore
    ClientError = Exception  # type: ignore
    NoCredentialsError = Exception  # type: ignore
    PartialCredentialsError = Exception  # type: ignore


# ---------------------------------------------------------------------------
# Configuration (NON-SECRET environment variables only — NO hardcoded AWS keys)
# ---------------------------------------------------------------------------

BASE_DIR = Path(__file__).resolve().parent
INSTANCE_DIR = BASE_DIR / "instance"
INSTANCE_DIR.mkdir(parents=True, exist_ok=True)
LOCAL_DB_PATH = INSTANCE_DIR / "demo_data.json"

APP_MODE_CONFIG = os.getenv("APP_MODE", "auto").strip().lower()
AWS_REGION = os.getenv("AWS_REGION", os.getenv("AWS_DEFAULT_REGION", "us-east-1")).strip()

EVENTS_TABLE = os.getenv("DYNAMODB_EVENTS_TABLE", "SportSphere_Events").strip()
BOOKINGS_TABLE = os.getenv("DYNAMODB_BOOKINGS_TABLE", "SportSphere_Bookings").strip()
REGISTRATIONS_TABLE = os.getenv("DYNAMODB_REGISTRATIONS_TABLE", "SportSphere_Registrations").strip()
USERS_TABLE = os.getenv("DYNAMODB_USERS_TABLE", "SportSphere_Users").strip()
NOTIFICATIONS_TABLE = os.getenv("DYNAMODB_NOTIFICATIONS_TABLE", "SportSphere_Notifications").strip()
SNS_TOPIC_ARN = os.getenv("SNS_TOPIC_ARN", "").strip()

SERVICE_FEE_RATE = 0.05  # 5% platform ticketing fee
MAX_TICKETS_PER_BOOKING = 10
START_TIME = time.time()

VALID_SPORTS = [
    "Football",
    "Cricket",
    "Basketball",
    "Tennis",
    "Athletics",
    "Esports",
    "Badminton",
    "Volleyball",
]
VALID_STATUSES = ["upcoming", "live", "sold_out", "completed", "cancelled"]
VALID_ROLES = ["spectator", "athlete", "organizer"]
VALID_REG_STATUSES = ["pending", "approved", "rejected", "withdrawn"]

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] SportSphere: %(message)s",
)
logger = logging.getLogger("sportsphere")

app = Flask(__name__)
app.secret_key = os.getenv("FLASK_SECRET_KEY") or f"sportsphere-dev-{secrets.token_hex(16)}"
app.config.update(
    SESSION_COOKIE_HTTPONLY=True,
    SESSION_COOKIE_SAMESITE="Lax",
    JSON_SORT_KEYS=False,
)


# ---------------------------------------------------------------------------
# Helpers: Serialization, Validation, Formatting
# ---------------------------------------------------------------------------

def utc_now_iso() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def to_dynamodb_safe(obj: Any) -> Any:
    """Recursively convert floats to Decimal for DynamoDB compatibility."""
    if isinstance(obj, float):
        return Decimal(str(round(obj, 2)))
    if isinstance(obj, dict):
        return {k: to_dynamodb_safe(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [to_dynamodb_safe(i) for i in obj]
    return obj


def from_dynamodb_safe(obj: Any) -> Any:
    """Recursively convert Decimals to int/float for JSON responses."""
    if isinstance(obj, Decimal):
        if obj % 1 == 0:
            return int(obj)
        return float(obj)
    if isinstance(obj, dict):
        return {k: from_dynamodb_safe(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [from_dynamodb_safe(i) for i in obj]
    return obj


def is_valid_email(email: str) -> bool:
    return bool(re.match(r"^[^@\s]+@[^@\s]+\.[^@\s]+$", email or ""))


def sanitize_str(value: Any, max_len: int = 200) -> str:
    return str(value or "").strip()[:max_len]


def sport_banner_for(sport: str) -> str:
    mapping = {
        "Football": "/static/images/hero-stadium.png",
        "Basketball": "/static/images/sport-basketball.png",
        "Cricket": "/static/images/sport-cricket.png",
        "Tennis": "/static/images/sport-tennis.png",
        "Athletics": "/static/images/hero-stadium.png",
        "Badminton": "/static/images/sport-tennis.png",
        "Volleyball": "/static/images/sport-basketball.png",
        "Esports": "/static/images/sport-basketball.png",
    }
    return mapping.get(sport, "/static/images/hero-stadium.png")


def compute_event_rollups(event: Dict[str, Any]) -> Dict[str, Any]:
    """Attach computed capacity/sold/min_price fields to an event copy."""
    ev = dict(event)
    tiers = ev.get("tiers") or []
    total_cap = sum(int(t.get("capacity", 0)) for t in tiers)
    total_sold = sum(int(t.get("sold", 0)) for t in tiers)
    prices = [float(t.get("price", 0)) for t in tiers if float(t.get("price", 0)) >= 0]
    ev["total_capacity"] = total_cap
    ev["total_sold"] = total_sold
    ev["tickets_remaining"] = max(0, total_cap - total_sold)
    ev["sell_through_pct"] = round((total_sold / total_cap) * 100, 1) if total_cap > 0 else 0.0
    ev["min_price"] = min(prices) if prices else 0.0
    ev["max_price"] = max(prices) if prices else 0.0
    ev["banner_image"] = ev.get("banner_image") or sport_banner_for(ev.get("sport", ""))
    if ev.get("status") not in ("cancelled", "completed") and total_cap > 0 and total_sold >= total_cap:
        ev["status"] = "sold_out"
    return ev


def public_user(user: Dict[str, Any]) -> Dict[str, Any]:
    return {
        "user_id": user["user_id"],
        "name": user["name"],
        "email": user["email"],
        "role": user["role"],
        "phone": user.get("phone", ""),
        "favorite_sport": user.get("favorite_sport", "Football"),
        "sns_subscribed": bool(user.get("sns_subscribed", True)),
        "created_at": user.get("created_at", ""),
    }


def generate_ticket_code(event_id: str) -> str:
    prefix = re.sub(r"[^A-Z0-9]", "", event_id.upper())[-4:] or "SSPT"
    return f"SS-{prefix}-{secrets.token_hex(3).upper()}"


def generate_seats(tier_name: str, existing_sold: int, qty: int) -> List[str]:
    code = "".join(ch for ch in tier_name.upper() if ch.isalnum())[:3] or "GEN"
    seats = []
    for i in range(qty):
        idx = existing_sold + i + 1
        row_letter = chr(65 + ((idx - 1) // 20) % 26)
        seat_num = ((idx - 1) % 20) + 1
        seats.append(f"{code}-{row_letter}{seat_num:02d}")
    return seats


# ---------------------------------------------------------------------------
# Telemetry / Metrics Tracker (for Scalability & Performance Analysis)
# ---------------------------------------------------------------------------

class TelemetryTracker:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.total_requests = 0
        self.api_requests = 0
        self.db_reads = 0
        self.db_writes = 0
        self.sns_dispatches = 0
        self.error_count = 0
        self.api_latencies: deque = deque(maxlen=250)
        self.db_latencies: deque = deque(maxlen=250)
        self.last_db_latency_ms = 0.0

    def record_api(self, latency_ms: float, is_error: bool = False) -> None:
        with self._lock:
            self.total_requests += 1
            self.api_requests += 1
            self.api_latencies.append(round(latency_ms, 2))
            if is_error:
                self.error_count += 1

    def record_page(self) -> None:
        with self._lock:
            self.total_requests += 1

    def record_db(self, operation: str, latency_ms: float) -> None:
        with self._lock:
            if operation == "read":
                self.db_reads += 1
            else:
                self.db_writes += 1
            self.last_db_latency_ms = round(latency_ms, 2)
            self.db_latencies.append(round(latency_ms, 2))

    def record_sns(self) -> None:
        with self._lock:
            self.sns_dispatches += 1

    def snapshot(self) -> Dict[str, Any]:
        with self._lock:
            api_list = list(self.api_latencies)
            db_list = list(self.db_latencies)
            avg_api = round(sum(api_list) / len(api_list), 2) if api_list else 0.0
            avg_db = round(sum(db_list) / len(db_list), 2) if db_list else 0.0
            p95_db = (
                round(sorted(db_list)[min(len(db_list) - 1, int(len(db_list) * 0.95))], 2)
                if db_list
                else 0.0
            )
            return {
                "uptime_seconds": int(time.time() - START_TIME),
                "total_requests": self.total_requests,
                "api_requests": self.api_requests,
                "db_reads": self.db_reads,
                "db_writes": self.db_writes,
                "sns_dispatches": self.sns_dispatches,
                "error_count": self.error_count,
                "avg_api_latency_ms": avg_api,
                "avg_db_latency_ms": avg_db,
                "p95_db_latency_ms": p95_db,
                "last_db_latency_ms": self.last_db_latency_ms,
                "recent_db_latencies": db_list[-20:],
            }


telemetry = TelemetryTracker()


# ---------------------------------------------------------------------------
# Seed Data for Local Demo Mode (Domain-specific to SportSphere)
# ---------------------------------------------------------------------------

def build_seed_data() -> Dict[str, Any]:
    now = utc_now_iso()
    users = [
        {
            "user_id": "USR-ADMIN-001",
            "name": "Maya Kapoor",
            "email": "admin@sportsphere.io",
            "password_hash": generate_password_hash("Admin@2026"),
            "role": "organizer",
            "phone": "+1-555-0101",
            "favorite_sport": "Football",
            "sns_subscribed": True,
            "created_at": "2026-11-01T08:00:00Z",
        },
        {
            "user_id": "USR-FAN-002",
            "name": "Liam Chen",
            "email": "fan@sportsphere.io",
            "password_hash": generate_password_hash("Fan@2026"),
            "role": "spectator",
            "phone": "+1-555-0148",
            "favorite_sport": "Basketball",
            "sns_subscribed": True,
            "created_at": "2026-11-05T11:30:00Z",
        },
        {
            "user_id": "USR-ATH-003",
            "name": "Aarav Nair",
            "email": "captain@sportsphere.io",
            "password_hash": generate_password_hash("Athlete@2026"),
            "role": "athlete",
            "phone": "+1-555-0192",
            "favorite_sport": "Cricket",
            "sns_subscribed": True,
            "created_at": "2026-11-09T14:15:00Z",
        },
    ]

    events = [
        {
            "event_id": "EVT-2026-001",
            "title": "Champions Premier Derby: Apex FC vs Metro United",
            "sport": "Football",
            "league": "Premier Continental Cup",
            "venue": "Aurora National Stadium",
            "city": "Austin",
            "event_date": "2026-12-28",
            "start_time": "19:30",
            "status": "upcoming",
            "teams": "Apex FC vs Metro United",
            "featured": True,
            "registration_open": False,
            "registration_fee": 0,
            "banner_image": "/static/images/hero-stadium.png",
            "description": (
                "Under the floodlights at Aurora National Stadium, two unbeaten rivals collide "
                "for the Continental Cup knockout crown. Experience 4K stadium replays, live "
                "tactical fan zones, and instant digital gate entry powered by SportSphere."
            ),
            "organizer_id": "USR-ADMIN-001",
            "tiers": [
                {
                    "tier_id": "GEN",
                    "name": "Upper Bowl General",
                    "price": 35.0,
                    "capacity": 400,
                    "sold": 298,
                    "perks": "Mobile QR gate entry, stadium concourse access",
                },
                {
                    "tier_id": "CLB",
                    "name": "Emerald Club Deck",
                    "price": 95.0,
                    "capacity": 160,
                    "sold": 112,
                    "perks": "Midfield sightline, lounge access, express security lane",
                },
                {
                    "tier_id": "VIP",
                    "name": "Pitchside Hospitality VIP",
                    "price": 240.0,
                    "capacity": 50,
                    "sold": 38,
                    "perks": "Front-row pitchside seats, hospitality suite, match kit",
                },
            ],
            "created_at": "2026-11-10T09:00:00Z",
            "updated_at": now,
        },
        {
            "event_id": "EVT-2026-002",
            "title": "Skyline Hoops Finals: Harbor Hawks vs Sierra Pulse",
            "sport": "Basketball",
            "league": "Pro Arena Series",
            "venue": "Velocity Dome Arena",
            "city": "Chicago",
            "event_date": "2026-12-23",
            "start_time": "20:00",
            "status": "live",
            "teams": "Harbor Hawks vs Sierra Pulse",
            "featured": True,
            "registration_open": False,
            "registration_fee": 0,
            "banner_image": "/static/images/sport-basketball.png",
            "description": (
                "Game 5 of the Pro Arena Finals tips off tonight. High-tempo hardwood action, "
                "halftime laser showcase, and live SNS score alerts straight to ticket holders."
            ),
            "organizer_id": "USR-ADMIN-001",
            "tiers": [
                {
                    "tier_id": "GEN",
                    "name": "Arena Balcony",
                    "price": 45.0,
                    "capacity": 300,
                    "sold": 254,
                    "perks": "Full arena view, digital pass entry",
                },
                {
                    "tier_id": "LOW",
                    "name": "Lower Bowl Sideline",
                    "price": 120.0,
                    "capacity": 120,
                    "sold": 96,
                    "perks": "Close sideline seats, fan zone voucher",
                },
                {
                    "tier_id": "CRT",
                    "name": "Courtside Executive",
                    "price": 320.0,
                    "capacity": 24,
                    "sold": 20,
                    "perks": "Baseline floor seats, valet parking, VIP dining",
                },
            ],
            "created_at": "2026-11-12T10:30:00Z",
            "updated_at": now,
        },
        {
            "event_id": "EVT-2026-003",
            "title": "Twilight T20 Super Clash: Royal Strikers vs Coastal Titans",
            "sport": "Cricket",
            "league": "Global T20 Invitational",
            "venue": "Horizon Oval Ground",
            "city": "San Jose",
            "event_date": "2027-01-04",
            "start_time": "17:00",
            "status": "upcoming",
            "teams": "Royal Strikers vs Coastal Titans",
            "featured": True,
            "registration_open": True,
            "registration_fee": 150.0,
            "banner_image": "/static/images/sport-cricket.png",
            "description": (
                "High-voltage twilight T20 showdown plus an open regional club curtain-raiser. "
                "Teams can register directly through the SportSphere Athlete Portal."
            ),
            "organizer_id": "USR-ADMIN-001",
            "tiers": [
                {
                    "tier_id": "GEN",
                    "name": "East Stand General",
                    "price": 25.0,
                    "capacity": 500,
                    "sold": 310,
                    "perks": "Classic pavilion seating, live commentary stream",
                },
                {
                    "tier_id": "PAV",
                    "name": "Members Pavilion",
                    "price": 75.0,
                    "capacity": 150,
                    "sold": 88,
                    "perks": "Shaded sightscreen seats, beverage voucher",
                },
                {
                    "tier_id": "SKY",
                    "name": "Sky Box Suite",
                    "price": 190.0,
                    "capacity": 40,
                    "sold": 22,
                    "perks": "Elevated AC suite, buffet hospitality, priority gate",
                },
            ],
            "created_at": "2026-11-15T12:00:00Z",
            "updated_at": now,
        },
        {
            "event_id": "EVT-2026-004",
            "title": "Pacific Open Night Session: Quarterfinals",
            "sport": "Tennis",
            "league": "International Hardcourt Tour",
            "venue": "Cobalt Centre Court",
            "city": "Seattle",
            "event_date": "2027-01-11",
            "start_time": "18:30",
            "status": "upcoming",
            "teams": "Top 8 Singles Draw",
            "featured": True,
            "registration_open": True,
            "registration_fee": 85.0,
            "banner_image": "/static/images/sport-tennis.png",
            "description": (
                "Back-to-back floodlit quarterfinal matches on the signature blue hardcourt. "
                "Includes access to outer practice courts and amateur doubles entry slots."
            ),
            "organizer_id": "USR-ADMIN-001",
            "tiers": [
                {
                    "tier_id": "GEN",
                    "name": "Promenade Tier",
                    "price": 40.0,
                    "capacity": 280,
                    "sold": 144,
                    "perks": "Centre Court + Outer Courts ground pass",
                },
                {
                    "tier_id": "BAS",
                    "name": "Baseline Club",
                    "price": 110.0,
                    "capacity": 90,
                    "sold": 51,
                    "perks": "End-line precision view, player walkway access",
                },
                {
                    "tier_id": "BOX",
                    "name": "Champions Box",
                    "price": 265.0,
                    "capacity": 20,
                    "sold": 12,
                    "perks": "Reserved court-level box, gourmet lounge",
                },
            ],
            "created_at": "2026-11-18T14:20:00Z",
            "updated_at": now,
        },
        {
            "event_id": "EVT-2026-005",
            "title": "Metro City Half Marathon & Relay Open",
            "sport": "Athletics",
            "league": "National Road Circuit",
            "venue": "Riverfront Athletic Park",
            "city": "Denver",
            "event_date": "2027-01-22",
            "start_time": "06:30",
            "status": "upcoming",
            "teams": "Open Individual & 4x5K Club Relay",
            "featured": False,
            "registration_open": True,
            "registration_fee": 45.0,
            "banner_image": "/static/images/hero-stadium.png",
            "description": (
                "Certified fast-course half marathon and spectator cheer festival. Register your "
                "running club or reserve grandstand finish-line passes with live split alerts."
            ),
            "organizer_id": "USR-ADMIN-001",
            "tiers": [
                {
                    "tier_id": "GEN",
                    "name": "Finish Line Spectator",
                    "price": 15.0,
                    "capacity": 350,
                    "sold": 120,
                    "perks": "Finish chute grandstand, festival expo entry",
                },
                {
                    "tier_id": "VIP",
                    "name": "Warm-Up Zone Pass",
                    "price": 55.0,
                    "capacity": 80,
                    "sold": 34,
                    "perks": "VIP hospitality tent, recovery lounge view",
                },
            ],
            "created_at": "2026-11-20T08:45:00Z",
            "updated_at": now,
        },
        {
            "event_id": "EVT-2026-006",
            "title": "Intercollegiate 7v7 Football Cup",
            "sport": "Football",
            "league": "Campus Champions League",
            "venue": "Northgate Sports Complex",
            "city": "Boston",
            "event_date": "2027-01-29",
            "start_time": "10:00",
            "status": "upcoming",
            "teams": "16 University Squads",
            "featured": False,
            "registration_open": True,
            "registration_fee": 120.0,
            "banner_image": "/static/images/hero-stadium.png",
            "description": (
                "Knockout collegiate 7v7 tournament featuring live referee stats, scout seating, "
                "and instant match schedule updates over Amazon SNS."
            ),
            "organizer_id": "USR-ADMIN-001",
            "tiers": [
                {
                    "tier_id": "GEN",
                    "name": "Sideline Day Pass",
                    "price": 18.0,
                    "capacity": 250,
                    "sold": 92,
                    "perks": "All-day access across pitches 1–4",
                },
                {
                    "tier_id": "SCT",
                    "name": "Analyst & Scout Terrace",
                    "price": 65.0,
                    "capacity": 40,
                    "sold": 19,
                    "perks": "Elevated camera deck, power outlets, Wi-Fi",
                },
            ],
            "created_at": "2026-11-22T16:10:00Z",
            "updated_at": now,
        },
        {
            "event_id": "EVT-2026-007",
            "title": "Arena Esports Masters: Tactical Showdown",
            "sport": "Esports",
            "league": "Global Cyber Arena",
            "venue": "Pulse Expo Hall B",
            "city": "Los Angeles",
            "event_date": "2027-02-06",
            "start_time": "15:00",
            "status": "upcoming",
            "teams": "Nova Five vs Iron Circuit",
            "featured": False,
            "registration_open": True,
            "registration_fee": 60.0,
            "banner_image": "/static/images/sport-basketball.png",
            "description": (
                "LAN grand finals featuring stage-side roaring crowds, player meet-and-greets, "
                "and low-latency broadcast screens."
            ),
            "organizer_id": "USR-ADMIN-001",
            "tiers": [
                {
                    "tier_id": "GEN",
                    "name": "Main Floor Pass",
                    "price": 30.0,
                    "capacity": 220,
                    "sold": 186,
                    "perks": "LAN stage access, swag wristband",
                },
                {
                    "tier_id": "VIP",
                    "name": "Pro Meet & Greet VIP",
                    "price": 115.0,
                    "capacity": 35,
                    "sold": 35,
                    "perks": "Signed poster, front-section seating, backstage tour",
                },
            ],
            "created_at": "2026-11-25T13:00:00Z",
            "updated_at": now,
        },
        {
            "event_id": "EVT-2026-008",
            "title": "National Indoor Badminton Grand Prix",
            "sport": "Badminton",
            "league": "Federation Pro Tour",
            "venue": "Silverwing Indoor Court",
            "city": "Atlanta",
            "event_date": "2026-12-10",
            "start_time": "14:00",
            "status": "completed",
            "teams": "Men's & Women's Singles Finals",
            "featured": False,
            "registration_open": False,
            "registration_fee": 0,
            "banner_image": "/static/images/sport-tennis.png",
            "description": (
                "Concluded championship weekend featuring record rally speeds and packed "
                "courtside bleachers managed smoothly through SportSphere."
            ),
            "organizer_id": "USR-ADMIN-001",
            "tiers": [
                {
                    "tier_id": "GEN",
                    "name": "Gallery Seating",
                    "price": 22.0,
                    "capacity": 180,
                    "sold": 180,
                    "perks": "Full finals access",
                },
                {
                    "tier_id": "VIP",
                    "name": "Courtside Row A",
                    "price": 70.0,
                    "capacity": 30,
                    "sold": 30,
                    "perks": "Prime smash-line view, hospitality pass",
                },
            ],
            "created_at": "2026-10-15T09:00:00Z",
            "updated_at": "2026-12-11T00:00:00Z",
        },
    ]

    bookings = [
        {
            "booking_id": "TKT-2026-1001",
            "user_id": "USR-FAN-002",
            "event_id": "EVT-2026-001",
            "event_title": "Champions Premier Derby: Apex FC vs Metro United",
            "sport": "Football",
            "venue": "Aurora National Stadium",
            "city": "Austin",
            "event_date": "2026-12-28",
            "start_time": "19:30",
            "attendee_name": "Liam Chen",
            "attendee_email": "fan@sportsphere.io",
            "attendee_phone": "+1-555-0148",
            "tier_id": "CLB",
            "tier_name": "Emerald Club Deck",
            "quantity": 2,
            "unit_price": 95.0,
            "service_fee": 9.5,
            "total_amount": 199.5,
            "seat_numbers": ["CLB-F11", "CLB-F12"],
            "ticket_code": "SS-0001-A94F2C",
            "status": "confirmed",
            "created_at": "2026-12-15T14:22:00Z",
            "updated_at": "2026-12-15T14:22:00Z",
        },
        {
            "booking_id": "TKT-2026-1002",
            "user_id": "USR-FAN-002",
            "event_id": "EVT-2026-002",
            "event_title": "Skyline Hoops Finals: Harbor Hawks vs Sierra Pulse",
            "sport": "Basketball",
            "venue": "Velocity Dome Arena",
            "city": "Chicago",
            "event_date": "2026-12-23",
            "start_time": "20:00",
            "attendee_name": "Liam Chen",
            "attendee_email": "fan@sportsphere.io",
            "attendee_phone": "+1-555-0148",
            "tier_id": "LOW",
            "tier_name": "Lower Bowl Sideline",
            "quantity": 1,
            "unit_price": 120.0,
            "service_fee": 6.0,
            "total_amount": 126.0,
            "seat_numbers": ["LOW-E16"],
            "ticket_code": "SS-0002-7C31B8",
            "status": "confirmed",
            "created_at": "2026-12-18T19:05:00Z",
            "updated_at": "2026-12-18T19:05:00Z",
        },
        {
            "booking_id": "TKT-2026-1003",
            "user_id": "USR-ATH-003",
            "event_id": "EVT-2026-003",
            "event_title": "Twilight T20 Super Clash: Royal Strikers vs Coastal Titans",
            "sport": "Cricket",
            "venue": "Horizon Oval Ground",
            "city": "San Jose",
            "event_date": "2027-01-04",
            "start_time": "17:00",
            "attendee_name": "Aarav Nair",
            "attendee_email": "captain@sportsphere.io",
            "attendee_phone": "+1-555-0192",
            "tier_id": "PAV",
            "tier_name": "Members Pavilion",
            "quantity": 3,
            "unit_price": 75.0,
            "service_fee": 11.25,
            "total_amount": 236.25,
            "seat_numbers": ["PAV-E06", "PAV-E07", "PAV-E08"],
            "ticket_code": "SS-0003-D2E810",
            "status": "confirmed",
            "created_at": "2026-12-19T10:15:00Z",
            "updated_at": "2026-12-19T10:15:00Z",
        },
    ]

    registrations = [
        {
            "registration_id": "REG-2026-2001",
            "event_id": "EVT-2026-003",
            "event_title": "Twilight T20 Super Clash: Royal Strikers vs Coastal Titans",
            "user_id": "USR-ATH-003",
            "team_name": "Bay Area Thunder XI",
            "captain_name": "Aarav Nair",
            "email": "captain@sportsphere.io",
            "phone": "+1-555-0192",
            "sport": "Cricket",
            "category": "Pro",
            "roster_size": 15,
            "notes": "Confirmed squad jerseys and medical clearance ready.",
            "fee_amount": 150.0,
            "status": "approved",
            "created_at": "2026-12-14T16:40:00Z",
            "updated_at": "2026-12-16T09:10:00Z",
        },
        {
            "registration_id": "REG-2026-2002",
            "event_id": "EVT-2026-006",
            "event_title": "Intercollegiate 7v7 Football Cup",
            "user_id": "USR-ATH-003",
            "team_name": "Metro Tech Strikers",
            "captain_name": "Aarav Nair",
            "email": "captain@sportsphere.io",
            "phone": "+1-555-0192",
            "sport": "Football",
            "category": "Collegiate",
            "roster_size": 11,
            "notes": "Requesting morning kickoff slot for travel team.",
            "fee_amount": 120.0,
            "status": "pending",
            "created_at": "2026-12-20T12:00:00Z",
            "updated_at": "2026-12-20T12:00:00Z",
        },
        {
            "registration_id": "REG-2026-2003",
            "event_id": "EVT-2026-005",
            "event_title": "Metro City Half Marathon & Relay Open",
            "user_id": "USR-FAN-002",
            "team_name": "CloudRunners 4x5K",
            "captain_name": "Liam Chen",
            "email": "fan@sportsphere.io",
            "phone": "+1-555-0148",
            "sport": "Athletics",
            "category": "Amateur",
            "roster_size": 4,
            "notes": "Corporate relay squad — Wave B pacing.",
            "fee_amount": 45.0,
            "status": "approved",
            "created_at": "2026-12-17T08:15:00Z",
            "updated_at": "2026-12-18T11:30:00Z",
        },
    ]

    notifications = [
        {
            "notification_id": "NTF-2026-3001",
            "event_type": "booking_confirmed",
            "recipient": "fan@sportsphere.io",
            "subject": "Ticket Confirmed: Champions Premier Derby (TKT-2026-1001)",
            "message": "2x Emerald Club Deck seats [CLB-F11, CLB-F12] confirmed for Aurora National Stadium. Code: SS-0001-A94F2C.",
            "event_id": "EVT-2026-001",
            "channel": "LOCAL_SNS_SIM",
            "status": "simulated",
            "aws_message_id": "",
            "created_at": "2026-12-15T14:22:02Z",
        },
        {
            "notification_id": "NTF-2026-3002",
            "event_type": "registration_status",
            "recipient": "captain@sportsphere.io",
            "subject": "Squad Approved: Bay Area Thunder XI",
            "message": "Your registration REG-2026-2001 for Twilight T20 Super Clash has been APPROVED by the organizer.",
            "event_id": "EVT-2026-003",
            "channel": "LOCAL_SNS_SIM",
            "status": "simulated",
            "aws_message_id": "",
            "created_at": "2026-12-16T09:10:05Z",
        },
        {
            "notification_id": "NTF-2026-3003",
            "event_type": "match_alert",
            "recipient": "all@sportsphere.io",
            "subject": "LIVE NOW: Skyline Hoops Finals Game 5",
            "message": "Gates open at Velocity Dome Arena. Show your SportSphere digital QR pass at South & West Express lanes.",
            "event_id": "EVT-2026-002",
            "channel": "LOCAL_SNS_SIM",
            "status": "simulated",
            "aws_message_id": "",
            "created_at": "2026-12-23T04:00:00Z",
        },
    ]

    return {
        "meta": {"schema_version": "1.0", "seeded_at": now, "platform": "SportSphere"},
        "users": users,
        "events": events,
        "bookings": bookings,
        "registrations": registrations,
        "notifications": notifications,
        "subscriptions": [
            {"email": "fan@sportsphere.io", "sport": "All Sports", "created_at": "2026-11-05T11:30:00Z"},
            {"email": "captain@sportsphere.io", "sport": "Cricket", "created_at": "2026-11-09T14:15:00Z"},
        ],
    }


# ---------------------------------------------------------------------------
# Unified Data Store: AWS DynamoDB + SNS  vs  Persistent Local JSON Demo Mode
# ---------------------------------------------------------------------------

class SportSphereStore:
    def __init__(self) -> None:
        self._lock = threading.RLock()
        self.mode = "local"  # "aws" or "local"
        self.mode_reason = "Local demo mode active (persistent JSON store)."
        self.aws_error: Optional[str] = None
        self.iam_auth_method = "none"
        self.sns_ready = False
        self.dynamodb = None
        self.sns = None
        self.tables: Dict[str, Any] = {}

        self._ensure_local_db()
        self._initialize_backend()

    def _ensure_local_db(self) -> None:
        with self._lock:
            if not LOCAL_DB_PATH.exists():
                seed = build_seed_data()
                self._write_local_unlocked(seed)
                logger.info("Initialized persistent local demo data at %s", LOCAL_DB_PATH)
            else:
                try:
                    data = self._read_local_unlocked()
                    required = ["users", "events", "bookings", "registrations", "notifications"]
                    if not all(isinstance(data.get(k), list) for k in required):
                        raise ValueError("Missing required keys in local JSON store")
                except Exception as exc:
                    logger.warning("Local demo store invalid (%s); regenerating seed file.", exc)
                    self._write_local_unlocked(build_seed_data())

    def _read_local_unlocked(self) -> Dict[str, Any]:
        with open(LOCAL_DB_PATH, "r", encoding="utf-8") as f:
            return json.load(f)

    def _write_local_unlocked(self, data: Dict[str, Any]) -> None:
        tmp_path = LOCAL_DB_PATH.with_suffix(".tmp")
        with open(tmp_path, "w", encoding="utf-8") as f:
            json.dump(data, f, indent=2)
        os.replace(tmp_path, LOCAL_DB_PATH)

    def _initialize_backend(self) -> None:
        if APP_MODE_CONFIG == "local":
            self.mode = "local"
            self.mode_reason = "APP_MODE=local — running on persistent local demo store."
            return

        if not BOTO3_AVAILABLE:
            self.mode = "local"
            self.aws_error = "boto3 package is not installed."
            self.mode_reason = "Fallback to Local Demo Mode (boto3 unavailable)."
            return

        # Check AWS default credential chain with fast timeouts so local startup never stalls.
        try:
            session_aws = boto3.Session(region_name=AWS_REGION)
            creds = session_aws.get_credentials()
            if creds is None:
                raise NoCredentialsError()

            frozen = creds.get_frozen_credentials()
            if not frozen or not frozen.access_key:
                raise NoCredentialsError()

            self.iam_auth_method = getattr(creds, "method", "default-credential-chain")

            cfg = BotoConfig(
                region_name=AWS_REGION,
                connect_timeout=2,
                read_timeout=3,
                retries={"max_attempts": 1},
            )
            ddb = session_aws.resource("dynamodb", config=cfg)
            events_tbl = ddb.Table(EVENTS_TABLE)
            events_tbl.load()  # Verifies table exists & IAM allows DescribeTable

            self.dynamodb = ddb
            self.tables = {
                "events": ddb.Table(EVENTS_TABLE),
                "bookings": ddb.Table(BOOKINGS_TABLE),
                "registrations": ddb.Table(REGISTRATIONS_TABLE),
                "users": ddb.Table(USERS_TABLE),
                "notifications": ddb.Table(NOTIFICATIONS_TABLE),
            }
            self.sns = session_aws.client("sns", config=cfg)
            self.sns_ready = bool(SNS_TOPIC_ARN)
            self.mode = "aws"
            self.aws_error = None
            self.mode_reason = (
                f"Connected to Amazon DynamoDB in {AWS_REGION} via {self.iam_auth_method}."
            )
            logger.info(self.mode_reason)
        except (NoCredentialsError, PartialCredentialsError):
            self.mode = "local"
            self.aws_error = "No AWS credentials/IAM instance profile detected in environment."
            self.mode_reason = "Local Demo Mode active (no AWS credentials detected)."
            logger.info(self.mode_reason)
        except ClientError as exc:
            code = exc.response.get("Error", {}).get("Code", "ClientError")
            self.mode = "local"
            self.aws_error = f"AWS {code}: {exc.response.get('Error', {}).get('Message', str(exc))}"
            self.mode_reason = f"Local Demo Mode active (AWS unavailable: {code})."
            logger.warning(self.mode_reason)
        except (BotoCoreError, Exception) as exc:
            self.mode = "local"
            self.aws_error = f"AWS connectivity check failed: {exc}"
            self.mode_reason = "Local Demo Mode active (AWS unreachable)."
            logger.warning(self.mode_reason)

    # --- Status ---
    def status(self) -> Dict[str, Any]:
        masked_arn = ""
        if SNS_TOPIC_ARN:
            parts = SNS_TOPIC_ARN.split(":")
            if len(parts) >= 6:
                acct = parts[4]
                parts[4] = f"{acct[:2]}****{acct[-2:]}" if len(acct) >= 6 else "****"
                masked_arn = ":".join(parts)
            else:
                masked_arn = "configured"
        return {
            "mode": self.mode,
            "configured_app_mode": APP_MODE_CONFIG,
            "mode_reason": self.mode_reason,
            "aws_region": AWS_REGION,
            "boto3_installed": BOTO3_AVAILABLE,
            "iam_auth_method": self.iam_auth_method,
            "aws_error": self.aws_error,
            "local_store_path": "instance/demo_data.json",
            "tables": {
                "events": EVENTS_TABLE,
                "bookings": BOOKINGS_TABLE,
                "registrations": REGISTRATIONS_TABLE,
                "users": USERS_TABLE,
                "notifications": NOTIFICATIONS_TABLE,
            },
            "sns": {
                "configured": bool(SNS_TOPIC_ARN),
                "active_mode": "SNS" if (self.mode == "aws" and self.sns_ready) else "LOCAL_SNS_SIM",
                "topic_arn_masked": masked_arn or "Not configured (simulated locally)",
            },
            "metrics": telemetry.snapshot(),
        }

    # --- Users ---
    def get_user_by_email(self, email: str) -> Optional[Dict[str, Any]]:
        email_n = email.strip().lower()
        t0 = time.perf_counter()
        if self.mode == "aws":
            resp = self.tables["users"].get_item(Key={"email": email_n})
            telemetry.record_db("read", (time.perf_counter() - t0) * 1000)
            item = resp.get("Item")
            return from_dynamodb_safe(item) if item else None
        with self._lock:
            data = self._read_local_unlocked()
            telemetry.record_db("read", (time.perf_counter() - t0) * 1000)
            return next((u for u in data["users"] if u["email"].lower() == email_n), None)

    def create_user(self, user: Dict[str, Any]) -> Dict[str, Any]:
        user["email"] = user["email"].strip().lower()
        t0 = time.perf_counter()
        if self.mode == "aws":
            self.tables["users"].put_item(
                Item=to_dynamodb_safe(user),
                ConditionExpression="attribute_not_exists(email)",
            )
            telemetry.record_db("write", (time.perf_counter() - t0) * 1000)
            return user
        with self._lock:
            data = self._read_local_unlocked()
            if any(u["email"].lower() == user["email"] for u in data["users"]):
                raise ValueError("An account with this email already exists.")
            data["users"].append(user)
            self._write_local_unlocked(data)
            telemetry.record_db("write", (time.perf_counter() - t0) * 1000)
            return user

    def count_users(self) -> int:
        t0 = time.perf_counter()
        if self.mode == "aws":
            resp = self.tables["users"].scan(Select="COUNT")
            telemetry.record_db("read", (time.perf_counter() - t0) * 1000)
            return int(resp.get("Count", 0))
        with self._lock:
            data = self._read_local_unlocked()
            telemetry.record_db("read", (time.perf_counter() - t0) * 1000)
            return len(data["users"])

    # --- Events ---
    def list_events(self) -> List[Dict[str, Any]]:
        t0 = time.perf_counter()
        if self.mode == "aws":
            items: List[Dict[str, Any]] = []
            resp = self.tables["events"].scan()
            items.extend(resp.get("Items", []))
            while "LastEvaluatedKey" in resp:
                resp = self.tables["events"].scan(ExclusiveStartKey=resp["LastEvaluatedKey"])
                items.extend(resp.get("Items", []))
            telemetry.record_db("read", (time.perf_counter() - t0) * 1000)
            return [compute_event_rollups(from_dynamodb_safe(i)) for i in items]
        with self._lock:
            data = self._read_local_unlocked()
            telemetry.record_db("read", (time.perf_counter() - t0) * 1000)
            return [compute_event_rollups(e) for e in data["events"]]

    def get_event(self, event_id: str) -> Optional[Dict[str, Any]]:
        t0 = time.perf_counter()
        if self.mode == "aws":
            resp = self.tables["events"].get_item(Key={"event_id": event_id})
            telemetry.record_db("read", (time.perf_counter() - t0) * 1000)
            item = resp.get("Item")
            return compute_event_rollups(from_dynamodb_safe(item)) if item else None
        with self._lock:
            data = self._read_local_unlocked()
            telemetry.record_db("read", (time.perf_counter() - t0) * 1000)
            ev = next((e for e in data["events"] if e["event_id"] == event_id), None)
            return compute_event_rollups(ev) if ev else None

    def put_event(self, event: Dict[str, Any]) -> Dict[str, Any]:
        # Strip computed fields before persistence
        stored = {
            k: v
            for k, v in event.items()
            if k not in ("total_capacity", "total_sold", "tickets_remaining", "sell_through_pct", "min_price", "max_price")
        }
        t0 = time.perf_counter()
        if self.mode == "aws":
            self.tables["events"].put_item(Item=to_dynamodb_safe(stored))
            telemetry.record_db("write", (time.perf_counter() - t0) * 1000)
            return compute_event_rollups(stored)
        with self._lock:
            data = self._read_local_unlocked()
            idx = next((i for i, e in enumerate(data["events"]) if e["event_id"] == stored["event_id"]), None)
            if idx is None:
                data["events"].insert(0, stored)
            else:
                data["events"][idx] = stored
            self._write_local_unlocked(data)
            telemetry.record_db("write", (time.perf_counter() - t0) * 1000)
            return compute_event_rollups(stored)

    def delete_event(self, event_id: str) -> bool:
        t0 = time.perf_counter()
        if self.mode == "aws":
            resp = self.tables["events"].delete_item(
                Key={"event_id": event_id}, ReturnValues="ALL_OLD"
            )
            telemetry.record_db("write", (time.perf_counter() - t0) * 1000)
            return bool(resp.get("Attributes"))
        with self._lock:
            data = self._read_local_unlocked()
            before = len(data["events"])
            data["events"] = [e for e in data["events"] if e["event_id"] != event_id]
            if len(data["events"]) == before:
                telemetry.record_db("write", (time.perf_counter() - t0) * 1000)
                return False
            self._write_local_unlocked(data)
            telemetry.record_db("write", (time.perf_counter() - t0) * 1000)
            return True

    # --- Bookings (atomic inventory update in Local Mode; safe update in AWS Mode) ---
    def list_bookings(self, user_id: Optional[str] = None) -> List[Dict[str, Any]]:
        t0 = time.perf_counter()
        if self.mode == "aws":
            if user_id:
                from boto3.dynamodb.conditions import Key

                resp = self.tables["bookings"].query(
                    KeyConditionExpression=Key("user_id").eq(user_id)
                )
                items = resp.get("Items", [])
            else:
                items = self.tables["bookings"].scan().get("Items", [])
            telemetry.record_db("read", (time.perf_counter() - t0) * 1000)
            parsed = [from_dynamodb_safe(i) for i in items]
            return sorted(parsed, key=lambda b: b.get("created_at", ""), reverse=True)
        with self._lock:
            data = self._read_local_unlocked()
            telemetry.record_db("read", (time.perf_counter() - t0) * 1000)
            items = data["bookings"]
            if user_id:
                items = [b for b in items if b["user_id"] == user_id]
            return sorted(items, key=lambda b: b.get("created_at", ""), reverse=True)

    def get_booking(self, booking_id: str, user_id: Optional[str] = None) -> Optional[Dict[str, Any]]:
        bookings = self.list_bookings(user_id=user_id)
        return next((b for b in bookings if b["booking_id"] == booking_id), None)

    def create_booking_atomic(
        self,
        event_id: str,
        tier_id: str,
        quantity: int,
        user_id: str,
        attendee_name: str,
        attendee_email: str,
        attendee_phone: str,
    ) -> Dict[str, Any]:
        t0 = time.perf_counter()
        now = utc_now_iso()

        if self.mode == "aws":
            # Read event, verify tier capacity, update event tier sold count, store booking.
            ev_resp = self.tables["events"].get_item(Key={"event_id": event_id})
            ev_item = ev_resp.get("Item")
            if not ev_item:
                raise LookupError("Event not found.")
            ev = from_dynamodb_safe(ev_item)
            if ev.get("status") in ("cancelled", "completed"):
                raise ValueError(f"Bookings are closed because this event is {ev.get('status')}.")

            tiers = ev.get("tiers", [])
            tier = next((t for t in tiers if t["tier_id"] == tier_id), None)
            if not tier:
                raise LookupError("Selected ticket tier not found.")
            available = int(tier["capacity"]) - int(tier.get("sold", 0))
            if quantity > available:
                raise ValueError(f"Only {available} ticket(s) remaining in {tier['name']}.")

            prev_sold = int(tier.get("sold", 0))
            tier["sold"] = prev_sold + quantity
            ev["updated_at"] = now
            self.tables["events"].put_item(
                Item=to_dynamodb_safe(ev),
                ConditionExpression="updated_at = :old_ts OR attribute_not_exists(updated_at)",
                ExpressionAttributeValues={":old_ts": ev_item.get("updated_at", now)},
            ) if ev_item.get("updated_at") else self.tables["events"].put_item(
                Item=to_dynamodb_safe(ev)
            )

            unit_price = round(float(tier["price"]), 2)
            subtotal = round(unit_price * quantity, 2)
            service_fee = round(subtotal * SERVICE_FEE_RATE, 2)
            total_amount = round(subtotal + service_fee, 2)
            booking = {
                "booking_id": f"TKT-{datetime.now().year}-{secrets.randbelow(9000) + 1000}",
                "user_id": user_id,
                "event_id": event_id,
                "event_title": ev["title"],
                "sport": ev["sport"],
                "venue": ev["venue"],
                "city": ev["city"],
                "event_date": ev["event_date"],
                "start_time": ev["start_time"],
                "attendee_name": attendee_name,
                "attendee_email": attendee_email,
                "attendee_phone": attendee_phone,
                "tier_id": tier_id,
                "tier_name": tier["name"],
                "quantity": quantity,
                "unit_price": unit_price,
                "service_fee": service_fee,
                "total_amount": total_amount,
                "seat_numbers": generate_seats(tier["name"], prev_sold, quantity),
                "ticket_code": generate_ticket_code(event_id),
                "status": "confirmed",
                "created_at": now,
                "updated_at": now,
            }
            self.tables["bookings"].put_item(Item=to_dynamodb_safe(booking))
            telemetry.record_db("write", (time.perf_counter() - t0) * 1000)
            return booking

        # Local Demo Mode (locked atomic read-modify-write)
        with self._lock:
            data = self._read_local_unlocked()
            ev = next((e for e in data["events"] if e["event_id"] == event_id), None)
            if not ev:
                raise LookupError("Event not found.")
            if ev.get("status") in ("cancelled", "completed"):
                raise ValueError(f"Bookings are closed because this event is {ev.get('status')}.")

            tier = next((t for t in ev.get("tiers", []) if t["tier_id"] == tier_id), None)
            if not tier:
                raise LookupError("Selected ticket tier not found.")
            prev_sold = int(tier.get("sold", 0))
            available = int(tier["capacity"]) - prev_sold
            if quantity > available:
                raise ValueError(f"Only {available} ticket(s) remaining in {tier['name']}.")

            tier["sold"] = prev_sold + quantity
            ev["updated_at"] = now
            all_cap = sum(int(t["capacity"]) for t in ev["tiers"])
            all_sold = sum(int(t.get("sold", 0)) for t in ev["tiers"])
            if all_cap > 0 and all_sold >= all_cap:
                ev["status"] = "sold_out"

            unit_price = round(float(tier["price"]), 2)
            subtotal = round(unit_price * quantity, 2)
            service_fee = round(subtotal * SERVICE_FEE_RATE, 2)
            total_amount = round(subtotal + service_fee, 2)
            booking = {
                "booking_id": f"TKT-{datetime.now().year}-{secrets.randbelow(9000) + 1000}",
                "user_id": user_id,
                "event_id": event_id,
                "event_title": ev["title"],
                "sport": ev["sport"],
                "venue": ev["venue"],
                "city": ev["city"],
                "event_date": ev["event_date"],
                "start_time": ev["start_time"],
                "attendee_name": attendee_name,
                "attendee_email": attendee_email,
                "attendee_phone": attendee_phone,
                "tier_id": tier_id,
                "tier_name": tier["name"],
                "quantity": quantity,
                "unit_price": unit_price,
                "service_fee": service_fee,
                "total_amount": total_amount,
                "seat_numbers": generate_seats(tier["name"], prev_sold, quantity),
                "ticket_code": generate_ticket_code(event_id),
                "status": "confirmed",
                "created_at": now,
                "updated_at": now,
            }
            data["bookings"].insert(0, booking)
            self._write_local_unlocked(data)
            telemetry.record_db("write", (time.perf_counter() - t0) * 1000)
            return booking

    def update_booking_status(self, booking_id: str, owner_user_id: str, new_status: str) -> Dict[str, Any]:
        t0 = time.perf_counter()
        now = utc_now_iso()

        if self.mode == "aws":
            resp = self.tables["bookings"].get_item(
                Key={"user_id": owner_user_id, "booking_id": booking_id}
            )
            item = resp.get("Item")
            if not item:
                raise LookupError("Booking not found.")
            booking = from_dynamodb_safe(item)
            old_status = booking["status"]
            if old_status == new_status:
                return booking
            if new_status == "cancelled" and old_status == "confirmed":
                ev_resp = self.tables["events"].get_item(Key={"event_id": booking["event_id"]})
                if ev_resp.get("Item"):
                    ev = from_dynamodb_safe(ev_resp["Item"])
                    tier = next((t for t in ev.get("tiers", []) if t["tier_id"] == booking["tier_id"]), None)
                    if tier:
                        tier["sold"] = max(0, int(tier.get("sold", 0)) - int(booking["quantity"]))
                        if ev.get("status") == "sold_out":
                            ev["status"] = "upcoming"
                        ev["updated_at"] = now
                        self.tables["events"].put_item(Item=to_dynamodb_safe(ev))
            booking["status"] = new_status
            booking["updated_at"] = now
            self.tables["bookings"].put_item(Item=to_dynamodb_safe(booking))
            telemetry.record_db("write", (time.perf_counter() - t0) * 1000)
            return booking

        with self._lock:
            data = self._read_local_unlocked()
            booking = next((b for b in data["bookings"] if b["booking_id"] == booking_id), None)
            if not booking:
                raise LookupError("Booking not found.")
            old_status = booking["status"]
            if old_status == new_status:
                return booking
            if new_status == "cancelled" and old_status == "confirmed":
                ev = next((e for e in data["events"] if e["event_id"] == booking["event_id"]), None)
                if ev:
                    tier = next((t for t in ev.get("tiers", []) if t["tier_id"] == booking["tier_id"]), None)
                    if tier:
                        tier["sold"] = max(0, int(tier.get("sold", 0)) - int(booking["quantity"]))
                    if ev.get("status") == "sold_out":
                        ev["status"] = "upcoming"
                    ev["updated_at"] = now
            booking["status"] = new_status
            booking["updated_at"] = now
            self._write_local_unlocked(data)
            telemetry.record_db("write", (time.perf_counter() - t0) * 1000)
            return booking

    # --- Team / Athlete Registrations ---
    def list_registrations(self, user_id: Optional[str] = None) -> List[Dict[str, Any]]:
        t0 = time.perf_counter()
        if self.mode == "aws":
            items = [from_dynamodb_safe(i) for i in self.tables["registrations"].scan().get("Items", [])]
            telemetry.record_db("read", (time.perf_counter() - t0) * 1000)
        else:
            with self._lock:
                data = self._read_local_unlocked()
                items = list(data["registrations"])
                telemetry.record_db("read", (time.perf_counter() - t0) * 1000)
        if user_id:
            items = [r for r in items if r.get("user_id") == user_id]
        return sorted(items, key=lambda r: r.get("created_at", ""), reverse=True)

    def create_registration(self, reg: Dict[str, Any]) -> Dict[str, Any]:
        t0 = time.perf_counter()
        if self.mode == "aws":
            self.tables["registrations"].put_item(Item=to_dynamodb_safe(reg))
            telemetry.record_db("write", (time.perf_counter() - t0) * 1000)
            return reg
        with self._lock:
            data = self._read_local_unlocked()
            data["registrations"].insert(0, reg)
            self._write_local_unlocked(data)
            telemetry.record_db("write", (time.perf_counter() - t0) * 1000)
            return reg

    def update_registration_status(self, registration_id: str, new_status: str) -> Dict[str, Any]:
        t0 = time.perf_counter()
        now = utc_now_iso()
        if self.mode == "aws":
            items = self.tables["registrations"].scan().get("Items", [])
            found = next((i for i in items if i["registration_id"] == registration_id), None)
            if not found:
                raise LookupError("Registration not found.")
            reg = from_dynamodb_safe(found)
            reg["status"] = new_status
            reg["updated_at"] = now
            self.tables["registrations"].put_item(Item=to_dynamodb_safe(reg))
            telemetry.record_db("write", (time.perf_counter() - t0) * 1000)
            return reg
        with self._lock:
            data = self._read_local_unlocked()
            reg = next((r for r in data["registrations"] if r["registration_id"] == registration_id), None)
            if not reg:
                raise LookupError("Registration not found.")
            reg["status"] = new_status
            reg["updated_at"] = now
            self._write_local_unlocked(data)
            telemetry.record_db("write", (time.perf_counter() - t0) * 1000)
            return reg

    def delete_registration(self, registration_id: str) -> bool:
        t0 = time.perf_counter()
        if self.mode == "aws":
            items = self.tables["registrations"].scan().get("Items", [])
            found = next((i for i in items if i["registration_id"] == registration_id), None)
            if not found:
                telemetry.record_db("write", (time.perf_counter() - t0) * 1000)
                return False
            self.tables["registrations"].delete_item(
                Key={"event_id": found["event_id"], "registration_id": registration_id}
            )
            telemetry.record_db("write", (time.perf_counter() - t0) * 1000)
            return True
        with self._lock:
            data = self._read_local_unlocked()
            before = len(data["registrations"])
            data["registrations"] = [r for r in data["registrations"] if r["registration_id"] != registration_id]
            if len(data["registrations"]) == before:
                telemetry.record_db("write", (time.perf_counter() - t0) * 1000)
                return False
            self._write_local_unlocked(data)
            telemetry.record_db("write", (time.perf_counter() - t0) * 1000)
            return True

    # --- SNS Notifications (real AWS SNS in AWS mode, simulated locally) ---
    def publish_notification(
        self,
        event_type: str,
        recipient: str,
        subject: str,
        message: str,
        event_id: str = "",
    ) -> Dict[str, Any]:
        now = utc_now_iso()
        channel = "LOCAL_SNS_SIM"
        status = "simulated"
        aws_message_id = ""

        if self.mode == "aws" and self.sns and self.sns_ready:
            try:
                resp = self.sns.publish(
                    TopicArn=SNS_TOPIC_ARN,
                    Subject=subject[:95],
                    Message=f"[{event_type.upper()}] To: {recipient}\n\n{message}",
                    MessageAttributes={
                        "event_type": {"DataType": "String", "StringValue": event_type},
                        "recipient": {"DataType": "String", "StringValue": recipient or "broadcast"},
                    },
                )
                channel = "SNS"
                status = "published"
                aws_message_id = resp.get("MessageId", "")
            except (ClientError, BotoCoreError) as exc:
                logger.warning("SNS publish failed (%s); logging locally.", exc)
                channel = "SNS_FALLBACK"
                status = "failed"
        else:
            logger.info("[LOCAL SNS SIM] %s | To: %s | %s", event_type, recipient, subject)

        telemetry.record_sns()

        note = {
            "notification_id": f"NTF-{datetime.now().year}-{uuid.uuid4().hex[:6].upper()}",
            "event_type": event_type,
            "recipient": recipient,
            "subject": subject,
            "message": message,
            "event_id": event_id,
            "channel": channel,
            "status": status,
            "aws_message_id": aws_message_id,
            "created_at": now,
        }

        if self.mode == "aws":
            try:
                self.tables["notifications"].put_item(Item=to_dynamodb_safe(note))
            except Exception as exc:
                logger.warning("Could not persist notification log in DynamoDB: %s", exc)
        else:
            with self._lock:
                data = self._read_local_unlocked()
                data["notifications"].insert(0, note)
                data["notifications"] = data["notifications"][:120]
                self._write_local_unlocked(data)
        return note

    def list_notifications(self, limit: int = 30) -> List[Dict[str, Any]]:
        t0 = time.perf_counter()
        if self.mode == "aws":
            items = [from_dynamodb_safe(i) for i in self.tables["notifications"].scan().get("Items", [])]
            telemetry.record_db("read", (time.perf_counter() - t0) * 1000)
        else:
            with self._lock:
                data = self._read_local_unlocked()
                items = list(data["notifications"])
                telemetry.record_db("read", (time.perf_counter() - t0) * 1000)
        items.sort(key=lambda n: n.get("created_at", ""), reverse=True)
        return items[:limit]

    def add_subscription(self, email: str, sport: str = "All Sports") -> Dict[str, Any]:
        now = utc_now_iso()
        email_n = email.strip().lower()
        sub_result = {"email": email_n, "sport": sport, "created_at": now, "channel": "LOCAL_SNS_SIM"}

        if self.mode == "aws" and self.sns and self.sns_ready:
            try:
                self.sns.subscribe(
                    TopicArn=SNS_TOPIC_ARN,
                    Protocol="email",
                    Endpoint=email_n,
                )
                sub_result["channel"] = "SNS"
            except (ClientError, BotoCoreError) as exc:
                logger.warning("SNS subscribe warning: %s", exc)

        if self.mode == "local":
            with self._lock:
                data = self._read_local_unlocked()
                subs = data.setdefault("subscriptions", [])
                if not any(s["email"].lower() == email_n for s in subs):
                    subs.append({"email": email_n, "sport": sport, "created_at": now})
                    self._write_local_unlocked(data)

        self.publish_notification(
            event_type="newsletter_subscribe",
            recipient=email_n,
            subject=f"Subscribed to SportSphere Alerts ({sport})",
            message=f"{email_n} is now subscribed to real-time match reminders, ticket drops, and gate updates for {sport}.",
        )
        return sub_result


store = SportSphereStore()


# ---------------------------------------------------------------------------
# Auth & Request Lifecycle Middleware
# ---------------------------------------------------------------------------

def current_user() -> Optional[Dict[str, Any]]:
    email = session.get("user_email")
    if not email:
        return None
    user = store.get_user_by_email(email)
    if not user:
        session.clear()
        return None
    return user


def login_required(fn):
    @wraps(fn)
    def wrapper(*args, **kwargs):
        user = current_user()
        if not user:
            return jsonify({"error": "Please sign in to continue.", "code": "AUTH_REQUIRED"}), 401
        g.user = user
        return fn(*args, **kwargs)

    return wrapper


def organizer_required(fn):
    @wraps(fn)
    def wrapper(*args, **kwargs):
        user = current_user()
        if not user:
            return jsonify({"error": "Organizer sign-in required.", "code": "AUTH_REQUIRED"}), 401
        if user.get("role") != "organizer":
            return jsonify({"error": "Access denied. Organizer privileges required.", "code": "FORBIDDEN"}), 403
        g.user = user
        return fn(*args, **kwargs)

    return wrapper


@app.before_request
def before_request_timer() -> None:
    g._req_start = time.perf_counter()


@app.after_request
def after_request_metrics(response):
    elapsed_ms = (time.perf_counter() - getattr(g, "_req_start", time.perf_counter())) * 1000
    if request.path.startswith("/api/"):
        telemetry.record_api(elapsed_ms, is_error=response.status_code >= 400)
    elif not request.path.startswith("/static/"):
        telemetry.record_page()
    response.headers["X-SportSphere-Mode"] = store.mode
    response.headers["X-Response-Time-Ms"] = f"{elapsed_ms:.2f}"
    return response


@app.context_processor
def inject_globals() -> Dict[str, Any]:
    user = current_user()
    return {
        "current_user": public_user(user) if user else None,
        "app_mode": store.mode,
        "aws_region": AWS_REGION,
        "valid_sports": VALID_SPORTS,
    }


# ---------------------------------------------------------------------------
# Error Handlers
# ---------------------------------------------------------------------------

@app.errorhandler(404)
def handle_404(err):
    if request.path.startswith("/api/"):
        return jsonify({"error": "Requested API resource not found."}), 404
    return render_template("events.html", not_found_message="The page you requested was not found."), 404


@app.errorhandler(500)
def handle_500(err):
    logger.exception("Unhandled server error: %s", err)
    if request.path.startswith("/api/"):
        return jsonify({"error": "Internal server error. Please try again."}), 500
    return jsonify({"error": "Internal server error."}), 500


# ---------------------------------------------------------------------------
# HTML Page Routes
# ---------------------------------------------------------------------------

@app.route("/")
def page_home():
    events = store.list_events()
    featured = [e for e in events if e.get("featured") and e.get("status") != "completed"][:4]
    if not featured:
        featured = events[:4]
    return render_template("index.html", featured_events=featured)


@app.route("/events")
def page_events():
    return render_template("events.html")


@app.route("/events/<event_id>")
def page_event_detail(event_id: str):
    ev = store.get_event(event_id)
    if not ev:
        return redirect(url_for("page_events"))
    return render_template("event_detail.html", event=ev)


@app.route("/tickets")
def page_tickets():
    return render_template("tickets.html")


@app.route("/register-team")
def page_register_team():
    return render_template("register_team.html")


@app.route("/dashboard")
def page_dashboard():
    return render_template("dashboard.html")


@app.route("/auth")
def page_auth():
    return render_template("auth.html")


@app.route("/health")
def health_check():
    return jsonify(
        {
            "status": "healthy",
            "service": "SportSphere",
            "mode": store.mode,
            "timestamp": utc_now_iso(),
        }
    )


# ---------------------------------------------------------------------------
# API: Authentication
# ---------------------------------------------------------------------------

@app.route("/api/auth/me", methods=["GET"])
def api_auth_me():
    user = current_user()
    if not user:
        return jsonify({"authenticated": False, "user": None})
    return jsonify({"authenticated": True, "user": public_user(user)})


@app.route("/api/auth/register", methods=["POST"])
def api_auth_register():
    payload = request.get_json(silent=True) or {}
    name = sanitize_str(payload.get("name"), 100)
    email = sanitize_str(payload.get("email"), 120).lower()
    password = str(payload.get("password") or "")
    role = sanitize_str(payload.get("role", "spectator"), 20).lower()
    phone = sanitize_str(payload.get("phone"), 30)
    favorite_sport = sanitize_str(payload.get("favorite_sport", "Football"), 40)

    if len(name) < 2:
        return jsonify({"error": "Please enter your full name (at least 2 characters)."}), 400
    if not is_valid_email(email):
        return jsonify({"error": "Please enter a valid email address."}), 400
    if len(password) < 6:
        return jsonify({"error": "Password must be at least 6 characters long."}), 400
    if role not in ("spectator", "athlete"):
        role = "spectator"  # Prevent self-elevation to organizer

    user = {
        "user_id": f"USR-{uuid.uuid4().hex[:8].upper()}",
        "name": name,
        "email": email,
        "password_hash": generate_password_hash(password),
        "role": role,
        "phone": phone,
        "favorite_sport": favorite_sport if favorite_sport in VALID_SPORTS else "Football",
        "sns_subscribed": True,
        "created_at": utc_now_iso(),
    }
    try:
        store.create_user(user)
    except (ValueError, ClientError):
        return jsonify({"error": "An account with this email already exists."}), 409

    session["user_email"] = email
    session["user_id"] = user["user_id"]
    session["user_role"] = role

    store.publish_notification(
        event_type="welcome",
        recipient=email,
        subject="Welcome to SportSphere!",
        message=f"Hi {name}, your SportSphere {role} account is ready. Instant digital ticketing and SNS match alerts are enabled.",
    )
    return jsonify({"message": "Account created successfully.", "user": public_user(user)}), 201


@app.route("/api/auth/login", methods=["POST"])
def api_auth_login():
    payload = request.get_json(silent=True) or {}
    email = sanitize_str(payload.get("email"), 120).lower()
    password = str(payload.get("password") or "")

    if not is_valid_email(email) or not password:
        return jsonify({"error": "Email and password are required."}), 400

    user = store.get_user_by_email(email)
    if not user or not check_password_hash(user["password_hash"], password):
        return jsonify({"error": "Invalid email or password."}), 401

    session["user_email"] = user["email"]
    session["user_id"] = user["user_id"]
    session["user_role"] = user["role"]
    return jsonify({"message": f"Welcome back, {user['name']}!", "user": public_user(user)})


@app.route("/api/auth/logout", methods=["POST"])
def api_auth_logout():
    session.clear()
    return jsonify({"message": "Signed out successfully."})


# ---------------------------------------------------------------------------
# API: Sports Events CRUD
# ---------------------------------------------------------------------------

def _validate_tiers(raw_tiers: Any) -> List[Dict[str, Any]]:
    if not isinstance(raw_tiers, list) or not raw_tiers:
        raise ValueError("Provide at least one ticket tier.")
    cleaned: List[Dict[str, Any]] = []
    seen = set()
    for idx, t in enumerate(raw_tiers):
        name = sanitize_str(t.get("name"), 60)
        if not name:
            raise ValueError(f"Tier #{idx + 1} needs a name.")
        tier_id = re.sub(r"[^A-Z0-9]", "", sanitize_str(t.get("tier_id") or name, 12).upper())[:4] or f"T{idx+1}"
        while tier_id in seen:
            tier_id = f"{tier_id[:3]}{idx+1}"
        seen.add(tier_id)
        try:
            price = round(float(t.get("price", 0)), 2)
            capacity = int(t.get("capacity", 0))
            sold = int(t.get("sold", 0))
        except (TypeError, ValueError):
            raise ValueError(f"Invalid price or capacity for tier '{name}'.")
        if price < 0 or capacity < 1 or sold < 0 or sold > capacity:
            raise ValueError(f"Tier '{name}' must have non-negative price and capacity >= sold >= 0.")
        cleaned.append(
            {
                "tier_id": tier_id,
                "name": name,
                "price": price,
                "capacity": capacity,
                "sold": sold,
                "perks": sanitize_str(t.get("perks", "Digital mobile pass entry"), 140),
            }
        )
    return cleaned


@app.route("/api/events", methods=["GET"])
def api_list_events():
    events = store.list_events()
    sport = sanitize_str(request.args.get("sport"), 40)
    status = sanitize_str(request.args.get("status"), 30).lower()
    city = sanitize_str(request.args.get("city"), 60).lower()
    q = sanitize_str(request.args.get("q"), 100).lower()
    sort_by = sanitize_str(request.args.get("sort", "date_asc"), 30)
    reg_open = request.args.get("registration_open")
    featured = request.args.get("featured")

    if sport and sport.lower() != "all":
        events = [e for e in events if e.get("sport", "").lower() == sport.lower()]
    if status and status != "all":
        events = [e for e in events if e.get("status", "").lower() == status]
    if city and city != "all":
        events = [e for e in events if city in e.get("city", "").lower()]
    if reg_open in ("1", "true", "yes"):
        events = [e for e in events if e.get("registration_open") and e.get("status") not in ("completed", "cancelled")]
    if featured in ("1", "true", "yes"):
        events = [e for e in events if e.get("featured")]
    if q:
        events = [
            e
            for e in events
            if q in e.get("title", "").lower()
            or q in e.get("sport", "").lower()
            or q in e.get("venue", "").lower()
            or q in e.get("city", "").lower()
            or q in e.get("league", "").lower()
            or q in e.get("teams", "").lower()
        ]

    if sort_by == "price_asc":
        events.sort(key=lambda e: e.get("min_price", 0))
    elif sort_by == "price_desc":
        events.sort(key=lambda e: e.get("min_price", 0), reverse=True)
    elif sort_by == "popular":
        events.sort(key=lambda e: e.get("total_sold", 0), reverse=True)
    elif sort_by == "date_desc":
        events.sort(key=lambda e: (e.get("event_date", ""), e.get("start_time", "")), reverse=True)
    else:
        events.sort(key=lambda e: (e.get("event_date", ""), e.get("start_time", "")))

    return jsonify({"events": events, "count": len(events), "mode": store.mode})


@app.route("/api/events/<event_id>", methods=["GET"])
def api_get_event(event_id: str):
    ev = store.get_event(event_id)
    if not ev:
        return jsonify({"error": "Event not found."}), 404
    return jsonify({"event": ev, "mode": store.mode})


@app.route("/api/events", methods=["POST"])
@organizer_required
def api_create_event():
    payload = request.get_json(silent=True) or {}
    title = sanitize_str(payload.get("title"), 120)
    sport = sanitize_str(payload.get("sport"), 40)
    venue = sanitize_str(payload.get("venue"), 100)
    city = sanitize_str(payload.get("city"), 60)
    event_date = sanitize_str(payload.get("event_date"), 20)
    start_time = sanitize_str(payload.get("start_time", "19:00"), 10)
    status = sanitize_str(payload.get("status", "upcoming"), 20).lower()

    if len(title) < 4:
        return jsonify({"error": "Event title must be at least 4 characters."}), 400
    if sport not in VALID_SPORTS:
        return jsonify({"error": f"Sport must be one of: {', '.join(VALID_SPORTS)}."}), 400
    if not venue or not city or not event_date:
        return jsonify({"error": "Venue, city, and event date are required."}), 400
    if status not in VALID_STATUSES:
        status = "upcoming"

    try:
        tiers = _validate_tiers(payload.get("tiers"))
        reg_fee = round(max(0.0, float(payload.get("registration_fee", 0) or 0)), 2)
    except ValueError as exc:
        return jsonify({"error": str(exc)}), 400

    now = utc_now_iso()
    event_id = f"EVT-{datetime.now().year}-{secrets.randbelow(900) + 100}"
    while store.get_event(event_id):
        event_id = f"EVT-{datetime.now().year}-{secrets.randbelow(9000) + 1000}"

    event = {
        "event_id": event_id,
        "title": title,
        "sport": sport,
        "league": sanitize_str(payload.get("league", f"{sport} Championship"), 80),
        "venue": venue,
        "city": city,
        "event_date": event_date,
        "start_time": start_time,
        "status": status,
        "teams": sanitize_str(payload.get("teams", title), 120),
        "featured": bool(payload.get("featured", False)),
        "registration_open": bool(payload.get("registration_open", False)),
        "registration_fee": reg_fee,
        "banner_image": sanitize_str(payload.get("banner_image"), 200) or sport_banner_for(sport),
        "description": sanitize_str(payload.get("description", ""), 1000),
        "organizer_id": g.user["user_id"],
        "tiers": tiers,
        "created_at": now,
        "updated_at": now,
    }
    saved = store.put_event(event)
    note = store.publish_notification(
        event_type="event_created",
        recipient="all@sportsphere.io",
        subject=f"New Event Live: {title}",
        message=f"Tickets now open for {title} ({sport}) at {venue}, {city} on {event_date} at {start_time}.",
        event_id=event_id,
    )
    return jsonify({"message": "Event published successfully.", "event": saved, "notification": note}), 201


@app.route("/api/events/<event_id>", methods=["PUT"])
@organizer_required
def api_update_event(event_id: str):
    existing = store.get_event(event_id)
    if not existing:
        return jsonify({"error": "Event not found."}), 404

    payload = request.get_json(silent=True) or {}
    updated = dict(existing)

    for field, max_len in [
        ("title", 120),
        ("league", 80),
        ("venue", 100),
        ("city", 60),
        ("event_date", 20),
        ("start_time", 10),
        ("teams", 120),
        ("description", 1000),
    ]:
        if field in payload and payload[field] is not None:
            updated[field] = sanitize_str(payload[field], max_len)

    if "sport" in payload and payload["sport"] in VALID_SPORTS:
        updated["sport"] = payload["sport"]
        if not payload.get("banner_image"):
            updated["banner_image"] = sport_banner_for(payload["sport"])
    if "status" in payload and str(payload["status"]).lower() in VALID_STATUSES:
        updated["status"] = str(payload["status"]).lower()
    if "featured" in payload:
        updated["featured"] = bool(payload["featured"])
    if "registration_open" in payload:
        updated["registration_open"] = bool(payload["registration_open"])
    if "registration_fee" in payload:
        try:
            updated["registration_fee"] = round(max(0.0, float(payload["registration_fee"] or 0)), 2)
        except (TypeError, ValueError):
            return jsonify({"error": "Invalid registration fee."}), 400
    if "tiers" in payload and payload["tiers"] is not None:
        try:
            updated["tiers"] = _validate_tiers(payload["tiers"])
        except ValueError as exc:
            return jsonify({"error": str(exc)}), 400

    updated["updated_at"] = utc_now_iso()
    saved = store.put_event(updated)
    note = store.publish_notification(
        event_type="event_updated",
        recipient="all@sportsphere.io",
        subject=f"Event Update: {saved['title']}",
        message=f"Details updated for {saved['title']} — Status: {saved['status'].upper()} | {saved['event_date']} {saved['start_time']} at {saved['venue']}.",
        event_id=event_id,
    )
    return jsonify({"message": "Event updated successfully.", "event": saved, "notification": note})


@app.route("/api/events/<event_id>", methods=["DELETE"])
@organizer_required
def api_delete_event(event_id: str):
    existing = store.get_event(event_id)
    if not existing:
        return jsonify({"error": "Event not found."}), 404
    deleted = store.delete_event(event_id)
    if not deleted:
        return jsonify({"error": "Could not delete event."}), 500
    store.publish_notification(
        event_type="event_deleted",
        recipient="all@sportsphere.io",
        subject=f"Event Removed: {existing['title']}",
        message=f"Event {event_id} ({existing['title']}) has been removed from the active SportSphere schedule.",
        event_id=event_id,
    )
    return jsonify({"message": "Event deleted successfully."})


# ---------------------------------------------------------------------------
# API: Bookings & Digital Ticketing
# ---------------------------------------------------------------------------

@app.route("/api/bookings", methods=["GET"])
@login_required
def api_list_bookings():
    scope = request.args.get("scope", "mine")
    if scope == "all" and g.user["role"] == "organizer":
        bookings = store.list_bookings(user_id=None)
    else:
        bookings = store.list_bookings(user_id=g.user["user_id"])
    return jsonify({"bookings": bookings, "count": len(bookings), "mode": store.mode})


@app.route("/api/bookings/<booking_id>", methods=["GET"])
@login_required
def api_get_booking(booking_id: str):
    uid = None if g.user["role"] == "organizer" else g.user["user_id"]
    booking = store.get_booking(booking_id, user_id=uid)
    if not booking:
        return jsonify({"error": "Ticket booking not found."}), 404
    return jsonify({"booking": booking})


@app.route("/api/bookings", methods=["POST"])
@login_required
def api_create_booking():
    payload = request.get_json(silent=True) or {}
    event_id = sanitize_str(payload.get("event_id"), 40)
    tier_id = sanitize_str(payload.get("tier_id"), 20).upper()
    attendee_name = sanitize_str(payload.get("attendee_name") or g.user["name"], 100)
    attendee_email = sanitize_str(payload.get("attendee_email") or g.user["email"], 120).lower()
    attendee_phone = sanitize_str(payload.get("attendee_phone") or g.user.get("phone", ""), 30)

    try:
        quantity = int(payload.get("quantity", 1))
    except (TypeError, ValueError):
        return jsonify({"error": "Ticket quantity must be a valid number."}), 400

    if not event_id or not tier_id:
        return jsonify({"error": "Please select an event and ticket tier."}), 400
    if quantity < 1 or quantity > MAX_TICKETS_PER_BOOKING:
        return jsonify({"error": f"Select between 1 and {MAX_TICKETS_PER_BOOKING} tickets per booking."}), 400
    if len(attendee_name) < 2 or not is_valid_email(attendee_email):
        return jsonify({"error": "Please provide a valid attendee name and email address."}), 400

    try:
        booking = store.create_booking_atomic(
            event_id=event_id,
            tier_id=tier_id,
            quantity=quantity,
            user_id=g.user["user_id"],
            attendee_name=attendee_name,
            attendee_email=attendee_email,
            attendee_phone=attendee_phone,
        )
    except LookupError as exc:
        return jsonify({"error": str(exc)}), 404
    except ValueError as exc:
        return jsonify({"error": str(exc)}), 409
    except ClientError as exc:
        return jsonify({"error": f"DynamoDB error while booking: {exc}"}), 503

    note = store.publish_notification(
        event_type="booking_confirmed",
        recipient=attendee_email,
        subject=f"Ticket Confirmed: {booking['event_title'][:45]} ({booking['booking_id']})",
        message=(
            f"Hi {attendee_name}, your booking {booking['booking_id']} is CONFIRMED! "
            f"{booking['quantity']}x {booking['tier_name']} | Seats: {', '.join(booking['seat_numbers'])} | "
            f"Total: ${booking['total_amount']:.2f} | Gate Code: {booking['ticket_code']}."
        ),
        event_id=event_id,
    )
    return jsonify(
        {
            "message": "Tickets booked successfully! Confirmation sent.",
            "booking": booking,
            "notification": note,
        }
    ), 201


@app.route("/api/bookings/<booking_id>/cancel", methods=["POST"])
@login_required
def api_cancel_booking(booking_id: str):
    uid = None if g.user["role"] == "organizer" else g.user["user_id"]
    existing = store.get_booking(booking_id, user_id=uid)
    if not existing:
        return jsonify({"error": "Booking not found."}), 404
    if existing["status"] == "cancelled":
        return jsonify({"error": "Booking is already cancelled."}), 400
    if existing["status"] == "checked_in":
        return jsonify({"error": "Checked-in tickets cannot be cancelled."}), 400

    updated = store.update_booking_status(booking_id, existing["user_id"], "cancelled")
    note = store.publish_notification(
        event_type="booking_cancelled",
        recipient=updated["attendee_email"],
        subject=f"Booking Cancelled: {updated['booking_id']}",
        message=(
            f"Your {updated['quantity']}x {updated['tier_name']} tickets for {updated['event_title']} "
            f"have been cancelled and returned to available stadium inventory."
        ),
        event_id=updated["event_id"],
    )
    return jsonify({"message": "Booking cancelled and seats released.", "booking": updated, "notification": note})


@app.route("/api/bookings/<booking_id>/check-in", methods=["POST"])
@organizer_required
def api_checkin_booking(booking_id: str):
    existing = store.get_booking(booking_id, user_id=None)
    if not existing:
        return jsonify({"error": "Ticket not found."}), 404
    if existing["status"] != "confirmed":
        return jsonify({"error": f"Cannot check in ticket with status '{existing['status']}'."}), 400
    updated = store.update_booking_status(booking_id, existing["user_id"], "checked_in")
    store.publish_notification(
        event_type="gate_checkin",
        recipient=updated["attendee_email"],
        subject=f"Gate Entry Verified: {updated['ticket_code']}",
        message=f"Ticket {updated['booking_id']} checked in at {updated['venue']}. Enjoy the match!",
        event_id=updated["event_id"],
    )
    return jsonify({"message": "Ticket verified and checked in.", "booking": updated})


# ---------------------------------------------------------------------------
# API: Team & Athlete Registrations
# ---------------------------------------------------------------------------

@app.route("/api/registrations", methods=["GET"])
@login_required
def api_list_registrations():
    scope = request.args.get("scope", "mine")
    if scope == "all" and g.user["role"] == "organizer":
        regs = store.list_registrations(user_id=None)
    else:
        regs = store.list_registrations(user_id=g.user["user_id"])
    return jsonify({"registrations": regs, "count": len(regs)})


@app.route("/api/registrations", methods=["POST"])
@login_required
def api_create_registration():
    payload = request.get_json(silent=True) or {}
    event_id = sanitize_str(payload.get("event_id"), 40)
    team_name = sanitize_str(payload.get("team_name"), 90)
    captain_name = sanitize_str(payload.get("captain_name") or g.user["name"], 90)
    email = sanitize_str(payload.get("email") or g.user["email"], 120).lower()
    phone = sanitize_str(payload.get("phone") or g.user.get("phone", ""), 30)
    category = sanitize_str(payload.get("category", "Amateur"), 30)
    notes = sanitize_str(payload.get("notes", ""), 500)

    try:
        roster_size = int(payload.get("roster_size", 1))
    except (TypeError, ValueError):
        return jsonify({"error": "Roster size must be a whole number."}), 400

    if not event_id:
        return jsonify({"error": "Please select a tournament/event."}), 400
    ev = store.get_event(event_id)
    if not ev:
        return jsonify({"error": "Selected event not found."}), 404
    if not ev.get("registration_open") or ev.get("status") in ("completed", "cancelled"):
        return jsonify({"error": "Team/athlete registration is closed for this event."}), 400
    if len(team_name) < 2:
        return jsonify({"error": "Team or athlete entry name is required."}), 400
    if not is_valid_email(email):
        return jsonify({"error": "Valid contact email is required."}), 400
    if roster_size < 1 or roster_size > 40:
        return jsonify({"error": "Roster size must be between 1 and 40."}), 400
    if category not in ("Pro", "Collegiate", "Amateur", "Youth"):
        category = "Amateur"

    now = utc_now_iso()
    reg = {
        "registration_id": f"REG-{datetime.now().year}-{secrets.randbelow(9000) + 1000}",
        "event_id": event_id,
        "event_title": ev["title"],
        "user_id": g.user["user_id"],
        "team_name": team_name,
        "captain_name": captain_name,
        "email": email,
        "phone": phone,
        "sport": ev["sport"],
        "category": category,
        "roster_size": roster_size,
        "notes": notes,
        "fee_amount": float(ev.get("registration_fee", 0)),
        "status": "pending",
        "created_at": now,
        "updated_at": now,
    }
    saved = store.create_registration(reg)
    note = store.publish_notification(
        event_type="team_registered",
        recipient=email,
        subject=f"Registration Submitted: {team_name}",
        message=(
            f"Registration {saved['registration_id']} for '{team_name}' ({roster_size} members, {category}) "
            f"in {ev['title']} is pending organizer review."
        ),
        event_id=event_id,
    )
    return jsonify(
        {
            "message": "Team registration submitted for organizer review.",
            "registration": saved,
            "notification": note,
        }
    ), 201


@app.route("/api/registrations/<registration_id>/status", methods=["PUT"])
@organizer_required
def api_update_registration_status(registration_id: str):
    payload = request.get_json(silent=True) or {}
    new_status = sanitize_str(payload.get("status"), 20).lower()
    if new_status not in VALID_REG_STATUSES:
        return jsonify({"error": f"Invalid status. Use one of: {', '.join(VALID_REG_STATUSES)}."}), 400
    try:
        reg = store.update_registration_status(registration_id, new_status)
    except LookupError as exc:
        return jsonify({"error": str(exc)}), 404

    note = store.publish_notification(
        event_type="registration_status",
        recipient=reg["email"],
        subject=f"Registration {new_status.upper()}: {reg['team_name']}",
        message=(
            f"Your registration {reg['registration_id']} for {reg['event_title']} "
            f"has been updated to {new_status.upper()}."
        ),
        event_id=reg["event_id"],
    )
    return jsonify({"message": f"Registration marked {new_status}.", "registration": reg, "notification": note})


@app.route("/api/registrations/<registration_id>", methods=["DELETE"])
@login_required
def api_delete_registration(registration_id: str):
    uid = None if g.user["role"] == "organizer" else g.user["user_id"]
    regs = store.list_registrations(user_id=uid)
    if not any(r["registration_id"] == registration_id for r in regs):
        return jsonify({"error": "Registration not found or access denied."}), 404
    store.delete_registration(registration_id)
    return jsonify({"message": "Registration withdrawn."})


# ---------------------------------------------------------------------------
# API: Notifications / Amazon SNS Integration
# ---------------------------------------------------------------------------

@app.route("/api/notifications", methods=["GET"])
def api_list_notifications():
    limit = min(50, max(5, int(request.args.get("limit", 25))))
    user = current_user()
    notes = store.list_notifications(limit=60)
    if user and user["role"] == "organizer":
        return jsonify({"notifications": notes[:limit], "mode": store.mode})
    # Non-organizers see broadcast events and their own notifications
    user_email = user["email"].lower() if user else ""
    filtered = [
        n
        for n in notes
        if n.get("recipient") in ("all@sportsphere.io", "", user_email)
        or n.get("event_type") in ("match_alert", "event_created")
    ]
    return jsonify({"notifications": filtered[:limit], "mode": store.mode})


@app.route("/api/notifications/subscribe", methods=["POST"])
def api_subscribe_notifications():
    payload = request.get_json(silent=True) or {}
    email = sanitize_str(payload.get("email"), 120).lower()
    sport = sanitize_str(payload.get("sport", "All Sports"), 40)
    if not is_valid_email(email):
        return jsonify({"error": "Please enter a valid email address."}), 400
    sub = store.add_subscription(email, sport)
    return jsonify(
        {
            "message": (
                "Confirmation sent via Amazon SNS!"
                if sub["channel"] == "SNS"
                else "Subscribed in Local SNS Simulation Mode!"
            ),
            "subscription": sub,
        }
    ), 201


@app.route("/api/notifications/broadcast", methods=["POST"])
@organizer_required
def api_broadcast_notification():
    payload = request.get_json(silent=True) or {}
    subject = sanitize_str(payload.get("subject"), 95)
    message = sanitize_str(payload.get("message"), 600)
    event_id = sanitize_str(payload.get("event_id"), 40)
    recipient = sanitize_str(payload.get("recipient", "all@sportsphere.io"), 120) or "all@sportsphere.io"

    if len(subject) < 4 or len(message) < 8:
        return jsonify({"error": "Please provide both a subject and message for the alert."}), 400

    note = store.publish_notification(
        event_type="match_alert",
        recipient=recipient,
        subject=subject,
        message=message,
        event_id=event_id,
    )
    return jsonify({"message": "Alert dispatched successfully.", "notification": note}), 201


# ---------------------------------------------------------------------------
# API: Stats, Analytics, Cloud Status & Load Simulation
# ---------------------------------------------------------------------------

@app.route("/api/stats/overview", methods=["GET"])
def api_stats_overview():
    events = store.list_events()
    active_events = [e for e in events if e.get("status") in ("upcoming", "live", "sold_out")]
    live_events = [e for e in events if e.get("status") == "live"]
    total_sold = sum(int(e.get("total_sold", 0)) for e in events)
    total_cap = sum(int(e.get("total_capacity", 0)) for e in events)
    sports_count = len({e.get("sport") for e in events})
    return jsonify(
        {
            "total_events": len(events),
            "active_events": len(active_events),
            "live_events": len(live_events),
            "tickets_sold": total_sold,
            "total_capacity": total_cap,
            "sports_count": sports_count,
            "mode": store.mode,
            "region": AWS_REGION,
        }
    )


@app.route("/api/admin/analytics", methods=["GET"])
@organizer_required
def api_admin_analytics():
    events = store.list_events()
    bookings = store.list_bookings(user_id=None)
    registrations = store.list_registrations(user_id=None)
    notifications = store.list_notifications(limit=100)

    confirmed_bookings = [b for b in bookings if b.get("status") in ("confirmed", "checked_in")]
    ticket_revenue = round(sum(float(b.get("total_amount", 0)) for b in confirmed_bookings), 2)
    reg_revenue = round(
        sum(float(r.get("fee_amount", 0)) for r in registrations if r.get("status") == "approved"), 2
    )
    # Also include projected/historical stadium box-office gross from tier sold counts
    box_office_gross = round(
        sum(
            float(t.get("price", 0)) * int(t.get("sold", 0))
            for e in events
            for t in e.get("tiers", [])
        ),
        2,
    )

    by_sport: Dict[str, Dict[str, Any]] = {}
    for e in events:
        sp = e.get("sport", "Other")
        bucket = by_sport.setdefault(sp, {"sport": sp, "events": 0, "sold": 0, "capacity": 0, "gross": 0.0})
        bucket["events"] += 1
        bucket["sold"] += int(e.get("total_sold", 0))
        bucket["capacity"] += int(e.get("total_capacity", 0))
        bucket["gross"] = round(
            bucket["gross"] + sum(float(t.get("price", 0)) * int(t.get("sold", 0)) for t in e.get("tiers", [])),
            2,
        )

    total_cap = sum(int(e.get("total_capacity", 0)) for e in events)
    total_sold = sum(int(e.get("total_sold", 0)) for e in events)

    top_events = sorted(
        [
            {
                "event_id": e["event_id"],
                "title": e["title"],
                "sport": e["sport"],
                "status": e["status"],
                "sold": e["total_sold"],
                "capacity": e["total_capacity"],
                "sell_through_pct": e["sell_through_pct"],
            }
            for e in events
        ],
        key=lambda x: x["sell_through_pct"],
        reverse=True,
    )[:6]

    return jsonify(
        {
            "kpis": {
                "total_events": len(events),
                "live_events": sum(1 for e in events if e.get("status") == "live"),
                "tickets_sold": total_sold,
                "total_capacity": total_cap,
                "occupancy_pct": round((total_sold / total_cap) * 100, 1) if total_cap else 0.0,
                "booking_count": len(confirmed_bookings),
                "direct_booking_revenue": ticket_revenue,
                "box_office_gross": box_office_gross,
                "registration_revenue": reg_revenue,
                "pending_registrations": sum(1 for r in registrations if r.get("status") == "pending"),
                "total_registrations": len(registrations),
                "total_users": store.count_users(),
                "notifications_sent": len(notifications),
            },
            "by_sport": sorted(by_sport.values(), key=lambda x: x["gross"], reverse=True),
            "top_events": top_events,
            "telemetry": telemetry.snapshot(),
            "mode": store.mode,
        }
    )


@app.route("/api/system/status", methods=["GET"])
def api_system_status():
    return jsonify(store.status())


@app.route("/api/admin/load-test", methods=["POST"])
@organizer_required
def api_load_test():
    """Run a safe concurrent read benchmark to analyze DB query latency & scalability."""
    payload = request.get_json(silent=True) or {}
    requests_count = min(60, max(5, int(payload.get("requests", 24))))
    concurrency = min(12, max(1, int(payload.get("concurrency", 6))))

    latencies: List[float] = []
    errors = 0

    def single_probe(_idx: int) -> Tuple[float, bool]:
        t0 = time.perf_counter()
        try:
            store.list_events()
            return (time.perf_counter() - t0) * 1000, False
        except Exception:
            return (time.perf_counter() - t0) * 1000, True

    wall_start = time.perf_counter()
    with ThreadPoolExecutor(max_workers=concurrency) as pool:
        results = list(pool.map(single_probe, range(requests_count)))
    wall_ms = (time.perf_counter() - wall_start) * 1000

    for ms, failed in results:
        latencies.append(round(ms, 2))
        if failed:
            errors += 1

    latencies_sorted = sorted(latencies)
    p50 = latencies_sorted[len(latencies_sorted) // 2]
    p95 = latencies_sorted[min(len(latencies_sorted) - 1, int(len(latencies_sorted) * 0.95))]
    throughput = round(requests_count / (wall_ms / 1000), 1) if wall_ms > 0 else 0.0

    return jsonify(
        {
            "mode": store.mode,
            "requests": requests_count,
            "concurrency": concurrency,
            "errors": errors,
            "total_duration_ms": round(wall_ms, 2),
            "throughput_rps": throughput,
            "min_ms": min(latencies_sorted),
            "avg_ms": round(sum(latencies_sorted) / len(latencies_sorted), 2),
            "p50_ms": p50,
            "p95_ms": p95,
            "max_ms": max(latencies_sorted),
            "samples": latencies,
        }
    )


if __name__ == "__main__":
    host = os.getenv("HOST", "127.0.0.1")
    port = int(os.getenv("PORT", "5000"))
    debug_mode = os.getenv("FLASK_DEBUG", "false").lower() == "true"
    logger.info("Starting SportSphere on http://%s:%s (mode=%s)", host, port, store.mode)
    app.run(host=host, port=port, debug=debug_mode)
