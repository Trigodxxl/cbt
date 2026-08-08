#!/usr/bin/env python3
"""
Server-Based CBT (Computer-Based Test) Application
- Multiple students connect via browser to the server IP
- Admin can create exams, add questions manually or upload PDF
- PDF upload: extracts text (OCR for scanned) and attempts to parse into MCQ format
- Timed exams, auto-scoring, results
"""

import os
import base64
import re
import sys
from datetime import datetime, timedelta, timezone, date
from functools import wraps
from io import BytesIO
from contextlib import contextmanager

from flask import (
    Flask, render_template, request, redirect, url_for,
    session, flash, g, jsonify, send_from_directory, Response, stream_with_context
)
from werkzeug.security import generate_password_hash, check_password_hash
from werkzeug.utils import secure_filename

import pdfplumber

try:
    from dotenv import load_dotenv
    load_dotenv()
except Exception:
    pass

try:
    import pytesseract
    from pdf2image import convert_from_bytes
    OCR_AVAILABLE = True
except Exception:
    OCR_AVAILABLE = False

# PostgreSQL
import psycopg2
import psycopg2.extras
from psycopg2 import pool as pg_pool
from psycopg2.extensions import ISOLATION_LEVEL_AUTOCOMMIT

# Optional Redis (shared LIVE_FRAMES + optional server-side sessions)
try:
    import redis
    REDIS_AVAILABLE = True
except ImportError:
    redis = None
    REDIS_AVAILABLE = False

try:
    from flask_session import Session as FlaskSession
    FLASK_SESSION_AVAILABLE = True
except ImportError:
    FlaskSession = None
    FLASK_SESSION_AVAILABLE = False

def _app_base_dir():
    """Directory for writable data (uploads, logs). Next to the exe when frozen."""
    if getattr(sys, "frozen", False):
        return os.path.dirname(sys.executable)
    return os.path.dirname(os.path.abspath(__file__))

def _resource_dir():
    """Directory for bundled templates/static (PyInstaller extracts to _MEIPASS)."""
    if getattr(sys, "frozen", False):
        return sys._MEIPASS
    return os.path.dirname(os.path.abspath(__file__))

BASE_DIR = _app_base_dir()
RESOURCE_DIR = _resource_dir()

app = Flask(
    __name__,
    template_folder=os.path.join(RESOURCE_DIR, "templates"),
    static_folder=os.path.join(RESOURCE_DIR, "static"),
)

# ---------------------------------------------------------------------------
# Production configuration (env vars preferred for multi-worker / multi-machine)
# ---------------------------------------------------------------------------
def _load_secret_key():
    """Prefer SECRET_KEY from environment so all workers share the same key."""
    env_key = os.environ.get("SECRET_KEY", "").strip()
    if env_key and len(env_key) >= 16:
        return env_key
    # Fallback: persist a key on disk (single-machine still works)
    key_path = os.path.join(BASE_DIR, "data", "secret.key")
    try:
        os.makedirs(os.path.dirname(key_path), exist_ok=True)
        if os.path.exists(key_path):
            with open(key_path, "r", encoding="utf-8") as f:
                k = f.read().strip()
                if len(k) >= 16:
                    return k
        import secrets
        k = secrets.token_hex(32)
        with open(key_path, "w", encoding="utf-8") as f:
            f.write(k)
        return k
    except Exception:
        return "cbt-fallback-key-CHANGE-ME-IN-PRODUCTION"

app.secret_key = _load_secret_key()
app.config["MAX_CONTENT_LENGTH"] = 25 * 1024 * 1024

# Redis connection (optional – enables shared LIVE_FRAMES + Redis sessions)
REDIS_URL = os.environ.get("REDIS_URL", "").strip()  # e.g. redis://127.0.0.1:6379/0
USE_REDIS_SESSIONS = os.environ.get("USE_REDIS_SESSIONS", "1").strip() in ("1", "true", "True", "yes")

# Server-side sessions via Redis when available (multi-worker safe, enables force-logout later)
# Falls back to signed cookies if Redis is not configured.
_redis_sessions_ok = False
if REDIS_URL and USE_REDIS_SESSIONS and FLASK_SESSION_AVAILABLE and REDIS_AVAILABLE:
    try:
        _sess_redis = redis.from_url(REDIS_URL, decode_responses=False, socket_connect_timeout=2)
        _sess_redis.ping()
        app.config["SESSION_TYPE"] = "redis"
        app.config["SESSION_REDIS"] = _sess_redis
        app.config["SESSION_PERMANENT"] = False
        app.config["SESSION_USE_SIGNER"] = True
        app.config["SESSION_KEY_PREFIX"] = "cbt:session:"
        app.config["SESSION_COOKIE_HTTPONLY"] = True
        app.config["SESSION_COOKIE_SAMESITE"] = "Lax"
        FlaskSession(app)
        _redis_sessions_ok = True
        print("Flask sessions: Redis-backed")
    except Exception as _e:
        print("Flask sessions: Redis failed, using signed cookies:", _e)
if not _redis_sessions_ok:
    print("Flask sessions: signed cookies (set REDIS_URL for Redis sessions)")
app.config["UPLOAD_FOLDER"] = os.environ.get(
    "UPLOAD_FOLDER", os.path.join(BASE_DIR, "data", "uploads")
)

# PostgreSQL connection string
# Examples:
#   postgresql://cbt:cbtpass@localhost:5432/cbt
#   postgresql://cbt:cbtpass@127.0.0.1:5432/cbt
DATABASE_URL = os.environ.get(
    "DATABASE_URL",
    "postgresql://cbt:cbtpass@127.0.0.1:5432/cbt"
)

# Connection pool – critical for high concurrency
# Adjust POOL_MIN / POOL_MAX according to Gunicorn workers × threads
POOL_MIN = int(os.environ.get("DB_POOL_MIN", "5"))
POOL_MAX = int(os.environ.get("DB_POOL_MAX", "40"))

_connection_pool = None  # created lazily

# ---------------------------------------------------------------------------
# Redis helpers (REDIS_URL already defined above)
# ---------------------------------------------------------------------------
_redis_client = None

def get_redis():
    """Shared Redis client, or None if Redis is not configured/available."""
    global _redis_client
    if not REDIS_URL or not REDIS_AVAILABLE:
        return None
    if _redis_client is None:
        try:
            _redis_client = redis.from_url(
                REDIS_URL,
                decode_responses=False,  # we store binary JPEG frames
                socket_connect_timeout=2,
                socket_timeout=2,
            )
            _redis_client.ping()
        except Exception as e:
            print("Redis unavailable, falling back to in-process store:", e)
            _redis_client = False  # mark as failed so we don't retry every call
    return _redis_client if _redis_client is not False else None


# In-process fallback when Redis is not used
_LOCAL_FRAMES = {}  # attempt_id -> {"jpeg": bytes, "ts": str, "student_id": int}


def live_frame_set(attempt_id, jpeg_bytes, student_id):
    """Store latest webcam JPEG for an attempt (shared across workers via Redis)."""
    payload = {
        b"jpeg": jpeg_bytes,
        b"ts": datetime.now().isoformat().encode("utf-8"),
        b"student_id": str(student_id).encode("utf-8"),
    }
    r = get_redis()
    if r is not None:
        key = f"cbt:live_frame:{attempt_id}"
        r.hset(key, mapping=payload)
        r.expire(key, 3600)  # auto-expire after 1 hour
        return
    _LOCAL_FRAMES[int(attempt_id)] = {
        "jpeg": jpeg_bytes,
        "ts": datetime.now().isoformat(),
        "student_id": int(student_id),
    }


def live_frame_get(attempt_id):
    """Return dict {jpeg, ts, student_id} or None."""
    r = get_redis()
    if r is not None:
        key = f"cbt:live_frame:{attempt_id}"
        data = r.hgetall(key)
        if not data:
            return None
        return {
            "jpeg": data.get(b"jpeg"),
            "ts": (data.get(b"ts") or b"").decode("utf-8", errors="ignore"),
            "student_id": int(data.get(b"student_id") or 0),
        }
    return _LOCAL_FRAMES.get(int(attempt_id))


def live_frame_delete(attempt_id):
    r = get_redis()
    if r is not None:
        r.delete(f"cbt:live_frame:{attempt_id}")
        return
    _LOCAL_FRAMES.pop(int(attempt_id), None)


# Backwards-compatible name (some older code may reference LIVE_FRAMES)
LIVE_FRAMES = _LOCAL_FRAMES





def _as_datetime(value):
    """Accept str, datetime, or None from DB/app and return a datetime (or None).
    psycopg2 returns datetime for TIMESTAMPTZ; older SQLite paths used ISO strings.
    """
    if value is None:
        return None
    if isinstance(value, datetime):
        # Strip timezone for consistent comparisons with datetime.now()
        if value.tzinfo is not None:
            try:
                value = value.astimezone().replace(tzinfo=None)
            except Exception:
                value = value.replace(tzinfo=None)
        return value
    if isinstance(value, str):
        s = value.strip()
        if not s:
            return None
        try:
            # Handle trailing Z
            if s.endswith("Z"):
                s = s[:-1] + "+00:00"
            dt = datetime.fromisoformat(s)
            if dt.tzinfo is not None:
                try:
                    dt = dt.astimezone().replace(tzinfo=None)
                except Exception:
                    dt = dt.replace(tzinfo=None)
            return dt
        except Exception:
            return None
    return None


def _row_count(row):
    """Safe COUNT(*) value from RealDictRow or tuple."""
    if row is None:
        return 0
    try:
        if isinstance(row, dict):
            return int(list(row.values())[0] or 0)
        return int(row[0] or 0)
    except Exception:
        return 0


def _fmt_dt(value, width=16):
    """Safe short display string for templates / dashboards."""
    dt = _as_datetime(value)
    if dt is None:
        return ""
    return dt.isoformat(sep=" ", timespec="minutes")[:width]


@app.template_filter("fmt_dt")
def jinja_fmt_dt(value, width=16):
    """Jinja filter: {{ value|fmt_dt }} or {{ value|fmt_dt(10) }}"""
    return _fmt_dt(value, width)


def attempt_time_expired(db, attempt):
    """True if the exam duration has elapsed (server-side)."""
    try:
        exam = db.execute("SELECT duration_minutes FROM exams WHERE id=?", (attempt["exam_id"],)).fetchone()
        if not exam:
            return False
        started = _as_datetime(attempt["started_at"])
        if not started:
            return False
        end_time = started + timedelta(minutes=int(exam["duration_minutes"] or 0))
        return datetime.now() >= end_time
    except Exception:
        return False



# ---------------------------------------------------------------------------
# PostgreSQL connection pool + thin compatibility layer
# Keeps most of the original db.execute("...?", (params,)) style working.
# ---------------------------------------------------------------------------

class _PgCursor:
    """Wraps a psycopg2 cursor so .execute() accepts ? placeholders and
    returns RealDictRow objects (row["col"] works like the old sqlite3.Row).
    """
    def __init__(self, conn):
        self._conn = conn
        self._cur = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)

    @staticmethod
    def _qmark_to_percent(sql):
        """Convert SQLite-style ? placeholders to psycopg2 %s.
        Simple and safe for the queries in this app (no ? inside string literals).
        """
        return sql.replace("?", "%s")

    def execute(self, sql, params=None):
        sql = self._qmark_to_percent(sql)
        if params is None:
            self._cur.execute(sql)
        else:
            self._cur.execute(sql, params)
        return self

    def executemany(self, sql, params_seq):
        sql = self._qmark_to_percent(sql)
        self._cur.executemany(sql, params_seq)
        return self

    def executescript(self, script):
        # Split on semicolons carefully enough for our schema scripts
        self._cur.execute(script)
        return self

    def fetchone(self):
        return self._cur.fetchone()

    def fetchall(self):
        return self._cur.fetchall()

    def fetchmany(self, size=None):
        if size is None:
            return self._cur.fetchmany()
        return self._cur.fetchmany(size)

    @property
    def lastrowid(self):
        # After INSERT ... RETURNING id we already have the value;
        # this property is used by a few places that do cur.lastrowid
        return getattr(self, "_lastrowid", None)

    @property
    def rowcount(self):
        return self._cur.rowcount

    def close(self):
        try:
            self._cur.close()
        except Exception:
            pass


class _PgConnection:
    """Connection wrapper that gives us .execute() and .commit() like sqlite3."""
    def __init__(self, raw_conn):
        self._raw = raw_conn
        self._cursor = None

    def execute(self, sql, params=None):
        if self._cursor is None:
            self._cursor = _PgCursor(self._raw)
        # Support INSERT that needs the new id (common pattern in the app)
        sql_stripped = sql.strip().upper()
        if sql_stripped.startswith("INSERT") and "RETURNING" not in sql_stripped:
            # Automatically add RETURNING id when the table has an id serial
            # (safe for all our tables that use SERIAL)
            if "VALUES" in sql_stripped:
                sql = sql.rstrip().rstrip(";") + " RETURNING id"
                self._cursor.execute(sql, params)
                row = self._cursor.fetchone()
                if row and "id" in row:
                    self._cursor._lastrowid = row["id"]
                return self._cursor
        self._cursor.execute(sql, params)
        return self._cursor

    def executemany(self, sql, params_seq):
        if self._cursor is None:
            self._cursor = _PgCursor(self._raw)
        return self._cursor.executemany(sql, params_seq)

    def executescript(self, script):
        if self._cursor is None:
            self._cursor = _PgCursor(self._raw)
        # Run the whole script
        self._raw.cursor().execute(script)
        return self

    def commit(self):
        self._raw.commit()

    def rollback(self):
        self._raw.rollback()

    def close(self):
        if self._cursor is not None:
            self._cursor.close()
            self._cursor = None
        # Return connection to the pool instead of closing
        global _connection_pool
        if _connection_pool is not None:
            try:
                _connection_pool.putconn(self._raw)
            except Exception:
                try:
                    self._raw.close()
                except Exception:
                    pass
        else:
            try:
                self._raw.close()
            except Exception:
                pass


def _init_pool():
    global _connection_pool
    if _connection_pool is not None:
        return
    _connection_pool = pg_pool.ThreadedConnectionPool(
        minconn=POOL_MIN,
        maxconn=POOL_MAX,
        dsn=DATABASE_URL,
    )
    print(f"PostgreSQL pool ready (min={POOL_MIN}, max={POOL_MAX})")


def get_db():
    if "db" not in g:
        _init_pool()
        raw = _connection_pool.getconn()
        g.db = _PgConnection(raw)
    return g.db


@app.teardown_appcontext
def close_db(exception=None):
    db = g.pop("db", None)
    if db is not None:
        if exception is not None:
            try:
                db.rollback()
            except Exception:
                pass
        db.close()


def init_db():
    """Create schema, indexes and seed data if the database is empty.
    Safe to call on every start (uses IF NOT EXISTS).
    """
    _init_pool()
    raw = _connection_pool.getconn()
    try:
        raw.autocommit = True
        cur = raw.cursor()

        cur.execute("""
        CREATE TABLE IF NOT EXISTS users (
            id              SERIAL PRIMARY KEY,
            username        TEXT UNIQUE NOT NULL,
            password_hash   TEXT NOT NULL,
            full_name       TEXT,
            role            TEXT NOT NULL DEFAULT 'student',
            class_name      TEXT,
            is_active       INTEGER DEFAULT 1,
            is_master       INTEGER DEFAULT 0,
            created_at      TIMESTAMPTZ DEFAULT NOW()
        );

        CREATE TABLE IF NOT EXISTS exams (
            id                  SERIAL PRIMARY KEY,
            title               TEXT NOT NULL,
            description         TEXT,
            duration_minutes    INTEGER NOT NULL DEFAULT 30,
            total_questions     INTEGER DEFAULT 0,
            pass_mark           INTEGER DEFAULT 40,
            is_published        INTEGER DEFAULT 0,
            shuffle_questions   INTEGER DEFAULT 1,
            is_utme_subject     INTEGER DEFAULT 0,
            created_by          INTEGER REFERENCES users(id),
            created_at          TIMESTAMPTZ DEFAULT NOW()
        );

        CREATE TABLE IF NOT EXISTS questions (
            id              SERIAL PRIMARY KEY,
            exam_id         INTEGER NOT NULL REFERENCES exams(id) ON DELETE CASCADE,
            question_text   TEXT NOT NULL,
            option_a        TEXT NOT NULL,
            option_b        TEXT NOT NULL,
            option_c        TEXT,
            option_d        TEXT,
            option_e        TEXT,
            correct_option  TEXT NOT NULL,
            marks           INTEGER DEFAULT 1,
            question_order  INTEGER DEFAULT 0
        );

        CREATE TABLE IF NOT EXISTS attempts (
            id                  SERIAL PRIMARY KEY,
            exam_id             INTEGER NOT NULL REFERENCES exams(id),
            student_id          INTEGER NOT NULL REFERENCES users(id),
            started_at          TIMESTAMPTZ,
            submitted_at        TIMESTAMPTZ,
            score               INTEGER DEFAULT 0,
            total_marks         INTEGER DEFAULT 0,
            percentage          REAL DEFAULT 0,
            status              TEXT DEFAULT 'in_progress',
            is_locked           INTEGER DEFAULT 0,
            violation_offset    INTEGER DEFAULT 0,
            review_requested    INTEGER DEFAULT 0,
            force_started       INTEGER DEFAULT 0
        );

        CREATE TABLE IF NOT EXISTS answers (
            id              SERIAL PRIMARY KEY,
            attempt_id      INTEGER NOT NULL REFERENCES attempts(id) ON DELETE CASCADE,
            question_id     INTEGER NOT NULL REFERENCES questions(id),
            selected_option TEXT,
            is_correct      INTEGER DEFAULT 0
        );

        CREATE TABLE IF NOT EXISTS messages (
            id              SERIAL PRIMARY KEY,
            sender_id       INTEGER NOT NULL REFERENCES users(id),
            receiver_id     INTEGER REFERENCES users(id),
            subject         TEXT,
            body            TEXT NOT NULL,
            is_read         INTEGER DEFAULT 0,
            created_at      TIMESTAMPTZ DEFAULT NOW()
        );

        CREATE TABLE IF NOT EXISTS announcements (
            id              SERIAL PRIMARY KEY,
            title           TEXT NOT NULL,
            body            TEXT NOT NULL,
            created_by      INTEGER REFERENCES users(id),
            is_active       INTEGER DEFAULT 1,
            created_at      TIMESTAMPTZ DEFAULT NOW()
        );

        CREATE TABLE IF NOT EXISTS settings (
            key         TEXT PRIMARY KEY,
            value       TEXT NOT NULL,
            updated_at  TIMESTAMPTZ DEFAULT NOW()
        );

        CREATE TABLE IF NOT EXISTS proctor_frames (
            id          SERIAL PRIMARY KEY,
            attempt_id  INTEGER REFERENCES attempts(id) ON DELETE CASCADE,
            student_id  INTEGER REFERENCES users(id),
            exam_id     INTEGER REFERENCES exams(id),
            filename    TEXT,
            created_at  TIMESTAMPTZ DEFAULT NOW()
        );

        CREATE TABLE IF NOT EXISTS proctor_events (
            id          SERIAL PRIMARY KEY,
            attempt_id  INTEGER REFERENCES attempts(id) ON DELETE CASCADE,
            student_id  INTEGER REFERENCES users(id),
            event_type  TEXT,
            detail      TEXT,
            created_at  TIMESTAMPTZ DEFAULT NOW()
        );

        -- Indexes critical for concurrent exam traffic
        CREATE INDEX IF NOT EXISTS idx_attempts_student_exam
            ON attempts (student_id, exam_id);
        CREATE INDEX IF NOT EXISTS idx_attempts_status
            ON attempts (status);
        CREATE INDEX IF NOT EXISTS idx_attempts_exam_status
            ON attempts (exam_id, status);
        CREATE INDEX IF NOT EXISTS idx_answers_attempt
            ON answers (attempt_id);
        CREATE INDEX IF NOT EXISTS idx_questions_exam
            ON questions (exam_id);
        CREATE INDEX IF NOT EXISTS idx_proctor_events_attempt
            ON proctor_events (attempt_id);
        CREATE INDEX IF NOT EXISTS idx_proctor_frames_attempt
            ON proctor_frames (attempt_id);
        CREATE INDEX IF NOT EXISTS idx_users_role
            ON users (role);
        CREATE INDEX IF NOT EXISTS idx_users_username
            ON users (username);
        """)

        # Seed admin + sample students if empty
        cur.execute("SELECT COUNT(*) FROM users WHERE role = 'admin'")
        if cur.fetchone()[0] == 0:
            cur.execute(
                "INSERT INTO users (username, password_hash, full_name, role, is_master) VALUES (%s, %s, %s, %s, %s)",
                ("admin", generate_password_hash("admin123"), "Master Admin", "admin", 1),
            )
            cur.execute(
                "INSERT INTO users (username, password_hash, full_name, role, class_name) VALUES (%s, %s, %s, %s, %s)",
                ("student1", generate_password_hash("student123"), "Demo Student 1", "student", "SS3"),
            )
            cur.execute(
                "INSERT INTO users (username, password_hash, full_name, role, class_name) VALUES (%s, %s, %s, %s, %s)",
                ("student2", generate_password_hash("student123"), "Demo Student 2", "student", "SS3"),
            )
            print("Seeded default admin + demo students")

        cur.execute("SELECT COUNT(*) FROM settings WHERE key = 'webcam_monitoring_enabled'")
        if cur.fetchone()[0] == 0:
            cur.execute(
                "INSERT INTO settings (key, value) VALUES (%s, %s)",
                ("webcam_monitoring_enabled", "0"),
            )

        cur.close()
        print("CBT PostgreSQL schema ready.")
    finally:
        _connection_pool.putconn(raw)


def ensure_utme_columns(db):
    """No-op: column is part of the base PostgreSQL schema."""
    pass


def seed_utme_subjects_if_needed(db):
    """Create UTME subject banks with sample questions once."""
    ensure_utme_columns(db)
    n = _row_count(db.execute("SELECT COUNT(*) FROM exams WHERE is_utme_subject=1").fetchone())
    if n > 0:
        return
    admin = db.execute("SELECT id FROM users WHERE role='admin' LIMIT 1").fetchone()
    aid = admin[0] if admin else 1
    banks = {
        "Use of English": [
            ("Choose the word nearest in meaning to 'abundant'.", "Scarce", "Plentiful", "Tiny", "Weak", "B"),
            ("The opposite of 'ancient' is", "Old", "Modern", "Historic", "Past", "B"),
            ("Fill in: She ____ to school every day.", "go", "goes", "going", "gone", "B"),
            ("Which is a noun?", "Quickly", "Beautiful", "Happiness", "Run", "C"),
            ("Identify the verb: The boy kicked the ball.", "boy", "kicked", "the", "ball", "B"),
            ("Synonym of 'begin' is", "End", "Start", "Stop", "Close", "B"),
            ("Which sentence is correct?", "He don't know", "He doesn't know", "He no know", "He not know", "B"),
            ("Plural of 'child' is", "Childs", "Children", "Childes", "Childrens", "B"),
        ],
        "Mathematics": [
            ("What is 15 × 4?", "45", "50", "60", "70", "C"),
            ("Square root of 81?", "7", "8", "9", "10", "C"),
            ("25% of 200?", "25", "40", "50", "75", "C"),
            ("12 + 8 × 2?", "40", "28", "32", "24", "B"),
            ("If x + 5 = 12, x = ?", "5", "7", "17", "6", "B"),
            ("Area of a rectangle 5 by 4?", "9", "18", "20", "10", "C"),
            ("How many degrees in a right angle?", "45", "90", "180", "360", "B"),
            ("Simplify 2/4", "1/4", "1/2", "2/2", "3/4", "B"),
        ],
        "Physics": [
            ("SI unit of force is", "Joule", "Newton", "Watt", "Pascal", "B"),
            ("Light travels fastest in", "Water", "Glass", "Vacuum", "Air", "C"),
            ("Instrument to measure temperature", "Barometer", "Thermometer", "Ammeter", "Voltmeter", "B"),
            ("Which is a renewable energy source?", "Coal", "Petrol", "Solar", "Diesel", "C"),
            ("Unit of electric current", "Volt", "Ohm", "Ampere", "Watt", "C"),
            ("Sound cannot travel through", "Air", "Water", "Vacuum", "Iron", "C"),
            ("The force of gravity on Earth is about", "5 N/kg", "10 N/kg", "20 N/kg", "1 N/kg", "B"),
            ("A lever is a", "Simple machine", "Complex machine", "Engine", "Motor", "A"),
        ],
        "Chemistry": [
            ("Chemical symbol for water?", "H2O", "CO2", "O2", "NaCl", "A"),
            ("Symbol for gold?", "Go", "Gd", "Au", "Ag", "C"),
            ("pH of pure water is about", "0", "7", "14", "1", "B"),
            ("NaCl is commonly called", "Sugar", "Salt", "Vinegar", "Chalk", "B"),
            ("Which is a noble gas?", "Oxygen", "Nitrogen", "Helium", "Hydrogen", "C"),
            ("Rusting of iron needs", "Only water", "Only air", "Air and water", "Only oil", "C"),
            ("Atomic number of hydrogen is", "0", "1", "2", "8", "B"),
            ("CO2 is", "Carbon monoxide", "Carbon dioxide", "Calcium oxide", "Chlorine", "B"),
        ],
        "Biology": [
            ("Which organ pumps blood?", "Liver", "Lungs", "Heart", "Kidney", "C"),
            ("Plants absorb which gas?", "Oxygen", "Nitrogen", "Carbon dioxide", "Hydrogen", "C"),
            ("Basic unit of life is the", "Tissue", "Organ", "Cell", "Atom", "C"),
            ("Universal donor blood group?", "A", "B", "AB", "O", "D"),
            ("Photosynthesis occurs mainly in the", "Root", "Stem", "Leaf", "Flower", "C"),
            ("Humans have how many pairs of chromosomes?", "12", "23", "46", "48", "B"),
            ("Which carries oxygen in blood?", "Platelets", "White cells", "Red cells", "Plasma only", "C"),
            ("Largest organ of the human body?", "Liver", "Skin", "Brain", "Heart", "B"),
        ],
        "Economics": [
            ("Economics is mainly about", "Only money", "Scarcity and choice", "Politics only", "Biology", "B"),
            ("Demand curve usually slopes", "Upward", "Downward", "Horizontal only", "Vertical only", "B"),
            ("Money serves as a", "Medium of exchange", "Only decoration", "Weapon", "Food", "A"),
            ("Inflation means", "Falling prices", "Rising general prices", "No prices", "Barter only", "B"),
            ("A market with one seller is", "Perfect competition", "Monopoly", "Oligopoly", "Barter", "B"),
            ("GDP measures", "Only imports", "National output", "Only taxes", "Population", "B"),
            ("Labour is a factor of", "Production", "Consumption only", "Religion", "Weather", "A"),
            ("Opportunity cost is", "Money only", "Next best alternative forgone", "Profit", "Tax", "B"),
        ],
        "Government": [
            ("Democracy means rule by the", "Army", "People", "One king only", "Judges only", "B"),
            ("Nigeria became a republic in", "1960", "1963", "1979", "1999", "B"),
            ("The law-making body is the", "Executive", "Legislature", "Judiciary", "Police", "B"),
            ("Separation of powers was popularized by", "Locke only", "Montesquieu", "Hitler", "Caesar", "B"),
            ("A constitution is", "A party manifesto", "Supreme law of the land", "A novel", "A bill only", "B"),
            ("Local government is the", "Highest tier", "Lowest tier of government", "Army unit", "Court only", "B"),
            ("Franchise means the right to", "Drive", "Vote", "Import", "Preach", "B"),
            ("The judiciary interprets the", "Weather", "Law", "Market", "Sports", "B"),
        ],
        "Literature in English": [
            ("Who wrote Things Fall Apart?", "Soyinka", "Achebe", "Adichie", "Okri", "B"),
            ("A poem of 14 lines is a", "Epic", "Sonnet", "Ode only", "Ballad only", "B"),
            ("The main character in a story is the", "Antagonist", "Protagonist", "Narrator only", "Chorus", "B"),
            ("Drama is meant to be", "Only read silently", "Performed", "Sung only", "Painted", "B"),
            ("Irony is when", "Meaning is opposite of expectation", "All rhyme", "No plot", "Only setting", "A"),
            ("Setting refers to", "Time and place", "Only theme", "Only dialogue", "Only title", "A"),
            ("A novel is", "A short poem", "A long prose narrative", "A play only", "A speech", "B"),
            ("Figures of speech include", "Only numbers", "Metaphor and simile", "Only chapters", "Only plots", "B"),
        ],
    }
    for title, qs in banks.items():
        cur = db.execute(
            """INSERT INTO exams (title, description, duration_minutes, total_questions, pass_mark, is_published, shuffle_questions, is_utme_subject, created_by)
               VALUES (?, ?, 40, ?, 40, 1, 1, 1, ?)""",
            (title, f"UTME subject bank: {title}", len(qs), aid),
        )
        eid = cur.lastrowid
        for i, (q, a, b, c, d, ans) in enumerate(qs, 1):
            db.execute(
                """INSERT INTO questions (exam_id, question_text, option_a, option_b, option_c, option_d, correct_option, marks, question_order)
                   VALUES (?, ?, ?, ?, ?, ?, ?, 1, ?)""",
                (eid, q, a, b, c, d, ans, i),
            )
    db.commit()


def get_setting(key, default="0"):
    try:
        db = get_db()
        row = db.execute("SELECT value FROM settings WHERE key=?", (key,)).fetchone()
        return row["value"] if row else default
    except Exception:
        return default


def set_setting(key, value):
    db = get_db()
    exists = db.execute("SELECT 1 FROM settings WHERE key=?", (key,)).fetchone()
    if exists:
        db.execute("UPDATE settings SET value=?, updated_at=? WHERE key=?",
                   (str(value), datetime.now().isoformat(), key))
    else:
        db.execute("INSERT INTO settings (key, value, updated_at) VALUES (?, ?, ?)",
                   (key, str(value), datetime.now().isoformat()))
    db.commit()



def serious_violation_count(db, attempt_id):
    try:
        return _row_count(db.execute(
            """SELECT COUNT(*) FROM proctor_events
               WHERE attempt_id=? AND event_type IN
               ('tab_switch','fullscreen_exit','focus_lost','page_leave_attempt')""",
            (attempt_id,)
        ).fetchone())
    except Exception:
        return 0


def ensure_attempt_lock_columns(db):
    """No-op: all lock columns are part of the base PostgreSQL schema."""
    pass


def login_required(f):
    @wraps(f)
    def decorated(*args, **kwargs):
        if "user_id" not in session:
            flash("Please log in first.", "warning")
            return redirect(url_for("login"))
        return f(*args, **kwargs)
    return decorated


def admin_required(f):
    @wraps(f)
    def decorated(*args, **kwargs):
        if "user_id" not in session or session.get("role") != "admin":
            flash("Admin access required.", "danger")
            return redirect(url_for("dashboard"))
        return f(*args, **kwargs)
    return decorated



def master_required(f):
    @wraps(f)
    def decorated(*args, **kwargs):
        if "user_id" not in session or session.get("role") not in ("admin", "master"):
            flash("Admin access required.", "danger")
            return redirect(url_for("dashboard"))
        if not session.get("is_master"):
            flash("Only the Master Admin can do this.", "danger")
            return redirect(url_for("dashboard"))
        return f(*args, **kwargs)
    return decorated

def student_required(f):
    @wraps(f)
    def decorated(*args, **kwargs):
        if "user_id" not in session or session.get("role") != "student":
            flash("Student access required.", "danger")
            return redirect(url_for("dashboard"))
        return f(*args, **kwargs)
    return decorated


def _page_text_multicolumn(page):
    """Extract text from a pdfplumber page, preferring column-aware order.
    Helps with 2-column JAMB/WAEC-style past papers.
    """
    try:
        words = page.extract_words(use_text_flow=False, keep_blank_chars=False) or []
        if len(words) < 8:
            return page.extract_text() or ""
        width = float(page.width or 1)
        # Split into left / right columns by median x0
        xs = sorted(float(w["x0"]) for w in words)
        median_x = xs[len(xs) // 2]
        # If the page is clearly single-column, don't force a split
        left_count = sum(1 for w in words if float(w["x0"]) < median_x)
        right_count = len(words) - left_count
        if min(left_count, right_count) < max(5, len(words) * 0.15):
            return page.extract_text() or ""

        def col_text(col_words):
            # Group by approximate line (top)
            lines = {}
            for w in col_words:
                top = round(float(w["top"]) / 3) * 3  # bucket
                lines.setdefault(top, []).append(w)
            out = []
            for top in sorted(lines.keys()):
                line_words = sorted(lines[top], key=lambda w: float(w["x0"]))
                out.append(" ".join(w["text"] for w in line_words))
            return "\n".join(out)

        left = [w for w in words if float(w["x0"]) < width * 0.48]
        right = [w for w in words if float(w["x0"]) >= width * 0.48]
        # Read left column fully, then right (typical exam layout)
        parts = []
        if left:
            parts.append(col_text(left))
        if right:
            parts.append(col_text(right))
        return "\n\n".join(parts)
    except Exception:
        return page.extract_text() or ""


def extract_text_from_pdf(file_bytes):
    """Extract text from a PDF. Tries digital text (column-aware), then OCR."""
    text = ""
    try:
        with pdfplumber.open(BytesIO(file_bytes)) as pdf:
            for page in pdf.pages:
                page_text = _page_text_multicolumn(page)
                if not page_text.strip():
                    page_text = page.extract_text() or ""
                text += page_text + "\n\n"
    except Exception as e:
        print("pdfplumber error:", e)
    if len(text.strip()) < 80 and OCR_AVAILABLE:
        try:
            images = convert_from_bytes(file_bytes, dpi=220)
            ocr_text = []
            for img in images:
                ocr_text.append(pytesseract.image_to_string(img))
            text = "\n\n".join(ocr_text)
        except Exception as e:
            print("OCR error:", e)
    return text


def _extract_answer_key_map(text):
    """Parse answer-key blocks like:
       1-A, 2-C, 3-D
       1. A  2. B  3. C
       Answers: 1A 2B 3C
    Returns dict { '1': 'A', '2': 'C', ... }
    """
    key_map = {}
    # Prefer a section after the word Answers / Answer Key / Marking Scheme
    section = text
    m = re.search(
        r"(?:answers?|answer\s*key|marking\s*scheme|keys?)\s*[:\-]?\s*(.{10,1200})$",
        text,
        re.I | re.DOTALL,
    )
    if m:
        section = m.group(1)

    patterns = [
        # 1-A, 2.B, 3)C, 4: D
        r"(\d+)\s*[\-\.\)\:]\s*([A-Ea-e])\b",
        # 1A 2B 3C (no separator)
        r"(\d+)\s*([A-Ea-e])(?=\s+\d|\s*$|,|;)",
    ]
    for pat in patterns:
        for num, letter in re.findall(pat, section):
            if num not in key_map:
                key_map[num] = letter.upper()
    return key_map


def parse_questions_from_text(raw_text):
    """Parse MCQs from extracted PDF text. Applies global answer key if present."""
    text = raw_text.replace("\r", "\n")
    text = re.sub(r"[ \t]+\n", "\n", text)
    text = re.sub(r"\n{3,}", "\n\n", text)

    answer_key = _extract_answer_key_map(text)

    questions = []
    q_pattern = re.compile(
        r"(?:^|\n)\s*(?:Q(?:uestion)?\s*)?(\d+)[\.\)\:]\s*(.+?)"
        r"(?=(?:\n\s*(?:Q(?:uestion)?\s*)?\d+[\.\)\:])|\Z)",
        re.DOTALL | re.IGNORECASE,
    )
    matches = list(q_pattern.finditer(text))
    if not matches:
        questions = _fallback_parse(text)
    else:
        for m in matches:
            q_num = m.group(1)
            block = m.group(2).strip()
            # Strip trailing answer-key noise from the block
            block = re.sub(
                r"\n\s*(?:answers?|answer\s*key|marking\s*scheme).*$",
                "",
                block,
                flags=re.I | re.DOTALL,
            )
            options = {}
            correct = None

            # Vertical options: A. / A) / A - / (A)
            opt_pattern = re.compile(
                r"(?:^|\n)\s*(?:\(([A-Ea-e])\)|([A-Ea-e])[\.\)\-])\s+(.+?)"
                r"(?=(?:\n\s*(?:\([A-Ea-e]\)|[A-Ea-e][\.\)\-]))|\Z)",
                re.DOTALL,
            )
            opt_matches = list(opt_pattern.finditer(block))
            if opt_matches:
                first_opt_start = opt_matches[0].start()
                q_text = block[:first_opt_start].strip()
                for om in opt_matches:
                    letter = (om.group(1) or om.group(2) or "").upper()
                    opt_text = (om.group(3) or "").strip()
                    opt_text = re.sub(
                        r"\s*(Answer|Ans|Correct)[\s\:\.].*$",
                        "",
                        opt_text,
                        flags=re.I,
                    )
                    if letter and opt_text:
                        options[letter] = opt_text
            else:
                q_text = block
                # Inline: A) foo  B) bar  C) baz
                inline = re.findall(
                    r"(?:\(([A-D])\)|([A-D])[\.\)])\s*([^A-D\(\n]+?)(?=\s*(?:\([A-D]\)|[A-D][\.\)])|$)",
                    block,
                    re.I,
                )
                if inline:
                    q_text = re.split(r"(?:\([A-D]\)|[A-D][\.\)])", block, maxsplit=1)[0].strip()
                    for g1, g2, ot in inline:
                        letter = (g1 or g2 or "").upper()
                        if letter:
                            options[letter] = ot.strip()

            ans_match = re.search(
                r"(?:Answer|Ans|Correct\s*Option)\s*[:\-]?\s*([A-E])\b",
                block,
                re.I,
            )
            if ans_match:
                correct = ans_match.group(1).upper()
            elif q_num in answer_key:
                correct = answer_key[q_num]

            q_text = re.sub(r"\s+", " ", q_text).strip()
            if q_text and len(options) >= 2:
                questions.append({
                    "question_text": q_text,
                    "options": options,
                    "correct_option": correct,
                    "raw_number": q_num,
                })

    # Apply answer key to any still-missing corrects (fallback path too)
    if answer_key:
        for q in questions:
            if not q.get("correct_option") and q.get("raw_number") in answer_key:
                q["correct_option"] = answer_key[q["raw_number"]]

    return questions


def _fallback_parse(text):
    """Line-oriented parser for loosely formatted past papers."""
    questions = []
    lines = [l.strip() for l in text.split("\n") if l.strip()]
    current = None
    for line in lines:
        num_match = re.match(r"^(?:Q(?:uestion)?\s*)?(\d+)[\.\)\:]\s*(.+)", line, re.I)
        opt_match = re.match(r"^(?:\(([A-Ea-e])\)|([A-Ea-e])[\.\)\-])\s*(.+)", line)
        if num_match:
            if current and current.get("options"):
                questions.append(current)
            current = {
                "question_text": num_match.group(2),
                "options": {},
                "correct_option": None,
                "raw_number": num_match.group(1),
            }
        elif opt_match and current is not None:
            letter = (opt_match.group(1) or opt_match.group(2) or "").upper()
            if letter:
                current["options"][letter] = opt_match.group(3).strip()
        elif current and not current.get("options"):
            current["question_text"] += " " + line
    if current and current.get("options"):
        questions.append(current)
    return questions


@app.context_processor
def inject_student_notif():
    if session.get("role") != "student":
        return {}
    try:
        db = get_db()
        n = _row_count(db.execute(
            "SELECT COUNT(*) FROM announcements WHERE is_active=1"
        ).fetchone())
        return {"notif_count": n}
    except Exception:
        return {"notif_count": 0}


@app.route("/")
def index():
    if "user_id" in session:
        return redirect(url_for("dashboard"))
    return redirect(url_for("login"))


@app.route("/login", methods=["GET", "POST"])
def login():
    if request.method == "POST":
        username = request.form.get("username", "").strip()
        password = request.form.get("password", "")
        db = get_db()
        user = db.execute(
            "SELECT * FROM users WHERE username = ? AND is_active = 1", (username,)
        ).fetchone()
        if user and check_password_hash(user["password_hash"], password):
            session.clear()
            session["user_id"] = user["id"]
            session["username"] = user["username"]
            session["full_name"] = user["full_name"]
            session["role"] = user["role"]
            # Master flag from DB (default admin account is seeded with is_master=1)
            try:
                session["is_master"] = bool(user["is_master"])
            except (KeyError, IndexError, TypeError):
                session["is_master"] = (user["username"] == "admin")
            flash(f"Welcome, {user['full_name']}!", "success")
            return redirect(url_for("dashboard"))
        flash("Invalid username or password.", "danger")
    return render_template("login.html")



@app.route("/directory")
@app.route("/staff")
@login_required
@admin_required
def public_directory():
    """Public staff board — names only, no login, no credentials."""
    db = get_db()
    try:
        admins = db.execute(
            """SELECT full_name, username, is_master, is_active, created_at
               FROM users WHERE role IN ('admin', 'master') AND is_active=1
               ORDER BY is_master DESC, full_name"""
        ).fetchall()
    except Exception:
        admins = db.execute(
            """SELECT full_name, username, is_active, created_at
               FROM users WHERE role='admin' AND is_active=1
               ORDER BY full_name"""
        ).fetchall()
    try:
        live_count = _row_count(db.execute(
            "SELECT COUNT(*) FROM attempts WHERE status='in_progress'"
        ).fetchone())
        exam_count = _row_count(db.execute(
            "SELECT COUNT(*) FROM exams WHERE is_published=1"
        ).fetchone())
        student_count = _row_count(db.execute(
            "SELECT COUNT(*) FROM users WHERE role='student' AND is_active=1"
        ).fetchone())
    except Exception:
        live_count = exam_count = student_count = 0
    published = db.execute(
        """SELECT title, duration_minutes, total_questions
           FROM exams WHERE is_published=1 ORDER BY title LIMIT 20"""
    ).fetchall()
    return render_template(
        "public_directory.html",
        admins=admins,
        live_count=live_count,
        exam_count=exam_count,
        student_count=student_count,
        published=published,
    )


@app.route("/logout")
def logout():
    session.clear()
    flash("Logged out successfully.", "info")
    return redirect(url_for("login"))


@app.route("/dashboard")
@login_required
def dashboard():
    db = get_db()
    if session.get("role") == "admin":
        try:
            return _admin_dashboard(db)
        except Exception as e:
            import traceback
            traceback.print_exc()
            flash(f"Dashboard error: {e}", "danger")
            return render_template(
                "admin_dashboard.html",
                stats={"exams": 0, "students": 0, "attempts": 0, "published": 0, "drafts": 0, "in_progress": 0},
                recent_exams=[],
                recent_activity=[],
                notifications=[],
                activity_days=[],
                max_count=1,
                chart_points=[],
                unread_msgs=0,
            )

    # Student dashboard
    try:
        seed_utme_subjects_if_needed(db)
    except Exception:
        pass
    exams = db.execute(
        """SELECT e.*,
                  (SELECT COUNT(*) FROM attempts a
                   WHERE a.exam_id = e.id AND a.student_id = ? AND a.status = 'submitted') as taken,
                  (SELECT id FROM attempts a
                   WHERE a.exam_id = e.id AND a.student_id = ? AND a.status = 'in_progress'
                   LIMIT 1) as active_attempt_id
           FROM exams e WHERE e.is_published = 1 ORDER BY e.created_at DESC""",
        (session["user_id"], session["user_id"])
    ).fetchall()
    results = db.execute(
        """SELECT a.*, e.title as exam_title, e.pass_mark
           FROM attempts a
           JOIN exams e ON a.exam_id = e.id
           WHERE a.student_id = ? AND a.status = 'submitted'
           ORDER BY a.submitted_at DESC LIMIT 10""",
        (session["user_id"],)
    ).fetchall()
    completed = _row_count(db.execute(
        "SELECT COUNT(*) FROM attempts WHERE student_id=? AND status='submitted'",
        (session["user_id"],)
    ).fetchone())
    # Fallback: if query returned rows but count is 0, trust len(results)
    if completed == 0 and results:
        completed = len(results)
    avg_row = db.execute(
        """SELECT AVG(percentage) FROM attempts
           WHERE student_id=? AND status='submitted'""",
        (session["user_id"],)
    ).fetchone()
    try:
        avg_val = list(avg_row.values())[0] if isinstance(avg_row, dict) else (avg_row[0] if avg_row else None)
    except Exception:
        avg_val = None
    avg_score = round(avg_val, 0) if avg_val is not None else 0
    available = sum(1 for e in exams if not int(e["taken"] or 0))
    try:
        announcements = db.execute(
            """SELECT id, title, body, created_at FROM announcements
               WHERE is_active=1 ORDER BY created_at DESC LIMIT 5"""
        ).fetchall()
    except Exception:
        announcements = []
    stats = {
        "available": available,
        "completed": completed,
        "avg_score": int(avg_score),
        "upcoming": available,
    }
    return render_template(
        "student_dashboard.html",
        exams=exams,
        results=results,
        stats=stats,
        announcements=announcements,
    )


def _admin_dashboard(db):
    stats = {
        "exams": _row_count(db.execute("SELECT COUNT(*) FROM exams").fetchone()),
        "students": _row_count(db.execute("SELECT COUNT(*) FROM users WHERE role='student'").fetchone()),
        "attempts": _row_count(db.execute("SELECT COUNT(*) FROM attempts WHERE status='submitted'").fetchone()),
        "published": _row_count(db.execute("SELECT COUNT(*) FROM exams WHERE is_published=1").fetchone()),
        "drafts": _row_count(db.execute("SELECT COUNT(*) FROM exams WHERE is_published=0").fetchone()),
        "in_progress": _row_count(db.execute("SELECT COUNT(*) FROM attempts WHERE status='in_progress'").fetchone()),
    }
    recent_exams = db.execute(
        "SELECT * FROM exams ORDER BY created_at DESC LIMIT 5"
    ).fetchall()

    recent_activity = []
    for e in list(recent_exams)[:3]:
        recent_activity.append({
            "text": f'Exam "{e["title"]}" — {"Published" if e["is_published"] else "Draft"}',
            "time": _fmt_dt(e["created_at"]),
            "color": "#3b82f6",
            "icon": "file-earmark"
        })
    recent_attempts = db.execute(
        """SELECT a.submitted_at, u.full_name, e.title
           FROM attempts a
           JOIN users u ON a.student_id = u.id
           JOIN exams e ON a.exam_id = e.id
           WHERE a.status='submitted'
           ORDER BY a.submitted_at DESC LIMIT 5"""
    ).fetchall()
    for a in recent_attempts:
        recent_activity.append({
            "text": f'{(a["full_name"] or "Student")} completed "{a["title"]}"',
            "time": _fmt_dt(a["submitted_at"]),
            "color": "#22c55e",
            "icon": "person-check"
        })

    notifications = []
    writing = db.execute(
        """SELECT u.full_name, e.title, a.started_at
           FROM attempts a
           JOIN users u ON a.student_id = u.id
           JOIN exams e ON a.exam_id = e.id
           WHERE a.status='in_progress'
           ORDER BY a.started_at DESC LIMIT 5"""
    ).fetchall()
    for w in writing:
        notifications.append({
            "title": f'{(w["full_name"] or "Student")} is writing an exam',
            "sub": w["title"],
            "time": _fmt_dt(w["started_at"]),
            "color": "#2563eb",
            "icon": "pencil"
        })
    for a in list(recent_attempts)[:3]:
        notifications.append({
            "title": f'{(a["full_name"] or "Student")} finished an exam',
            "sub": a["title"],
            "time": _fmt_dt(a["submitted_at"]),
            "color": "#16a34a",
            "icon": "check2-circle"
        })
    new_students = db.execute(
        """SELECT full_name, username, created_at FROM users
           WHERE role='student' ORDER BY created_at DESC LIMIT 3"""
    ).fetchall()
    for s in new_students:
        notifications.append({
            "title": f'New student: {s["full_name"] or s["username"]}',
            "sub": "Registered in the system",
            "time": _fmt_dt(s["created_at"]),
            "color": "#7c3aed",
            "icon": "person-plus"
        })

    activity_days = []
    today = date.today()
    max_count = 1
    for i in range(6, -1, -1):
        d = today - timedelta(days=i)
        cnt = _row_count(db.execute(
            "SELECT COUNT(*) FROM attempts WHERE (started_at::date = %s::date) OR (submitted_at::date = %s::date)",
            (d.isoformat(), d.isoformat())
        ).fetchone())
        activity_days.append({"label": d.strftime("%a"), "count": cnt, "date": d.isoformat()})
        if cnt > max_count:
            max_count = cnt

    chart_points = []
    for i, d in enumerate(activity_days):
        x = 30 + i * 55
        y = 170 - ((d["count"] / max_count) * 140 if max_count else 0)
        chart_points.append({"x": round(x, 1), "y": round(y, 1), "c": d["count"]})

    unread_msgs = _row_count(db.execute(
        "SELECT COUNT(*) FROM messages WHERE (receiver_id=? OR receiver_id IS NULL) AND is_read=0 AND sender_id!=?",
        (session["user_id"], session["user_id"])
    ).fetchone())

    return render_template(
        "admin_dashboard.html",
        stats=stats,
        recent_exams=recent_exams,
        recent_activity=recent_activity,
        notifications=notifications,
        activity_days=activity_days,
        max_count=max_count,
        chart_points=chart_points,
        unread_msgs=unread_msgs,
    )


@app.route("/admin/exams/<int:exam_id>/force-start", methods=["GET", "POST"])
@login_required
@admin_required
def force_start_exam(exam_id):
    """Admin prompts one or all students to start the exam immediately."""
    db = get_db()
    exam = db.execute("SELECT * FROM exams WHERE id=?", (exam_id,)).fetchone()
    if not exam:
        flash("Exam not found.", "danger")
        return redirect(url_for("admin_exams"))
    if not exam["is_published"]:
        flash("Publish the exam first before force-starting.", "warning")
        return redirect(url_for("admin_exams"))

    students = db.execute(
        """SELECT u.id, u.username, u.full_name, u.class_name,
                  (SELECT status FROM attempts a WHERE a.exam_id=? AND a.student_id=u.id
                   ORDER BY a.id DESC LIMIT 1) as last_status
           FROM users u WHERE u.role='student' AND u.is_active=1
           ORDER BY u.full_name""",
        (exam_id,)
    ).fetchall()

    if request.method == "POST":
        ensure_attempt_lock_columns(db)
        target = request.form.get("target", "all")
        student_ids = []
        if target == "all":
            student_ids = [s["id"] for s in students]
        else:
            sid = request.form.get("student_id", type=int)
            if sid:
                student_ids = [sid]
        started = 0
        skipped = 0
        now = datetime.now().isoformat()
        for sid in student_ids:
            existing = db.execute(
                """SELECT * FROM attempts WHERE exam_id=? AND student_id=?
                   AND status IN ('in_progress', 'submitted')
                   ORDER BY id DESC LIMIT 1""",
                (exam_id, sid)
            ).fetchone()
            if existing and existing["status"] == "submitted":
                skipped += 1
                continue
            if existing and existing["status"] == "in_progress":
                db.execute(
                    "UPDATE attempts SET force_started=1, is_locked=0 WHERE id=?",
                    (existing["id"],)
                )
                started += 1
            else:
                db.execute(
                    """INSERT INTO attempts (exam_id, student_id, started_at, status, force_started)
                       VALUES (?, ?, ?, 'in_progress', 1)""",
                    (exam_id, sid, now)
                )
                started += 1
            try:
                db.execute(
                    """INSERT INTO proctor_events (attempt_id, student_id, event_type, detail)
                       VALUES (
                         (SELECT id FROM attempts WHERE exam_id=? AND student_id=? AND status='in_progress'
                          ORDER BY id DESC LIMIT 1),
                         ?, 'force_start', 'Admin forced exam start'
                       )""",
                    (exam_id, sid, sid)
                )
            except Exception:
                pass
        db.commit()
        flash(
            f"Force-start sent to {started} student(s)."
            + (f" {skipped} skipped (already submitted)." if skipped else "")
            + " They will be prompted to enter the exam.",
            "success"
        )
        return redirect(url_for("admin_exams"))

    return render_template("admin_force_start.html", exam=exam, students=students)


@app.route("/api/student/attempt-status/<int:attempt_id>")
@login_required
@student_required
def student_attempt_status(attempt_id):
    """Student exam page polls this for live lock / submit state."""
    db = get_db()
    try:
        ensure_attempt_lock_columns(db)
    except Exception:
        pass
    attempt = db.execute(
        "SELECT id, status, is_locked, force_started, review_requested FROM attempts WHERE id=? AND student_id=?",
        (attempt_id, session["user_id"])
    ).fetchone()
    if not attempt:
        return jsonify({"ok": False}), 404
    locked = False
    try:
        locked = bool(attempt["is_locked"])
    except Exception:
        locked = False
    return jsonify({
        "ok": True,
        "status": attempt["status"],
        "is_locked": locked,
        "force_started": bool(attempt["force_started"]) if "force_started" in attempt else False,
        "review_requested": bool(attempt["review_requested"]) if "review_requested" in attempt else False,
    })


@app.route("/api/student/pending-force")
@login_required
@student_required
def student_pending_force():
    """Student client polls this; if admin force-started an exam, redirect them."""
    db = get_db()
    try:
        ensure_attempt_lock_columns(db)
    except Exception:
        pass
    try:
        row = db.execute(
            """SELECT a.id as attempt_id, a.exam_id, e.title, a.is_locked
               FROM attempts a
               JOIN exams e ON a.exam_id = e.id
               WHERE a.student_id=? AND a.status='in_progress' AND a.force_started=1
               ORDER BY a.started_at DESC LIMIT 1""",
            (session["user_id"],)
        ).fetchone()
    except Exception:
        row = None
    if not row:
        return jsonify({"pending": False})
    return jsonify({
        "pending": True,
        "attempt_id": row["attempt_id"],
        "exam_id": row["exam_id"],
        "title": row["title"],
        "locked": bool(row["is_locked"]) if row["is_locked"] is not None else False,
        "url": url_for("take_exam", attempt_id=row["attempt_id"]),
    })


@app.route("/admin/exams")
@login_required
@admin_required
def admin_exams():
    db = get_db()
    exams = db.execute(
        """SELECT e.*, 
                  (SELECT COUNT(*) FROM questions q WHERE q.exam_id = e.id) as q_count,
                  (SELECT COUNT(*) FROM attempts a WHERE a.exam_id = e.id AND a.status='submitted') as attempt_count
           FROM exams e ORDER BY e.created_at DESC"""
    ).fetchall()
    return render_template("admin_exams.html", exams=exams)


@app.route("/admin/exams/create", methods=["GET", "POST"])
@login_required
@admin_required
def create_exam():
    if request.method == "POST":
        is_utme = 1 if request.form.get("is_utme_subject") else 0
        title = request.form.get("title", "").strip()
        description = request.form.get("description", "").strip()
        duration = int(request.form.get("duration_minutes") or 30)
        pass_mark = int(request.form.get("pass_mark") or 40)
        shuffle = 1 if request.form.get("shuffle_questions") else 0
        if not title:
            flash("Title is required.", "danger")
            return render_template("exam_form.html", exam=None)
        db = get_db()
        ensure_utme_columns(db)
        cur = db.execute(
            """INSERT INTO exams (title, description, duration_minutes, pass_mark, shuffle_questions, is_utme_subject, created_by)
               VALUES (?, ?, ?, ?, ?, ?, ?)""",
            (title, description, duration, pass_mark, shuffle, is_utme, session["user_id"])
        )
        db.commit()
        flash("Exam created. Now add questions.", "success")
        return redirect(url_for("manage_questions", exam_id=cur.lastrowid))
    return render_template("exam_form.html", exam=None)


@app.route("/admin/exams/<int:exam_id>/edit", methods=["GET", "POST"])
@login_required
@admin_required
def edit_exam(exam_id):
    db = get_db()
    exam = db.execute("SELECT * FROM exams WHERE id = ?", (exam_id,)).fetchone()
    if not exam:
        flash("Exam not found.", "danger")
        return redirect(url_for("admin_exams"))
    if request.method == "POST":
        title = request.form.get("title", "").strip()
        description = request.form.get("description", "").strip()
        duration = int(request.form.get("duration_minutes") or 30)
        pass_mark = int(request.form.get("pass_mark") or 40)
        shuffle = 1 if request.form.get("shuffle_questions") else 0
        is_published = 1 if request.form.get("is_published") else 0
        db.execute(
            """UPDATE exams SET title=?, description=?, duration_minutes=?, pass_mark=?,
               shuffle_questions=?, is_published=? WHERE id=?""",
            (title, description, duration, pass_mark, shuffle, is_published, exam_id)
        )
        qcount = db.execute("SELECT COUNT(*) FROM questions WHERE exam_id=?", (exam_id,)).fetchone()[0]
        db.execute("UPDATE exams SET total_questions=? WHERE id=?", (qcount, exam_id))
        db.commit()
        flash("Exam updated.", "success")
        return redirect(url_for("admin_exams"))
    return render_template("exam_form.html", exam=exam)


@app.route("/admin/exams/<int:exam_id>/delete", methods=["POST"])
@login_required
@admin_required
def delete_exam(exam_id):
    db = get_db()
    db.execute("DELETE FROM questions WHERE exam_id = ?", (exam_id,))
    db.execute("DELETE FROM exams WHERE id = ?", (exam_id,))
    db.commit()
    flash("Exam deleted.", "info")
    return redirect(url_for("admin_exams"))


@app.route("/admin/exams/<int:exam_id>/publish", methods=["POST"])
@login_required
@admin_required
def publish_exam(exam_id):
    db = get_db()
    current = db.execute("SELECT is_published FROM exams WHERE id=?", (exam_id,)).fetchone()
    new_val = 0 if current["is_published"] else 1
    db.execute("UPDATE exams SET is_published=? WHERE id=?", (new_val, exam_id))
    db.commit()
    flash("Exam " + ("published" if new_val else "unpublished") + ".", "success")
    return redirect(url_for("admin_exams"))


@app.route("/admin/exams/<int:exam_id>/questions")
@login_required
@admin_required
def manage_questions(exam_id):
    db = get_db()
    exam = db.execute("SELECT * FROM exams WHERE id=?", (exam_id,)).fetchone()
    if not exam:
        flash("Exam not found.", "danger")
        return redirect(url_for("admin_exams"))
    questions = db.execute(
        "SELECT * FROM questions WHERE exam_id=? ORDER BY question_order, id", (exam_id,)
    ).fetchall()
    return render_template("manage_questions.html", exam=exam, questions=questions)


@app.route("/admin/exams/<int:exam_id>/questions/add", methods=["GET", "POST"])
@login_required
@admin_required
def add_question(exam_id):
    db = get_db()
    exam = db.execute("SELECT * FROM exams WHERE id=?", (exam_id,)).fetchone()
    if not exam:
        flash("Exam not found.", "danger")
        return redirect(url_for("admin_exams"))
    if request.method == "POST":
        q_text = request.form.get("question_text", "").strip()
        opt_a = request.form.get("option_a", "").strip()
        opt_b = request.form.get("option_b", "").strip()
        opt_c = request.form.get("option_c", "").strip()
        opt_d = request.form.get("option_d", "").strip()
        opt_e = request.form.get("option_e", "").strip()
        correct = request.form.get("correct_option", "A").upper()
        marks = int(request.form.get("marks") or 1)
        if not q_text or not opt_a or not opt_b:
            flash("Question text and at least options A & B are required.", "danger")
            return render_template("question_form.html", exam=exam, question=None)
        max_order = _row_count(db.execute(
            "SELECT COALESCE(MAX(question_order), 0) AS c FROM questions WHERE exam_id=?", (exam_id,)
        ).fetchone())
        db.execute(
            """INSERT INTO questions (exam_id, question_text, option_a, option_b, option_c, option_d, option_e,
               correct_option, marks, question_order)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (exam_id, q_text, opt_a, opt_b, opt_c or None, opt_d or None, opt_e or None,
             correct, marks, max_order + 1)
        )
        qcount = _row_count(db.execute("SELECT COUNT(*) FROM questions WHERE exam_id=?", (exam_id,)).fetchone())
        db.execute("UPDATE exams SET total_questions=? WHERE id=?", (qcount, exam_id))
        db.commit()
        flash("Question added.", "success")
        return redirect(url_for("manage_questions", exam_id=exam_id))
    return render_template("question_form.html", exam=exam, question=None)


@app.route("/admin/questions/<int:qid>/edit", methods=["GET", "POST"])
@login_required
@admin_required
def edit_question(qid):
    db = get_db()
    question = db.execute("SELECT * FROM questions WHERE id=?", (qid,)).fetchone()
    if not question:
        flash("Question not found.", "danger")
        return redirect(url_for("admin_exams"))
    exam = db.execute("SELECT * FROM exams WHERE id=?", (question["exam_id"],)).fetchone()
    if request.method == "POST":
        db.execute(
            """UPDATE questions SET question_text=?, option_a=?, option_b=?, option_c=?,
               option_d=?, option_e=?, correct_option=?, marks=? WHERE id=?""",
            (
                request.form.get("question_text", "").strip(),
                request.form.get("option_a", "").strip(),
                request.form.get("option_b", "").strip(),
                request.form.get("option_c", "").strip() or None,
                request.form.get("option_d", "").strip() or None,
                request.form.get("option_e", "").strip() or None,
                request.form.get("correct_option", "A").upper(),
                int(request.form.get("marks") or 1),
                qid
            )
        )
        db.commit()
        flash("Question updated.", "success")
        return redirect(url_for("manage_questions", exam_id=question["exam_id"]))
    return render_template("question_form.html", exam=exam, question=question)


@app.route("/admin/questions/<int:qid>/delete", methods=["POST"])
@login_required
@admin_required
def delete_question(qid):
    db = get_db()
    q = db.execute("SELECT exam_id FROM questions WHERE id=?", (qid,)).fetchone()
    if q:
        db.execute("DELETE FROM questions WHERE id=?", (qid,))
        qcount = _row_count(db.execute("SELECT COUNT(*) FROM questions WHERE exam_id=?", (q["exam_id"],)).fetchone())
        db.execute("UPDATE exams SET total_questions=? WHERE id=?", (qcount, q["exam_id"]))
        db.commit()
        flash("Question deleted.", "info")
        return redirect(url_for("manage_questions", exam_id=q["exam_id"]))
    return redirect(url_for("admin_exams"))


@app.route("/admin/exams/<int:exam_id>/upload_pdf", methods=["GET", "POST"])
@login_required
@admin_required
def upload_pdf(exam_id):
    db = get_db()
    exam = db.execute("SELECT * FROM exams WHERE id=?", (exam_id,)).fetchone()
    if not exam:
        flash("Exam not found.", "danger")
        return redirect(url_for("admin_exams"))
    if request.method == "POST":
        if "pdf_file" not in request.files:
            flash("No file selected.", "danger")
            return redirect(request.url)
        f = request.files["pdf_file"]
        if not f.filename or not f.filename.lower().endswith(".pdf"):
            flash("Please upload a PDF file.", "danger")
            return redirect(request.url)
        file_bytes = f.read()
        raw_text = extract_text_from_pdf(file_bytes)
        if not raw_text.strip():
            flash("Could not extract text from PDF. Try a clearer/typed PDF.", "danger")
            return redirect(request.url)
        parsed = parse_questions_from_text(raw_text)
        import json
        imp_dir = os.path.join(BASE_DIR, "data", "pdf_import")
        os.makedirs(imp_dir, exist_ok=True)
        imp_path = os.path.join(imp_dir, f"exam_{exam_id}_user_{session['user_id']}.json")
        with open(imp_path, "w", encoding="utf-8") as f:
            json.dump({
                "exam_id": exam_id,
                "questions": parsed,
                "raw_preview": raw_text[:5000],
            }, f)
        session["pdf_import_file"] = imp_path
        flash(f"Extracted {len(parsed)} possible questions. Please review and confirm.", "info")
        return redirect(url_for("review_pdf_import", exam_id=exam_id))
    return render_template("upload_pdf.html", exam=exam, ocr_available=OCR_AVAILABLE)


@app.route("/admin/exams/<int:exam_id>/review_import", methods=["GET", "POST"])
@login_required
@admin_required
def review_pdf_import(exam_id):
    import json
    data = None
    imp_path = session.get("pdf_import_file")
    if imp_path and os.path.exists(imp_path):
        try:
            with open(imp_path, "r", encoding="utf-8") as f:
                data = json.load(f)
        except Exception as e:
            print("pdf import load error:", e)
            data = None
    if not data:
        data = session.get("pdf_import")  # legacy fallback
    if not data or int(data.get("exam_id") or 0) != int(exam_id):
        flash("No import data found. Please upload again.", "warning")
        return redirect(url_for("upload_pdf", exam_id=exam_id))

    questions = data.get("questions") or []
    # Normalize options to plain dicts for the template
    for q in questions:
        opts = q.get("options") or {}
        if not isinstance(opts, dict):
            opts = {}
        q["options"] = {str(k).upper(): str(v) for k, v in opts.items() if v}
        if q.get("correct_option"):
            q["correct_option"] = str(q["correct_option"]).upper()

    db = get_db()
    exam = db.execute("SELECT * FROM exams WHERE id=?", (exam_id,)).fetchone()
    if not exam:
        flash("Exam not found.", "danger")
        return redirect(url_for("admin_exams"))

    if request.method == "POST":
        selected = request.form.getlist("import_q")
        imported = 0
        max_order = _row_count(db.execute(
            "SELECT COALESCE(MAX(question_order), 0) AS c FROM questions WHERE exam_id=?", (exam_id,)
        ).fetchone())
        for idx_str in selected:
            try:
                idx = int(idx_str)
            except ValueError:
                continue
            if idx < 0 or idx >= len(questions):
                continue
            q = questions[idx]
            correct = (request.form.get(f"correct_{idx}") or q.get("correct_option") or "A").upper()
            if correct not in "ABCDE":
                correct = "A"
            opts = {}
            for letter in "ABCDE":
                val = (request.form.get(f"opt_{idx}_{letter}") or "").strip()
                if val:
                    opts[letter] = val
            if len(opts) < 2:
                opts = q.get("options") or {}
            q_text = (request.form.get(f"qtext_{idx}") or q.get("question_text") or "").strip()
            if not q_text or len(opts) < 2:
                continue
            db.execute(
                """INSERT INTO questions (exam_id, question_text, option_a, option_b, option_c, option_d, option_e,
                   correct_option, marks, question_order)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, 1, ?)""",
                (
                    exam_id, q_text,
                    opts.get("A") or "",
                    opts.get("B") or "",
                    opts.get("C"),
                    opts.get("D"),
                    opts.get("E"),
                    correct,
                    max_order + imported + 1,
                ),
            )
            imported += 1
        qcount = _row_count(db.execute(
            "SELECT COUNT(*) AS c FROM questions WHERE exam_id=?", (exam_id,)
        ).fetchone())
        db.execute("UPDATE exams SET total_questions=? WHERE id=?", (qcount, exam_id))
        db.commit()
        session.pop("pdf_import", None)
        session.pop("pdf_import_file", None)
        try:
            if imp_path and os.path.exists(imp_path):
                os.remove(imp_path)
        except Exception:
            pass
        flash(f"Successfully imported {imported} questions.", "success")
        return redirect(url_for("manage_questions", exam_id=exam_id))

    return render_template(
        "review_import.html",
        exam=exam,
        questions=questions,
        raw_preview=data.get("raw_preview") or "",
    )


@app.route("/admin/students")
@login_required
@admin_required
def admin_students():
    db = get_db()
    students = db.execute(
        "SELECT * FROM users WHERE role='student' ORDER BY full_name"
    ).fetchall()
    return render_template("admin_students.html", students=students)


@app.route("/admin/students/add", methods=["GET", "POST"])
@login_required
@admin_required
def add_student():
    if request.method == "POST":
        username = request.form.get("username", "").strip()
        password = request.form.get("password", "student123")
        full_name = request.form.get("full_name", "").strip()
        class_name = request.form.get("class_name", "").strip()
        if not username:
            flash("Username required.", "danger")
            return render_template("student_form.html")
        db = get_db()
        try:
            db.execute(
                "INSERT INTO users (username, password_hash, full_name, role, class_name) VALUES (?, ?, ?, 'student', ?)",
                (username, generate_password_hash(password), full_name, class_name)
            )
            db.commit()
            flash("Student added.", "success")
            return redirect(url_for("admin_students"))
        except psycopg2.IntegrityError:
            flash("Username already exists.", "danger")
    return render_template("student_form.html")


@app.route("/admin/students/bulk", methods=["GET", "POST"])
@login_required
@admin_required
def bulk_students():
    if request.method == "POST":
        raw = request.form.get("student_list", "")
        lines = [l.strip() for l in raw.split("\n") if l.strip()]
        db = get_db()
        added = 0
        for line in lines:
            parts = [p.strip() for p in line.split(",")]
            if len(parts) < 1:
                continue
            username = parts[0]
            full_name = parts[1] if len(parts) > 1 else username
            class_name = parts[2] if len(parts) > 2 else ""
            password = parts[3] if len(parts) > 3 else "student123"
            try:
                db.execute(
                    "INSERT INTO users (username, password_hash, full_name, role, class_name) VALUES (?, ?, ?, 'student', ?)",
                    (username, generate_password_hash(password), full_name, class_name)
                )
                added += 1
            except psycopg2.IntegrityError:
                pass
        db.commit()
        flash(f"Added {added} students.", "success")
        return redirect(url_for("admin_students"))
    return render_template("bulk_students.html")



@app.route("/admin/reports")
@login_required
@admin_required
def admin_reports():
    db = get_db()
    exam_id = request.args.get("exam_id", type=int)
    exams = db.execute("SELECT id, title FROM exams ORDER BY title").fetchall()
    # Violation summary per student per exam
    q = """
        SELECT u.id as student_id, u.full_name, u.username, u.class_name,
               e.id as exam_id, e.title as exam_title,
               a.id as attempt_id, a.status, a.percentage, a.submitted_at, a.is_locked,
               COUNT(pe.id) as violation_count,
               SUM(CASE WHEN pe.event_type IN ('tab_switch','fullscreen_exit','focus_lost') THEN 1 ELSE 0 END) as serious_count
        FROM attempts a
        JOIN users u ON a.student_id = u.id
        JOIN exams e ON a.exam_id = e.id
        LEFT JOIN proctor_events pe ON pe.attempt_id = a.id
            AND pe.event_type NOT IN ('exam_start_fullscreen','exam_submit','answer_saved')
        WHERE 1=1
    """
    params = []
    if exam_id:
        q += " AND a.exam_id=?"
        params.append(exam_id)
    q += """
        GROUP BY u.id, u.full_name, u.username, u.class_name,
                 e.id, e.title,
                 a.id, a.status, a.percentage, a.submitted_at, a.is_locked
        ORDER BY violation_count DESC, a.submitted_at DESC NULLS LAST
        LIMIT 200
    """
    try:
        rows = db.execute(q, params).fetchall()
    except Exception as e:
        rows = []
        flash(f"Could not load reports: {e}", "danger")
    return render_template("admin_reports.html", rows=rows, exams=exams, selected_exam=exam_id)


@app.route("/admin/logs")
@login_required
@admin_required
def admin_logs():
    db = get_db()
    student_id = request.args.get("student_id", type=int)
    exam_id = request.args.get("exam_id", type=int)
    students = db.execute(
        "SELECT id, username, full_name FROM users WHERE role='student' ORDER BY full_name"
    ).fetchall()
    exams = db.execute("SELECT id, title FROM exams ORDER BY title").fetchall()
    q = """
        SELECT pe.*, u.full_name, u.username, e.title as exam_title
        FROM proctor_events pe
        JOIN users u ON pe.student_id = u.id
        LEFT JOIN attempts a ON pe.attempt_id = a.id
        LEFT JOIN exams e ON a.exam_id = e.id
        WHERE 1=1
    """
    params = []
    if student_id:
        q += " AND pe.student_id=?"
        params.append(student_id)
    if exam_id:
        q += " AND a.exam_id=?"
        params.append(exam_id)
    q += " ORDER BY pe.created_at DESC LIMIT 500"
    try:
        logs = db.execute(q, params).fetchall()
    except Exception:
        logs = []
    return render_template(
        "admin_logs.html",
        logs=logs,
        students=students,
        exams=exams,
        selected_student=student_id,
        selected_exam=exam_id,
    )


@app.route("/admin/attempt/<int:attempt_id>/reset", methods=["POST"])
@login_required
@admin_required
def reset_attempt(attempt_id):
    """Allow student to retake: delete attempt and related data."""
    db = get_db()
    attempt = db.execute("SELECT * FROM attempts WHERE id=?", (attempt_id,)).fetchone()
    if not attempt:
        flash("Attempt not found.", "danger")
        return redirect(url_for("admin_results"))
    # delete related
    db.execute("DELETE FROM answers WHERE attempt_id=?", (attempt_id,))
    try:
        frames = db.execute("SELECT filename FROM proctor_frames WHERE attempt_id=?", (attempt_id,)).fetchall()
        proctor_dir = os.path.join(app.config["UPLOAD_FOLDER"], "proctor")
        for f in frames:
            try:
                os.remove(os.path.join(proctor_dir, f["filename"]))
            except OSError:
                pass
        db.execute("DELETE FROM proctor_frames WHERE attempt_id=?", (attempt_id,))
    except Exception:
        pass
    try:
        db.execute("DELETE FROM proctor_events WHERE attempt_id=?", (attempt_id,))
    except Exception:
        pass
    db.execute("DELETE FROM attempts WHERE id=?", (attempt_id,))
    db.commit()
    flash("Exam reset for this student. They can start the exam again.", "success")
    return redirect(request.referrer or url_for("admin_results"))


@app.route("/admin/attempt/<int:attempt_id>/unlock", methods=["POST"])
@login_required
@admin_required
def unlock_attempt(attempt_id):
    """Pardon: unlock and start a new 5-violation cycle."""
    db = get_db()
    ensure_attempt_lock_columns(db)
    attempt = db.execute("SELECT * FROM attempts WHERE id=?", (attempt_id,)).fetchone()
    if not attempt:
        flash("Attempt not found.", "danger")
        return redirect(url_for("admin_results"))
    serious = serious_violation_count(db, attempt_id)
    db.execute(
        """UPDATE attempts SET is_locked=0, violation_offset=?, review_requested=0 WHERE id=?""",
        (serious, attempt_id)
    )
    db.execute(
        """INSERT INTO proctor_events (attempt_id, student_id, event_type, detail)
           VALUES (?, ?, 'admin_pardon', ?)""",
        (attempt_id, attempt["student_id"], f"Pardoned by admin; new cycle starts (offset={serious})")
    )
    db.commit()
    flash("Student pardoned. They can continue. Next 5 violations will lock them again.", "success")
    return redirect(request.referrer or url_for("admin_monitor"))


@app.route("/admin/attempt/<int:attempt_id>/lock", methods=["POST"])
@login_required
@admin_required
def lock_attempt(attempt_id):
    db = get_db()
    try:
        db.execute("UPDATE attempts SET is_locked=1 WHERE id=?", (attempt_id,))
        db.commit()
    except Exception as e:
        flash(str(e), "danger")
        return redirect(request.referrer or url_for("admin_monitor"))
    flash("Student exam locked due to violations.", "warning")
    return redirect(request.referrer or url_for("admin_monitor"))


@app.route("/admin/page/<page>")
@login_required
@admin_required
def admin_placeholder(page):
    titles = {
        "invigilators": "Invigilators",
        "schedules": "Schedules",
        "reports": "Reports",
        "settings": "Settings",
        "logs": "System Logs",
    }
    title = titles.get(page, page.title())
    return render_template("admin_placeholder.html", page_title=title, page=page)


@app.route("/admin/search")
@login_required
@admin_required
def admin_search():
    q = request.args.get("q", "").strip()
    db = get_db()
    students = []
    exams = []
    if q:
        students = db.execute(
            """SELECT id, username, full_name, class_name FROM users
               WHERE role='student' AND (username LIKE ? OR full_name LIKE ? OR class_name LIKE ?)
               LIMIT 20""",
            (f"%{q}%", f"%{q}%", f"%{q}%")
        ).fetchall()
        exams = db.execute(
            """SELECT id, title, is_published, total_questions FROM exams
               WHERE title LIKE ? LIMIT 10""",
            (f"%{q}%",)
        ).fetchall()
    return render_template("admin_search.html", q=q, students=students, exams=exams)


@app.route("/admin/messages")
@login_required
@admin_required
def admin_messages():
    db = get_db()
    msgs = db.execute(
        """SELECT m.*, u.full_name as sender_name, u.username as sender_user
           FROM messages m
           JOIN users u ON m.sender_id = u.id
           WHERE m.receiver_id = ? OR m.receiver_id IS NULL OR m.sender_id = ?
           ORDER BY m.created_at DESC LIMIT 100""",
        (session["user_id"], session["user_id"])
    ).fetchall()
    # mark as read
    db.execute(
        "UPDATE messages SET is_read=1 WHERE (receiver_id=? OR receiver_id IS NULL) AND is_read=0 AND sender_id!=?",
        (session["user_id"], session["user_id"])
    )
    db.commit()
    admins = db.execute(
        "SELECT id, username, full_name FROM users WHERE role='admin' AND id != ?",
        (session["user_id"],)
    ).fetchall()
    return render_template("admin_messages.html", messages=msgs, admins=admins)


@app.route("/admin/messages/send", methods=["POST"])
@login_required
@admin_required
def send_message():
    db = get_db()
    receiver_id = request.form.get("receiver_id") or None
    if receiver_id:
        receiver_id = int(receiver_id)
    subject = request.form.get("subject", "").strip()
    body = request.form.get("body", "").strip()
    if not body:
        flash("Message body is required.", "danger")
        return redirect(url_for("admin_messages"))
    db.execute(
        "INSERT INTO messages (sender_id, receiver_id, subject, body) VALUES (?, ?, ?, ?)",
        (session["user_id"], receiver_id, subject, body)
    )
    db.commit()
    flash("Message sent.", "success")
    return redirect(url_for("admin_messages"))



@app.route("/admin/admins")
@login_required
@admin_required
def admin_admins():
    db = get_db()
    is_master = bool(session.get("is_master"))
    try:
        me = db.execute("SELECT is_master, username FROM users WHERE id=?", (session["user_id"],)).fetchone()
        if me:
            is_master = bool(me["is_master"]) or (me["username"] == "admin")
            session["is_master"] = is_master
            if me["username"] == "admin" and not me["is_master"]:
                db.execute("UPDATE users SET is_master=1 WHERE id=?", (session["user_id"],))
                db.commit()
                is_master = True
                session["is_master"] = True
        admins = db.execute(
            """SELECT id, username, full_name, role, is_master, is_active, created_at
               FROM users WHERE role IN ('admin', 'master') ORDER BY is_master DESC, username"""
        ).fetchall()
    except Exception as e:
        import traceback
        traceback.print_exc()
        flash(f"Could not load admins: {e}", "danger")
        admins = []
    return render_template("admin_admins.html", admins=admins, is_master=is_master)


@app.route("/admin/admins/add", methods=["GET", "POST"])
@login_required
@master_required
def add_admin():
    if request.method == "POST":
        username = request.form.get("username", "").strip()
        password = request.form.get("password", "")
        full_name = request.form.get("full_name", "").strip()
        make_master = 1 if request.form.get("is_master") else 0
        if not username or not password:
            flash("Username and password required.", "danger")
            return render_template("admin_form.html")
        db = get_db()
        try:
            db.execute(
                """INSERT INTO users (username, password_hash, full_name, role, is_master)
                   VALUES (?, ?, ?, 'admin', ?)""",
                (username, generate_password_hash(password), full_name, make_master)
            )
            db.commit()
            flash("Admin account created.", "success")
            return redirect(url_for("admin_admins"))
        except Exception:
            flash("Username already exists.", "danger")
    return render_template("admin_form.html")


@app.route("/admin/admins/<int:uid>/toggle", methods=["POST"])
@login_required
@master_required
def toggle_admin(uid):
    db = get_db()
    user = db.execute("SELECT * FROM users WHERE id=? AND role='admin'", (uid,)).fetchone()
    if not user:
        flash("Admin not found.", "danger")
        return redirect(url_for("admin_admins"))
    if user["is_master"]:
        flash("Cannot deactivate the Master Admin.", "danger")
        return redirect(url_for("admin_admins"))
    new_val = 0 if user["is_active"] else 1
    db.execute("UPDATE users SET is_active=? WHERE id=?", (new_val, uid))
    db.commit()
    flash("Admin status updated.", "success")
    return redirect(url_for("admin_admins"))



@app.route("/admin/announcements", methods=["GET", "POST"])
@login_required
@admin_required
def admin_announcements():
    db = get_db()
    if request.method == "POST":
        title = request.form.get("title", "").strip()
        body = request.form.get("body", "").strip()
        if not title or not body:
            flash("Title and message are required.", "danger")
        else:
            db.execute(
                "INSERT INTO announcements (title, body, created_by) VALUES (?, ?, ?)",
                (title, body, session["user_id"])
            )
            db.commit()
            flash("Announcement sent to all students. It will pop up on their screens.", "success")
            return redirect(url_for("admin_announcements"))
    items = db.execute(
        """SELECT a.*, u.full_name as author
           FROM announcements a
           LEFT JOIN users u ON a.created_by = u.id
           ORDER BY a.created_at DESC LIMIT 50"""
    ).fetchall()
    return render_template("admin_announcements.html", items=items)


@app.route("/admin/announcements/<int:aid>/deactivate", methods=["POST"])
@login_required
@admin_required
def deactivate_announcement(aid):
    db = get_db()
    db.execute("UPDATE announcements SET is_active=0 WHERE id=?", (aid,))
    db.commit()
    flash("Announcement deactivated.", "info")
    return redirect(url_for("admin_announcements"))


@app.route("/api/announcements")
@login_required
def api_announcements():
    """Students poll this to get active announcements for popup."""
    if session.get("role") != "student":
        return jsonify({"items": []})
    db = get_db()
    try:
        rows = db.execute(
            """SELECT id, title, body, created_at
               FROM announcements
               WHERE is_active=1
               ORDER BY created_at DESC LIMIT 10"""
        ).fetchall()
    except Exception:
        return jsonify({"items": []})
    return jsonify({
        "items": [
            {
                "id": r["id"],
                "title": r["title"],
                "body": r["body"],
                "created_at": r["created_at"],
            }
            for r in rows
        ]
    })



@app.route("/admin/settings", methods=["GET", "POST"])
@login_required
@admin_required
def admin_settings():
    db = get_db()

    if request.method == "POST":
        if not session.get("is_master"):
            flash("Only the Master Admin can change system settings.", "danger")
            return redirect(url_for("admin_settings"))
        enabled = "1" if request.form.get("webcam_monitoring_enabled") else "0"
        set_setting("webcam_monitoring_enabled", enabled)
        flash(
            "Webcam monitoring turned ON. Students will be asked for camera access during exams."
            if enabled == "1"
            else "Webcam monitoring turned OFF.",
            "success"
        )
        return redirect(url_for("admin_settings"))

    webcam_on = get_setting("webcam_monitoring_enabled", "0") == "1"
    return render_template(
        "admin_settings.html",
        webcam_on=webcam_on,
        is_master=session.get("is_master"),
    )


@app.route("/admin/monitor")
@login_required
@admin_required
def admin_monitor():
    db = get_db()
    webcam_on = get_setting("webcam_monitoring_enabled", "0") == "1"
    # Active exam writers
    live = db.execute(
        """SELECT a.id as attempt_id, a.started_at, a.exam_id,
                  u.id as student_id, u.full_name, u.username, u.class_name,
                  e.title as exam_title,
                  (SELECT filename FROM proctor_frames pf
                   WHERE pf.attempt_id = a.id
                   ORDER BY pf.created_at DESC LIMIT 1) as last_frame,
                  (SELECT created_at FROM proctor_frames pf
                   WHERE pf.attempt_id = a.id
                   ORDER BY pf.created_at DESC LIMIT 1) as last_frame_at,
                  (SELECT COUNT(*) FROM proctor_events pe
                   WHERE pe.attempt_id = a.id) as violation_count,
                  a.is_locked, a.review_requested
           FROM attempts a
           JOIN users u ON a.student_id = u.id
           JOIN exams e ON a.exam_id = e.id
           WHERE a.status = 'in_progress'
           ORDER BY a.started_at DESC"""
    ).fetchall()
    return render_template("admin_monitor.html", live=live, webcam_on=webcam_on)



@app.route("/api/proctor/event", methods=["POST"])
@login_required
@student_required
def proctor_event():
    data = request.get_json(silent=True) or {}
    attempt_id = data.get("attempt_id")
    event_type = (data.get("event_type") or "").strip()[:50]
    detail = (data.get("detail") or "")[:200]
    if not attempt_id or not event_type:
        return jsonify({"ok": False}), 400
    db = get_db()
    attempt = db.execute(
        "SELECT id FROM attempts WHERE id=? AND student_id=? AND status='in_progress'",
        (attempt_id, session["user_id"])
    ).fetchone()
    if not attempt:
        return jsonify({"ok": False}), 400
    try:
        db.execute(
            """INSERT INTO proctor_events (attempt_id, student_id, event_type, detail)
               VALUES (?, ?, ?, ?)""",
            (attempt_id, session["user_id"], event_type, detail)
        )
        db.commit()
        # Auto-lock after 5 serious violations since last pardon
        locked_now = False
        if event_type in ("tab_switch", "fullscreen_exit", "focus_lost", "page_leave_attempt"):
            ensure_attempt_lock_columns(db)
            att = db.execute("SELECT is_locked, violation_offset FROM attempts WHERE id=?", (attempt_id,)).fetchone()
            offset = int(att["violation_offset"] or 0) if att else 0
            serious = serious_violation_count(db, attempt_id)
            cycle = serious - offset
            if cycle >= 5 and att and not att["is_locked"]:
                db.execute("UPDATE attempts SET is_locked=1 WHERE id=?", (attempt_id,))
                db.execute(
                    """INSERT INTO proctor_events (attempt_id, student_id, event_type, detail)
                       VALUES (?, ?, 'auto_locked', ?)""",
                    (attempt_id, session["user_id"], f"Locked after {cycle} violations in this cycle")
                )
                db.commit()
                locked_now = True
        if locked_now:
            return jsonify({"ok": True, "locked": True, "cycle_violations": cycle})
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)}), 500
    return jsonify({"ok": True})




@app.route("/api/proctor/upload", methods=["POST"])
@login_required
@student_required
def proctor_upload():
    """Receive webcam snapshot from student and store for admin monitor."""
    if get_setting("webcam_monitoring_enabled", "0") != "1":
        return jsonify({"ok": False, "error": "Monitoring disabled"}), 403
    data = request.get_json(silent=True) or {}
    attempt_id = data.get("attempt_id")
    image_data = data.get("image")
    if not attempt_id or not image_data:
        return jsonify({"ok": False, "error": "Missing data"}), 400

    db = get_db()
    attempt = db.execute(
        "SELECT * FROM attempts WHERE id=? AND student_id=? AND status='in_progress'",
        (attempt_id, session["user_id"])
    ).fetchone()
    if not attempt:
        return jsonify({"ok": False, "error": "Invalid attempt"}), 400

    try:
        if "," in image_data:
            image_data = image_data.split(",", 1)[1]
        raw = base64.b64decode(image_data)
        proctor_dir = os.path.join(app.config["UPLOAD_FOLDER"], "proctor")
        os.makedirs(proctor_dir, exist_ok=True)
        fname = f"a{attempt_id}_{session['user_id']}_{int(datetime.now().timestamp())}.jpg"
        fpath = os.path.join(proctor_dir, fname)
        with open(fpath, "wb") as f:
            f.write(raw)
        # Also keep latest frame in shared store (Redis or in-process) for multi-worker live view
        try:
            live_frame_set(attempt_id, raw, session["user_id"])
        except Exception:
            pass
        try:
            db.execute(
                """INSERT INTO proctor_frames (attempt_id, student_id, filename, created_at)
                   VALUES (?, ?, ?, ?)""",
                (attempt_id, session["user_id"], fname, datetime.now().isoformat())
            )
            # keep last 5 frames only
            old_rows = db.execute(
                "SELECT id, filename FROM proctor_frames WHERE attempt_id=? ORDER BY id DESC",
                (attempt_id,)
            ).fetchall()
            for row in old_rows[5:]:
                try:
                    os.remove(os.path.join(proctor_dir, row["filename"]))
                except Exception:
                    pass
                db.execute("DELETE FROM proctor_frames WHERE id=?", (row["id"],))
            db.commit()
        except Exception:
            try:
                db.commit()
            except Exception:
                pass
        return jsonify({"ok": True})
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)}), 500


@app.route("/api/proctor/latest/<int:attempt_id>")
@login_required
@admin_required
def proctor_latest_frame(attempt_id):
    """JSON with latest frame URL for live monitor refresh."""
    db = get_db()
    row = db.execute(
        """SELECT filename, created_at FROM proctor_frames
           WHERE attempt_id=? ORDER BY created_at DESC LIMIT 1""",
        (attempt_id,)
    ).fetchone()
    att = db.execute(
        """SELECT a.status, a.is_locked, u.full_name, e.title as exam_title
           FROM attempts a
           JOIN users u ON a.student_id=u.id
           JOIN exams e ON a.exam_id=e.id
           WHERE a.id=?""",
        (attempt_id,)
    ).fetchone()
    if not att:
        return jsonify({"ok": False}), 404
    out = {
        "ok": True,
        "status": att["status"],
        "is_locked": bool(att["is_locked"]) if att["is_locked"] is not None else False,
        "name": att["full_name"],
        "exam_title": att["exam_title"],
        "frame_url": None,
        "frame_at": None,
    }
    # Prefer shared live store (Redis) so admin sees frames from any worker
    live = live_frame_get(attempt_id)
    if live and live.get("jpeg"):
        out["frame_url"] = url_for("proctor_live_jpeg", attempt_id=attempt_id)
        out["frame_at"] = live.get("ts")
    elif row:
        out["frame_url"] = url_for("proctor_frame", filename=row["filename"])
        out["frame_at"] = row["created_at"]
    return jsonify(out)


@app.route("/proctor/frame/<filename>")
@login_required
@admin_required
def proctor_frame(filename):
    filename = os.path.basename(filename)
    proctor_dir = os.path.join(app.config["UPLOAD_FOLDER"], "proctor")
    return send_from_directory(proctor_dir, filename)


@app.route("/proctor/live/<int:attempt_id>.jpg")
@login_required
@admin_required
def proctor_live_jpeg(attempt_id):
    """Latest webcam JPEG for an attempt from the shared store (Redis / in-process).
    Works across all Gunicorn workers when Redis is configured.
    """
    frame = live_frame_get(attempt_id)
    if not frame or not frame.get("jpeg"):
        # Fallback to newest file on disk
        db = get_db()
        row = db.execute(
            """SELECT filename FROM proctor_frames
               WHERE attempt_id=? ORDER BY id DESC LIMIT 1""",
            (attempt_id,),
        ).fetchone()
        if not row:
            return ("", 404)
        proctor_dir = os.path.join(app.config["UPLOAD_FOLDER"], "proctor")
        return send_from_directory(proctor_dir, row["filename"])
    return Response(
        frame["jpeg"],
        mimetype="image/jpeg",
        headers={"Cache-Control": "no-store, no-cache, must-revalidate, max-age=0"},
    )


@app.route("/admin/results")
@login_required
@admin_required
def admin_results():
    db = get_db()
    exam_id = request.args.get("exam_id")
    exams = db.execute("SELECT id, title FROM exams ORDER BY title").fetchall()
    sql = """
        SELECT a.*, u.full_name, u.username, u.class_name, e.title as exam_title
        FROM attempts a
        JOIN users u ON a.student_id = u.id
        JOIN exams e ON a.exam_id = e.id
        WHERE a.status = 'submitted'
    """
    params = []
    if exam_id:
        sql += " AND a.exam_id = ?"
        params.append(exam_id)
    sql += " ORDER BY a.submitted_at DESC LIMIT 300"
    results = db.execute(sql, params).fetchall()
    return render_template("admin_results.html", results=results, exams=exams, selected_exam=exam_id)


@app.route("/admin/attempts/<int:attempt_id>")
@login_required
@admin_required
def attempt_detail(attempt_id):
    db = get_db()
    attempt = db.execute(
        """SELECT a.*, u.full_name, u.username, e.title as exam_title
           FROM attempts a
           JOIN users u ON a.student_id = u.id
           JOIN exams e ON a.exam_id = e.id
           WHERE a.id = ?""",
        (attempt_id,)
    ).fetchone()
    if not attempt:
        flash("Attempt not found.", "danger")
        return redirect(url_for("admin_results"))
    answers = db.execute(
        """SELECT ans.*, q.question_text, q.option_a, q.option_b, q.option_c, q.option_d, q.option_e,
                  q.correct_option, q.marks
           FROM answers ans
           JOIN questions q ON ans.question_id = q.id
           WHERE ans.attempt_id = ?
           ORDER BY q.question_order""",
        (attempt_id,)
    ).fetchall()
    return render_template("attempt_detail.html", attempt=attempt, answers=answers)



@app.route("/utme")
@login_required
@student_required
def utme_sample():
    """UTME-style: pick any 4 subject combination and practice."""
    db = get_db()
    try:
        seed_utme_subjects_if_needed(db)
    except Exception:
        pass
    ensure_utme_columns(db)
    subjects = db.execute(
        """SELECT e.id, e.title,
                  (SELECT COUNT(*) FROM questions q WHERE q.exam_id=e.id) as q_count
           FROM exams e
           WHERE e.is_published=1 AND e.is_utme_subject=1
           ORDER BY e.title"""
    ).fetchall()
    return render_template("utme_sample.html", subjects=subjects)


@app.route("/utme/start", methods=["POST"])
@login_required
@student_required
def utme_start():
    """Build a combined UTME practice exam from 4 chosen subjects and start it."""
    db = get_db()
    ensure_utme_columns(db)
    ensure_in_progress_unique(db)
    raw = request.form.getlist("subject_id")
    try:
        ids = [int(x) for x in raw]
    except Exception:
        ids = []
    # unique, preserve order
    seen = set()
    ids = [i for i in ids if not (i in seen or seen.add(i))]
    if len(ids) != 4:
        flash("Select exactly 4 subjects (UTME combination).", "danger")
        return redirect(url_for("utme_sample"))

    subjects = []
    for sid in ids:
        row = db.execute(
            "SELECT * FROM exams WHERE id=? AND is_published=1 AND is_utme_subject=1",
            (sid,)
        ).fetchone()
        if not row:
            flash("Invalid subject selected.", "danger")
            return redirect(url_for("utme_sample"))
        subjects.append(row)

    # Questions per subject (UTME sample scale; full UTME is larger)
    per_subject = 10
    all_q = []
    names = []
    for sub in subjects:
        names.append(sub["title"])
        qs = db.execute(
            """SELECT * FROM questions WHERE exam_id=? ORDER BY question_order, id LIMIT ?""",
            (sub["id"], per_subject),
        ).fetchall()
        all_q.extend(list(qs))
    if not all_q:
        flash("No questions in the selected subjects yet. Ask admin to add UTME subject questions.", "warning")
        return redirect(url_for("utme_sample"))

    title = "UTME Sample: " + " + ".join(names)
    # Duration: ~1.5 min per question, min 40 max 120
    duration = min(120, max(40, len(all_q) * 2))
    cur = db.execute(
        """INSERT INTO exams (title, description, duration_minutes, total_questions, pass_mark,
                              is_published, shuffle_questions, is_utme_subject, created_by)
           VALUES (?, ?, ?, ?, 40, 0, 1, 0, ?)""",
        (
            title,
            "Auto-generated UTME sample for " + ", ".join(names),
            duration,
            len(all_q),
            session["user_id"],
        ),
    )
    new_exam_id = cur.lastrowid
    for i, q in enumerate(all_q, 1):
        db.execute(
            """INSERT INTO questions (exam_id, question_text, option_a, option_b, option_c, option_d, option_e,
                                      correct_option, marks, question_order)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (
                new_exam_id,
                q["question_text"],
                q["option_a"],
                q["option_b"],
                q["option_c"],
                q["option_d"],
                q["option_e"] if "option_e" in q else None,
                q["correct_option"],
                q["marks"] or 1,
                i,
            ),
        )
    # Mark published only for this attempt path — student starts immediately
    db.execute("UPDATE exams SET is_published=1, total_questions=? WHERE id=?", (len(all_q), new_exam_id))
    now = datetime.now().isoformat()
    cur2 = db.execute(
        """INSERT INTO attempts (exam_id, student_id, started_at, status)
           VALUES (?, ?, ?, 'in_progress')""",
        (new_exam_id, session["user_id"], now),
    )
    db.commit()
    return redirect(url_for("take_exam", attempt_id=cur2.lastrowid))


def ensure_in_progress_unique(db):
    """Prevent two in-progress attempts for the same student+exam under concurrency."""
    try:
        db.execute(
            """CREATE UNIQUE INDEX IF NOT EXISTS ux_attempts_in_progress
               ON attempts(exam_id, student_id) WHERE status = 'in_progress'"""
        )
        db.commit()
    except Exception:
        pass


def finalize_attempt_score(db, attempt):
    """Score and mark attempt submitted. Returns (score, total, percentage)."""
    attempt_id = attempt["id"]
    questions = db.execute(
        "SELECT id, correct_option, marks FROM questions WHERE exam_id=?",
        (attempt["exam_id"],)
    ).fetchall()
    answers = {
        r["question_id"]: r["selected_option"]
        for r in db.execute(
            "SELECT question_id, selected_option FROM answers WHERE attempt_id=?", (attempt_id,)
        ).fetchall()
    }
    score = 0
    total_marks = 0
    for q in questions:
        marks = int(q["marks"] or 1)
        total_marks += marks
        selected = answers.get(q["id"])
        correct = (q["correct_option"] or "").strip().upper()
        sel = (selected or "").strip().upper()
        if sel and sel == correct:
            score += marks
            db.execute(
                "UPDATE answers SET is_correct=1 WHERE attempt_id=? AND question_id=?",
                (attempt_id, q["id"])
            )
        else:
            db.execute(
                "UPDATE answers SET is_correct=0 WHERE attempt_id=? AND question_id=?",
                (attempt_id, q["id"])
            )
    percentage = round((score / total_marks * 100), 1) if total_marks else 0.0
    db.execute(
        """UPDATE attempts SET status='submitted', submitted_at=?, score=?, total_marks=?, percentage=?
           WHERE id=?""",
        (datetime.now().isoformat(), int(score), int(total_marks), float(percentage), attempt_id)
    )
    db.commit()
    return score, total_marks, percentage


@app.route("/exam/<int:exam_id>/start")
@login_required
@student_required
def start_exam(exam_id):
    db = get_db()
    ensure_in_progress_unique(db)
    exam = db.execute(
        "SELECT * FROM exams WHERE id=? AND is_published=1", (exam_id,)
    ).fetchone()
    if not exam:
        flash("Exam not available.", "danger")
        return redirect(url_for("dashboard"))
    existing = db.execute(
        "SELECT * FROM attempts WHERE exam_id=? AND student_id=? AND status='submitted'",
        (exam_id, session["user_id"])
    ).fetchone()
    if existing:
        flash("You have already taken this exam.", "info")
        return redirect(url_for("view_result", attempt_id=existing["id"]))

    # Serialize check+insert so concurrent double-clicks cannot create two in-progress rows
    try:
        attempt = db.execute(
            "SELECT * FROM attempts WHERE exam_id=? AND student_id=? AND status='in_progress'",
            (exam_id, session["user_id"])
        ).fetchone()
        if attempt:
            attempt_id = attempt["id"]
        else:
            cur = db.execute(
                "INSERT INTO attempts (exam_id, student_id, started_at, status) VALUES (?, ?, ?, 'in_progress')",
                (exam_id, session["user_id"], datetime.now().isoformat())
            )
            db.commit()
            attempt_id = cur.lastrowid
    except psycopg2.IntegrityError:
        db.rollback()
        attempt = db.execute(
            "SELECT * FROM attempts WHERE exam_id=? AND student_id=? AND status='in_progress'",
            (exam_id, session["user_id"])
        ).fetchone()
        if not attempt:
            flash("Could not start exam. Try again.", "danger")
            return redirect(url_for("dashboard"))
        attempt_id = attempt["id"]
    return redirect(url_for("take_exam", attempt_id=attempt_id))


@app.route("/attempt/<int:attempt_id>")
@login_required
@student_required
def take_exam(attempt_id):
    db = get_db()
    attempt = db.execute(
        "SELECT * FROM attempts WHERE id=? AND student_id=?",
        (attempt_id, session["user_id"])
    ).fetchone()
    if not attempt:
        flash("Invalid attempt.", "danger")
        return redirect(url_for("dashboard"))
    if attempt["status"] == "submitted":
        return redirect(url_for("view_result", attempt_id=attempt_id))
    if attempt["status"] != "in_progress":
        flash("This exam attempt is no longer active.", "warning")
        return redirect(url_for("dashboard"))
    locked = attempt.get("is_locked") if hasattr(attempt, "get") else attempt["is_locked"]
    if locked:
        exam = db.execute("SELECT * FROM exams WHERE id=?", (attempt["exam_id"],)).fetchone()
        serious = serious_violation_count(db, attempt_id)
        try:
            offset = attempt["violation_offset"] or 0
        except Exception:
            offset = 0
        return render_template(
            "exam_locked.html",
            exam=exam,
            attempt=attempt,
            cycle_violations=max(0, serious - int(offset)),
            total_violations=serious,
        )
    exam = db.execute("SELECT * FROM exams WHERE id=?", (attempt["exam_id"],)).fetchone()
    questions = db.execute(
        "SELECT id, question_text, option_a, option_b, option_c, option_d, option_e, marks, question_order "
        "FROM questions WHERE exam_id=? ORDER BY question_order, id",
        (exam["id"],)
    ).fetchall()
    existing_answers = {
        r["question_id"]: r["selected_option"]
        for r in db.execute(
            "SELECT question_id, selected_option FROM answers WHERE attempt_id=?", (attempt_id,)
        ).fetchall()
    }
    started = _as_datetime(attempt["started_at"])
    if not started:
        started = datetime.now()
    end_time = started + timedelta(minutes=int(exam["duration_minutes"] or 0))
    remaining_seconds = max(0, int((end_time - datetime.now()).total_seconds()))
    if remaining_seconds <= 0:
        # Auto-submit on server when time is up (no GET submit needed)
        if attempt["status"] == "in_progress":
            try:
                finalize_attempt_score(db, attempt)
            except Exception as e:
                try:
                    db.rollback()
                except Exception:
                    pass
                # Last-resort: mark submitted so student is not stuck in_progress forever
                try:
                    db.execute(
                        """UPDATE attempts SET status='submitted', submitted_at=?, score=COALESCE(score,0),
                           total_marks=COALESCE(total_marks,0), percentage=COALESCE(percentage,0)
                           WHERE id=? AND status='in_progress'""",
                        (datetime.now().isoformat(), attempt_id),
                    )
                    db.commit()
                except Exception:
                    try:
                        db.rollback()
                    except Exception:
                        pass
                flash(f"Exam time ended. Score finalization had an issue: {e}", "warning")
        return redirect(url_for("view_result", attempt_id=attempt_id))
    webcam_on = get_setting("webcam_monitoring_enabled", "0") == "1"
    return render_template(
        "take_exam.html",
        exam=exam,
        questions=questions,
        attempt=attempt,
        existing_answers=existing_answers,
        remaining_seconds=remaining_seconds,
        webcam_on=webcam_on,
    )


@app.route("/attempt/<int:attempt_id>/save_answer", methods=["POST"])
@login_required
@student_required
def save_answer(attempt_id):
    data = request.get_json()
    qid = data.get("question_id")
    selected = data.get("selected_option")
    if not qid:
        return jsonify({"ok": False}), 400
    db = get_db()
    attempt = db.execute(
        "SELECT * FROM attempts WHERE id=? AND student_id=? AND status='in_progress'",
        (attempt_id, session["user_id"])
    ).fetchone()
    if not attempt:
        return jsonify({"ok": False, "error": "Invalid attempt"}), 400
    try:
        if attempt["is_locked"]:
            return jsonify({"ok": False, "error": "Exam locked", "locked": True}), 403
    except Exception:
        pass
    # Server-side time limit (cannot keep answering after duration)
    if attempt_time_expired(db, attempt):
        return jsonify({"ok": False, "error": "Time is up", "time_up": True}), 403
    existing = db.execute(
        "SELECT id FROM answers WHERE attempt_id=? AND question_id=?",
        (attempt_id, qid)
    ).fetchone()
    if existing:
        db.execute(
            "UPDATE answers SET selected_option=? WHERE id=?",
            (selected, existing["id"])
        )
    else:
        db.execute(
            "INSERT INTO answers (attempt_id, question_id, selected_option) VALUES (?, ?, ?)",
            (attempt_id, qid, selected)
        )
    db.commit()
    # Activity log for system logs
    try:
        db.execute(
            """INSERT INTO proctor_events (attempt_id, student_id, event_type, detail)
               VALUES (?, ?, 'answer_click', ?)""",
            (attempt_id, session["user_id"], f"Q{qid} -> {selected}")
        )
        db.commit()
    except Exception:
        pass
    return jsonify({"ok": True})



@app.route("/attempt/<int:attempt_id>/request_review", methods=["POST"])
@login_required
@student_required
def request_review(attempt_id):
    db = get_db()
    ensure_attempt_lock_columns(db)
    attempt = db.execute(
        "SELECT * FROM attempts WHERE id=? AND student_id=?",
        (attempt_id, session["user_id"])
    ).fetchone()
    if not attempt or attempt["status"] != "in_progress":
        flash("Invalid attempt.", "danger")
        return redirect(url_for("dashboard"))
    db.execute("UPDATE attempts SET review_requested=1 WHERE id=?", (attempt_id,))
    db.execute(
        """INSERT INTO proctor_events (attempt_id, student_id, event_type, detail)
           VALUES (?, ?, 'review_requested', 'Student requested admin review after lock')""",
        (attempt_id, session["user_id"])
    )
    db.commit()
    flash("Review requested. Wait for the administrator to pardon or instruct you to submit.", "info")
    return redirect(url_for("take_exam", attempt_id=attempt_id))


@app.route("/attempt/<int:attempt_id>/submit", methods=["POST"])
@login_required
@student_required
def submit_exam(attempt_id):
    db = get_db()
    attempt = db.execute(
        "SELECT * FROM attempts WHERE id=? AND student_id=?",
        (attempt_id, session["user_id"])
    ).fetchone()
    if not attempt:
        flash("Invalid attempt.", "danger")
        return redirect(url_for("dashboard"))
    if attempt["status"] == "submitted":
        flash("Exam already submitted.", "info")
        return redirect(url_for("view_result", attempt_id=attempt_id))
    # If time is up, always allow submit (even if locked)
    timed_out = attempt_time_expired(db, attempt)
    try:
        locked = attempt["is_locked"]
    except Exception:
        locked = 0
    if locked and not timed_out:
        flash("Your exam is locked. You cannot submit until an admin pardons you, or use Request Review.", "danger")
        return redirect(url_for("take_exam", attempt_id=attempt_id))
    try:
        finalize_attempt_score(db, attempt)
        flash("Exam submitted successfully!", "success")
    except Exception as e:
        import traceback
        traceback.print_exc()
        try:
            db.rollback()
        except Exception:
            pass
        # Force submitted so student is not stuck
        try:
            db.execute(
                """UPDATE attempts SET status='submitted', submitted_at=?, score=COALESCE(score,0),
                   total_marks=COALESCE(total_marks,0), percentage=COALESCE(percentage,0)
                   WHERE id=?""",
                (datetime.now().isoformat(), attempt_id),
            )
            db.commit()
            flash("Exam submitted (scoring had an issue; contact admin if score looks wrong).", "warning")
        except Exception as e2:
            flash(f"Could not submit exam: {e2}", "danger")
            return redirect(url_for("dashboard"))
    return redirect(url_for("view_result", attempt_id=attempt_id))


@app.route("/student/search")
@login_required
@student_required
def student_search():
    q = request.args.get("q", "").strip()
    db = get_db()
    exams = []
    results = []
    if q:
        exams = db.execute(
            """SELECT e.*,
                      (SELECT COUNT(*) FROM attempts a
                       WHERE a.exam_id=e.id AND a.student_id=? AND a.status='submitted') as taken
               FROM exams e
               WHERE e.is_published=1 AND e.title LIKE ?
               ORDER BY e.title LIMIT 30""",
            (session["user_id"], f"%{q}%")
        ).fetchall()
        results = db.execute(
            """SELECT a.*, e.title as exam_title, e.pass_mark
               FROM attempts a JOIN exams e ON a.exam_id=e.id
               WHERE a.student_id=? AND a.status='submitted' AND e.title LIKE ?
               ORDER BY a.submitted_at DESC LIMIT 30""",
            (session["user_id"], f"%{q}%")
        ).fetchall()
    return render_template("student_search.html", q=q, exams=exams, results=results)


@app.route("/student/notifications")
@login_required
@student_required
def student_notifications():
    db = get_db()
    try:
        announcements = db.execute(
            """SELECT id, title, body, created_at FROM announcements
               WHERE is_active=1 ORDER BY created_at DESC LIMIT 50"""
        ).fetchall()
    except Exception:
        announcements = []
    # personal lock / review events
    events = db.execute(
        """SELECT pe.*, e.title as exam_title
           FROM proctor_events pe
           LEFT JOIN attempts a ON pe.attempt_id=a.id
           LEFT JOIN exams e ON a.exam_id=e.id
           WHERE pe.student_id=? AND pe.event_type IN
             ('auto_locked','admin_pardon','review_requested')
           ORDER BY pe.created_at DESC LIMIT 30""",
        (session["user_id"],)
    ).fetchall()
    return render_template(
        "student_notifications.html",
        announcements=announcements,
        events=events,
    )


@app.route("/student/messages")
@login_required
@student_required
def student_messages():
    """Show announcements as broadcast messages to students."""
    db = get_db()
    try:
        messages = db.execute(
            """SELECT a.id, a.title as subject, a.body, a.created_at,
                      u.full_name as sender_name
               FROM announcements a
               LEFT JOIN users u ON a.created_by=u.id
               WHERE a.is_active=1
               ORDER BY a.created_at DESC LIMIT 50"""
        ).fetchall()
    except Exception:
        messages = []
    return render_template("student_messages.html", messages=messages)


@app.route("/my-results")
@login_required
@student_required
def my_results():
    """Student result history – all past attempts."""
    db = get_db()
    results = db.execute(
        """SELECT a.*, e.title as exam_title, e.pass_mark
           FROM attempts a
           JOIN exams e ON a.exam_id = e.id
           WHERE a.student_id = ? AND a.status = 'submitted'
           ORDER BY a.submitted_at DESC""",
        (session["user_id"],)
    ).fetchall()
    return render_template("my_results.html", results=results)


@app.route("/result/<int:attempt_id>")
@login_required
def view_result(attempt_id):
    db = get_db()
    attempt = db.execute(
        """SELECT a.*, e.title as exam_title, e.pass_mark, u.full_name
           FROM attempts a
           JOIN exams e ON a.exam_id = e.id
           JOIN users u ON a.student_id = u.id
           WHERE a.id = ?""",
        (attempt_id,)
    ).fetchone()
    if not attempt:
        flash("Result not found.", "danger")
        return redirect(url_for("dashboard"))
    if session.get("role") != "admin" and attempt["student_id"] != session.get("user_id"):
        flash("Access denied.", "danger")
        return redirect(url_for("dashboard"))
    # Normalize numeric fields for the template
    try:
        pct = float(attempt["percentage"] or 0)
    except Exception:
        pct = 0.0
    try:
        pass_mark = float(attempt["pass_mark"] or 0)
    except Exception:
        pass_mark = 0.0
    try:
        score = int(attempt["score"] or 0)
    except Exception:
        score = 0
    try:
        total = int(attempt["total_marks"] or 0)
    except Exception:
        total = 0
    return render_template(
        "result.html",
        attempt=attempt,
        percentage=pct,
        pass_mark=pass_mark,
        score=score,
        total_marks=total,
    )


def _local_ip():
    try:
        import socket
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect(("8.8.8.8", 80))
        ip = s.getsockname()[0]
        s.close()
        return ip
    except Exception:
        return "YOUR-PC-IP"


def _ensure_ssl_certs():
    """Create self-signed cert in data/ssl so HTTPS works for webcam on LAN."""
    ssl_dir = os.path.join(BASE_DIR, "data", "ssl")
    os.makedirs(ssl_dir, exist_ok=True)
    cert_file = os.path.join(ssl_dir, "cert.pem")
    key_file = os.path.join(ssl_dir, "key.pem")
    if os.path.exists(cert_file) and os.path.exists(key_file):
        return cert_file, key_file
    try:
        from datetime import datetime, timedelta, timezone
        from cryptography import x509
        from cryptography.x509.oid import NameOID
        from cryptography.hazmat.primitives import hashes, serialization
        from cryptography.hazmat.primitives.asymmetric import rsa

        key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
        subject = issuer = x509.Name([
            x509.NameAttribute(NameOID.COMMON_NAME, u"CBT-Server"),
            x509.NameAttribute(NameOID.ORGANIZATION_NAME, u"CBT Examination System"),
        ])
        ip = _local_ip()
        alt_names = [
            x509.DNSName(u"localhost"),
            x509.IPAddress(__import__("ipaddress").IPv4Address("127.0.0.1")),
        ]
        try:
            alt_names.append(x509.IPAddress(__import__("ipaddress").IPv4Address(ip)))
        except Exception:
            pass
        cert = (
            x509.CertificateBuilder()
            .subject_name(subject)
            .issuer_name(issuer)
            .public_key(key.public_key())
            .serial_number(x509.random_serial_number())
            .not_valid_before(datetime.now(timezone.utc))
            .not_valid_after(datetime.now(timezone.utc) + timedelta(days=3650))
            .add_extension(x509.SubjectAlternativeName(alt_names), critical=False)
            .sign(key, hashes.SHA256())
        )
        with open(key_file, "wb") as f:
            f.write(key.private_bytes(
                serialization.Encoding.PEM,
                serialization.PrivateFormat.TraditionalOpenSSL,
                serialization.NoEncryption(),
            ))
        with open(cert_file, "wb") as f:
            f.write(cert.public_bytes(serialization.Encoding.PEM))
        return cert_file, key_file
    except Exception as e:
        print("Could not create certificate with cryptography:", e)
        return None, None


def _pause_on_error():
    """Keep the console open so the user can read the error."""
    try:
        input("\nPress Enter to close...")
    except Exception:
        import time
        time.sleep(30)


if __name__ == "__main__":
    try:
        os.makedirs(app.config["UPLOAD_FOLDER"], exist_ok=True)
        os.makedirs(os.path.join(BASE_DIR, "data"), exist_ok=True)
        print("Connecting to PostgreSQL...")
        print("  DATABASE_URL =", DATABASE_URL.split("@")[-1] if "@" in DATABASE_URL else DATABASE_URL)
        init_db()
        ip = _local_ip()
        is_frozen = getattr(sys, "frozen", False)

        # Prefer HTTPS (camera on other PCs). Fall back to HTTP if certs fail.
        # HTTPS disabled for maximum performance with Waitress on local LAN
        ssl_context = None
        scheme = "http"
        cert_file, key_file = None, None

        print("\n" + "=" * 65)
        print("  CBT SERVER APPLICATION  (PostgreSQL + Production ready)")
        print("  Students & Admin connect via browser")
        print("  For 1000+ concurrent use Gunicorn (see README_PRODUCTION.md)")
        print("=" * 65)
        if scheme == "https":
            print("\n  HTTPS is ON (needed for camera on other PCs)")
            print("  Browser may warn once: click Advanced → Proceed / Continue")
            print(f"\n  On this computer open:   https://127.0.0.1:5000")
            print(f"  On other PCs in network:  https://{ip}:5000")
        else:
            print("\n  Running on HTTP (camera may only work on this PC)")
            print(f"\n  On this computer open:   http://127.0.0.1:5000")
            print(f"  On other PCs in network:  http://{ip}:5000")
        print("\n  Default logins:")
        print("    Admin   →  username: admin     password: admin123")
        print("    Student →  username: student1  password: student123")
        print("\n  Keep this window OPEN while students use the CBT.")
        print("=" * 65 + "\n")

        def _serve():
            """
            Multi-PC lab serving rules:
            - If HTTPS cert exists → Werkzeug threaded + ssl_context
              (Waitress has no TLS; using it would advertise https:// while speaking HTTP.)
            - If no cert → Waitress multi-threaded HTTP (best concurrency),
              else Flask threaded HTTP.
            """
            if ssl_context is not None:
                print("  Engine: Werkzeug threaded + HTTPS (camera works on other PCs)")
                print("  (Waitress skipped because it cannot serve TLS)")
                app.run(
                    debug=False,
                    host="0.0.0.0",
                    port=5000,
                    use_reloader=False,
                    threaded=True,
                    ssl_context=ssl_context,
                )
                return

            # Plain HTTP path — use Waitress when available
            try:
                from waitress import serve
                print("  Engine: Waitress multi-threaded (HTTP)")
                print("  Camera on other PCs may be blocked by browser without HTTPS.")
                serve(app, host="0.0.0.0", port=5000, threads=32, channel_timeout=120)
                return
            except ImportError:
                pass
            print("  Engine: Flask threaded (HTTP)")
            app.run(
                debug=False,
                host="0.0.0.0",
                port=5000,
                use_reloader=False,
                threaded=True,
                ssl_context=None,
            )

        try:
            _serve()
        except Exception as ssl_err:
            print("Primary server failed:", ssl_err)
            print("Falling back to Flask threaded HTTP...\n")
            print(f"  Open: http://127.0.0.1:5000")
            print(f"  Network: http://{ip}:5000\n")
            app.run(
                debug=False,
                host="0.0.0.0",
                port=5000,
                use_reloader=False,
                threaded=True,
                ssl_context=None,
            )
    except Exception as e:
        import traceback
        print("\n" + "!" * 65)
        print("  CBT SERVER FAILED TO START")
        print("!" * 65)
        traceback.print_exc()
        print("\nCommon fixes:")
        print("  1. Port 5000 already in use — close other CBT windows / change port")
        print("  2. Rebuild exe after updating files")
        print("  3. Run from Command Prompt to see this error")
        print("  4. Antivirus may be blocking the exe")
        _pause_on_error()

