import sqlite3
import os
from pathlib import Path

DB_NAME = os.getenv("DB_PATH", "crawler_local.db")

def get_connection():
    db_path = Path(DB_NAME)
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(db_path), timeout=30.0)
    conn.execute("PRAGMA journal_mode=WAL;")
    return conn

def init_db():
    with get_connection() as conn:
        cursor = conn.cursor()
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS registry (
                channel_id INTEGER PRIMARY KEY,
                status TEXT NOT NULL DEFAULT 'pending',
                depth INTEGER,
                run_id TEXT,
                username TEXT
            )
        """)
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS edges (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                run_id TEXT,
                from_id INTEGER,
                to_id INTEGER,
                type TEXT,
                evidence TEXT
            )
        """)
        cursor.execute("""
            CREATE INDEX IF NOT EXISTS idx_registry_status ON registry(status);
        """)
        cursor.execute("""
            DELETE FROM edges
            WHERE id NOT IN (
                SELECT MIN(id)
                FROM edges
                GROUP BY run_id, from_id, to_id, type, evidence
            )
        """)
        cursor.execute("""
            CREATE UNIQUE INDEX IF NOT EXISTS uq_edges_event
            ON edges(run_id, from_id, to_id, type, evidence)
        """)
        conn.commit()

def get_all_registry(limit=None):
    with get_connection() as conn:
        cursor = conn.cursor()
        stmt = """
            SELECT channel_id, status, depth, run_id, username 
            FROM registry
        """
        if limit is not None:
            stmt += " LIMIT ?"
            cursor.execute(stmt, (limit,))
        else:
            cursor.execute(stmt)

        rows = cursor.fetchall()
        return [
            {
                "channel_id": row[0],
                "status": row[1],
                "depth": row[2],
                "run_id": row[3],
                "username": row[4]
            }
            for row in rows
        ]

def get_all_edges(limit=None):
    with get_connection() as conn:
        cursor = conn.cursor()
        stmt = """
            SELECT id, run_id, from_id, to_id, type, evidence 
            FROM edges
        """
        if limit is not None:
            stmt += " LIMIT ?"
            cursor.execute(stmt, (limit,))
        else:
            cursor.execute(stmt)
        rows = cursor.fetchall()
        return [
            {
                "id": row[0],
                "run_id": row[1],
                "from_id": row[2],
                "to_id": row[3],
                "type": row[4],
                "evidence": row[5]
            }
            for row in rows
        ]

def save_registry_batch(records): 
    with get_connection() as conn:
        cursor = conn.cursor()
        cursor.executemany("""
            INSERT INTO registry (channel_id, status, depth, run_id, username)
            VALUES (?, ?, ?, ?, ?)
            ON CONFLICT(channel_id) DO UPDATE SET 
                status=excluded.status, 
                depth=excluded.depth, 
                run_id=excluded.run_id, 
                username=COALESCE(excluded.username, registry.username)
        """, records)
        conn.commit()

def save_edges_batch(edges):
    with get_connection() as conn:
        cursor = conn.cursor()
        cursor.executemany("""
            INSERT OR IGNORE INTO edges (run_id, from_id, to_id, type, evidence)
            VALUES (?, ?, ?, ?, ?)
        """, edges)
        conn.commit()

def delete_registry_batch(channel_ids):
    if not channel_ids:
        return
    with get_connection() as conn:
        cursor = conn.cursor()
        cursor.executemany(
            "DELETE FROM registry WHERE channel_id = ?",
            [(channel_id,) for channel_id in channel_ids],
        )
        conn.commit()

def get_pending_channels():
    with get_connection() as conn:
        cursor = conn.cursor()
        cursor.execute("""
            SELECT channel_id, username, depth, run_id 
            FROM registry 
            WHERE status = 'pending'
        """)
        return cursor.fetchall()