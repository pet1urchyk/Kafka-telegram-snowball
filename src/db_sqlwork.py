import sqlite3

DB_NAME = "crawler_local.db"

def init_db():
    conn = sqlite3.connect(DB_NAME)
    cursor = conn.cursor()
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS registry (
            channel_id INTEGER PRIMARY KEY,
            status TEXT,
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
    
    conn.commit()
    conn.close()

def save_registry_state(channel_id, status, depth, run_id, username):
    conn = sqlite3.connect(DB_NAME)
    cursor = conn.cursor()
    cursor.execute("""
        INSERT OR REPLACE INTO registry (channel_id, status, depth, run_id, username)
        VALUES (?, ?, ?, ?, ?)
    """, (channel_id, status, depth, run_id, username))
    conn.commit()
    conn.close()

def save_edge(run_id, from_id, to_id, kind, evidence):
    conn = sqlite3.connect(DB_NAME)
    cursor = conn.cursor()
    cursor.execute("""
        INSERT INTO edges (run_id, from_id, to_id, type, evidence)
        VALUES (?, ?, ?, ?, ?)
    """, (run_id, from_id, to_id, kind, evidence))
    conn.commit()
    conn.close()    