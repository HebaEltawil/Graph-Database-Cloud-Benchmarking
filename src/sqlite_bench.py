import os
import time
import random
import sqlite3
import numpy as np
import pandas as pd

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA_DIR = os.path.join(BASE_DIR, "data", "extracted", "ml-100k")
MOVIES_FILE = os.path.join(DATA_DIR, "u.item")
RATINGS_FILE = os.path.join(DATA_DIR, "u.data")
DB_PATH = os.path.join(BASE_DIR, "data", "sqlite_graph.db")

ITERATIONS = 100

def load_local_data():
    movies_df = pd.read_csv(MOVIES_FILE, sep='|', encoding='latin-1', header=None, usecols=[0, 1], names=['movieId', 'title'])
    ratings_df = pd.read_csv(RATINGS_FILE, sep='\t', header=None, names=['userId', 'movieId', 'rating', 'timestamp'])
    return movies_df, ratings_df

def prepare_db():
    # Remove existing database if it exists
    if os.path.exists(DB_PATH):
        os.remove(DB_PATH)
    # Initialize SQLite database and create tables
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()
    cursor.execute("CREATE TABLE Movies (id INTEGER PRIMARY KEY, title TEXT)")
    cursor.execute("CREATE TABLE Users (id INTEGER PRIMARY KEY)")
    cursor.execute("CREATE TABLE Rated (userId INTEGER, movieId INTEGER, rating INTEGER, timestamp INTEGER)")
    cursor.execute("CREATE INDEX idx_rated_user ON Rated(userId)")
    cursor.execute("CREATE INDEX idx_rated_movie ON Rated(movieId)")
    conn.commit()
    return conn

def ingest_data(conn, movies_df, ratings_df):
    print("\n=== SQLite Graph: Loading Data ===")
    cursor = conn.cursor()
    start_time = time.time()
    # Insert movies, users, and ratings into the database
    cursor.executemany("INSERT INTO Movies VALUES (?, ?)", movies_df.values.tolist())
    unique_users = [[int(x)] for x in ratings_df['userId'].unique()]
    cursor.executemany("INSERT INTO Users VALUES (?)", unique_users)
    cursor.executemany("INSERT INTO Rated VALUES (?, ?, ?, ?)", ratings_df.values.tolist())
    conn.commit()
    
    total_time = time.time() - start_time
    return {
        "wall_time": total_time,
        "rels_per_sec": len(ratings_df) / total_time
    }

def run_read_workloads(conn, user_ids, movie_ids):
    print("=== SQLite Graph: Running Queries ===")
    cursor = conn.cursor()
    
    queries = {
        "Point_Lookup": "SELECT title FROM Movies WHERE id = ?",
        "Indexed_Lookup": "SELECT id FROM Users WHERE id = ?",
        "1_Hop_Traversal": "SELECT m.title FROM Rated r JOIN Movies m ON r.movieId = m.id WHERE r.userId = ?",
        "2_Hop_Traversal": "SELECT COUNT(DISTINCT r2.userId) FROM Rated r1 JOIN Rated r2 ON r1.movieId = r2.movieId WHERE r1.userId = ?",
        "3_Hop_Traversal": "SELECT COUNT(DISTINCT r3.movieId) FROM Rated r1 JOIN Rated r2 ON r1.movieId = r2.movieId JOIN Rated r3 ON r2.userId = r3.userId WHERE r1.userId = ? LIMIT 50",
        "Aggregation_Avg": "SELECT AVG(rating) FROM Rated WHERE movieId = ?"
    }
    query_results = {}
    for name, sql in queries.items():
        latencies = []
        param_list = movie_ids if "Movies" in sql or "movieId" in sql else user_ids
        
        for _ in range(ITERATIONS):
            rand_id = int(random.choice(param_list))
            t_start = time.perf_counter()
            cursor.execute(sql, (rand_id,))
            cursor.fetchall()
            latencies.append((time.perf_counter() - t_start) * 1000)
            
        query_results[name] = {"p50": np.percentile(latencies, 50), "p95": np.percentile(latencies, 95)}
    return query_results

if __name__ == "__main__":
    movies, ratings = load_local_data()
    conn = prepare_db()
    ingest_m = ingest_data(conn, movies, ratings)
    query_m = run_read_workloads(conn, ratings['userId'].unique().tolist(), movies['movieId'].unique().tolist())
    
    os.makedirs("results", exist_ok=True)
    with open("results/sqlite_full_report.txt", "w") as f:
        f.write(f"=== SQLITE GRAPH REPORT ===\nLoading Time: {ingest_m['wall_time']:.2f} s\nRels/Sec: {ingest_m['rels_per_sec']:.2f}\n")
        for k, v in query_m.items():
            f.write(f"{k}: p50={v['p50']:.2f} ms, p95={v['p95']:.2f} ms\n")
    print("SQLite benchmark completed. Results saved to results/sqlite_full_report.txt")