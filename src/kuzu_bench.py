import os
import time
import random
import shutil
import numpy as np
import pandas as pd
import kuzu

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA_DIR = os.path.join(BASE_DIR, "data", "extracted", "ml-100k")
MOVIES_FILE = os.path.join(DATA_DIR, "u.item")
RATINGS_FILE = os.path.join(DATA_DIR, "u.data")
DB_PATH = os.path.join(BASE_DIR, "data", "kuzu_db")

ITERATIONS = 100

def load_local_data():
    movies_df = pd.read_csv(MOVIES_FILE, sep='|', encoding='latin-1', header=None, usecols=[0, 1], names=['movieId', 'title'])
    ratings_df = pd.read_csv(RATINGS_FILE, sep='\t', header=None, names=['userId', 'movieId', 'rating', 'timestamp'])
    return movies_df, ratings_df

def prepare_db():
    if os.path.exists(DB_PATH):
        try:
            if os.path.isdir(DB_PATH):
                shutil.rmtree(DB_PATH)
            else:
                os.remove(DB_PATH)
        except Exception as e:
            print(f"Error removing existing database: {e}")
            
    db = kuzu.Database(DB_PATH)
    conn = kuzu.Connection(db)
    
    # Create tables
    conn.execute("CREATE NODE TABLE Movie(id INT64, title STRING, PRIMARY KEY(id))")
    conn.execute("CREATE NODE TABLE User(id INT64, PRIMARY KEY(id))")
    conn.execute("CREATE REL TABLE RATED(FROM User TO Movie, rating INT64, timestamp INT64)")
    return conn

def ingest_data(conn, movies_df, ratings_df):
    print("\n=== KùzuDB: Loading Data ===")
    start_time = time.time()
    # Ingest Movies
    for _, row in movies_df.iterrows():
        conn.execute(f"CREATE (:Movie {{id: {row['movieId']}, title: '{row['title'].replace(chr(39), chr(34))}'}})")
    # Ingest Users and RATED relationships
    unique_users = ratings_df['userId'].unique()
    for uid in unique_users:
        conn.execute(f"CREATE (:User {{id: {uid}}})")

    # Ingest RATED relationships
    for _, row in ratings_df.iterrows():
        conn.execute(f"MATCH (u:User {{id: {row['userId']}}}), (m:Movie {{id: {row['movieId']}}}) CREATE (u)-[:RATED {{rating: {row['rating']}, timestamp: {row['timestamp']}}}]->(m)")
        
    total_time = time.time() - start_time
    return {
        "wall_time": total_time,
        "nodes_per_sec": (len(movies_df) + len(unique_users)) / total_time,
        "rels_per_sec": len(ratings_df) / total_time
    }

def run_read_workloads(conn, user_ids, movie_ids):
    print("=== KùzuDB: Running Queries ===")
    queries = {
        "Point_Lookup": "MATCH (m:Movie) WHERE m.id = $id RETURN m.title",
        "Indexed_Lookup": "MATCH (u:User) WHERE u.id = $id RETURN u.id",
        "1_Hop_Traversal": "MATCH (u:User)-[:RATED]->(m:Movie) WHERE u.id = $id RETURN m.title",
        "2_Hop_Traversal": "MATCH (u:User)-[:RATED]->(m:Movie)<-[:RATED]-(o:User) WHERE u.id = $id RETURN count(distinct o)",
        "3_Hop_Traversal": "MATCH (u:User)-[:RATED]->(m:Movie)<-[:RATED]-(o:User) WHERE u.id = $id WITH o LIMIT 50 MATCH (o)-[:RATED]->(m2:Movie) RETURN count(distinct m2)",
        "Aggregation_Avg": "MATCH (m:Movie)<-[r:RATED]-() WHERE m.id = $id RETURN avg(r.rating)"
    }
    query_results = {}
    for name, cypher in queries.items():
        latencies = []
        param_list = movie_ids if "Movie" in cypher else user_ids
        
        for _ in range(ITERATIONS):
            rand_id = int(random.choice(param_list))
            t_start = time.perf_counter()
            conn.execute(cypher, {"id": rand_id})
            latencies.append((time.perf_counter() - t_start) * 1000)
            
        query_results[name] = {"p50": np.percentile(latencies, 50), "p95": np.percentile(latencies, 95)}
    return query_results

if __name__ == "__main__":
    movies, ratings = load_local_data()
    conn = prepare_db()
    ingest_m = ingest_data(conn, movies, ratings)
    query_m = run_read_workloads(conn, ratings['userId'].unique().tolist(), movies['movieId'].unique().tolist())
    
    os.makedirs("results", exist_ok=True)
    with open("results/kuzu_full_report.txt", "w") as f:
        f.write(f"=== KÙZUDB REPORT ===\nLoading Time: {ingest_m['wall_time']:.2f} s\nRels/Sec: {ingest_m['rels_per_sec']:.2f}\n")
        for k, v in query_m.items():
            f.write(f"{k}: p50={v['p50']:.2f} ms, p95={v['p95']:.2f} ms\n")
    print("KùzuDB benchmark completed. Results saved to results/kuzu_full_report.txt")
