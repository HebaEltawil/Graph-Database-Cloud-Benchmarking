import os
import time
import random
import concurrent.futures
import numpy as np
import pandas as pd
from dotenv import load_dotenv
from neo4j import GraphDatabase
load_dotenv()

NEO4J_AURA_URI = os.getenv("NEO4J_AURA_URI")
NEO4J_AURA_USER = os.getenv("NEO4J_AURA_USER")
NEO4J_AURA_PASSWORD = os.getenv("NEO4J_AURA_PASSWORD")

DATA_DIR = os.path.join("data", "extracted", "ml-100k")
MOVIES_FILE = os.path.join(DATA_DIR, "u.item")
RATINGS_FILE = os.path.join(DATA_DIR, "u.data")

ITERATIONS = 100
CONCURRENCY_CLIENTS = 10

def load_local_data():
    movies_df = pd.read_csv(MOVIES_FILE, sep='|', encoding='latin-1', header=None, usecols=[0, 1], names=['movieId', 'title'])
    ratings_df = pd.read_csv(RATINGS_FILE, sep='\t', header=None, names=['userId', 'movieId', 'rating', 'timestamp'])
    return movies_df, ratings_df

def clear_database(driver):
    print("Clearing the database...")
    with driver.session() as session:
        session.run("MATCH (n) DETACH DELETE n")

def create_constraints(driver):
    print("Creating constraints...")
    with driver.session() as session:
        session.run("CREATE CONSTRAINT UNIQUE_MOVIE_ID IF NOT EXISTS FOR (m:Movie) REQUIRE m.id IS UNIQUE")
        session.run("CREATE CONSTRAINT UNIQUE_USER_ID IF NOT EXISTS FOR (u:User) REQUIRE u.id IS UNIQUE")

def ingest_data(driver, movies_df, ratings_df):
    print("Ingesting data into Neo4j Aura...")
    movies_list = movies_df.to_dict(orient='records')
    ratings_list = ratings_df.to_dict(orient='records')
    
    start_time = time.time()
    with driver.session() as session:
        session.run("UNWIND $batch AS row CREATE (m:Movie {id: row.movieId, title: row.title})", batch=movies_list)
        batch_size = 5000
        for i in range(0, len(ratings_list), batch_size):
            batch = ratings_list[i:i + batch_size]
            session.run("""
                UNWIND $batch AS row
                MERGE (u:User {id: row.userId})
                WITH u, row
                MATCH (m:Movie {id: row.movieId})
                CREATE (u)-[:RATED {rating: row.rating, timestamp: row.timestamp}]->(m)
            """, batch=batch)
            
    end_time = time.time()
    total_time = end_time - start_time
    return {
        "wall_time": total_time,
        "nodes_per_sec": (len(movies_df) + len(ratings_df['userId'].unique())) / total_time,
        "rels_per_sec": len(ratings_df) / total_time
    }

def run_read_workloads(driver, user_ids, movie_ids):
    print("Running read workloads...")
    queries = {
        "Point_Lookup": "MATCH (m:Movie {id: $id}) RETURN m.title",
        "Indexed_Lookup": "MATCH (u:User {id: $id}) RETURN u.id",
        "1_Hop_Traversal": "MATCH (u:User {id: $id})-[:RATED]->(m:Movie) RETURN m.title",
        "2_Hop_Traversal": "MATCH (u:User {id: $id})-[:RATED]->(m:Movie)<-[:RATED]-(o:User) RETURN count(distinct o)",
        "3_Hop_Traversal": "MATCH (u:User {id: $id})-[:RATED]->(m:Movie)<-[:RATED]-(o:User) WITH o LIMIT 50 MATCH (o)-[:RATED]->(m2:Movie) RETURN count(distinct m2)",
        "Aggregation_Avg": "MATCH (m:Movie)<-[r:RATED]-() WHERE m.id = $id RETURN avg(r.rating)"
    }
    
    query_results = {}
    with driver.session() as session:
        for name, cypher in queries.items():
            latencies = []
            param_list = movie_ids if "Movie" in cypher or "m." in cypher else user_ids
            session.run(cypher, id=int(random.choice(param_list))).consume()
            
            for _ in range(ITERATIONS):
                rand_id = int(random.choice(param_list))
                t_start = time.perf_counter()
                session.run(cypher, id=rand_id).consume()
                latencies.append((time.perf_counter() - t_start) * 1000)
                
            query_results[name] = {"p50": np.percentile(latencies, 50), "p95": np.percentile(latencies, 95)}
            print(f"  - {name}: p50 = {query_results[name]['p50']:.2f} ms | p95 = {query_results[name]['p95']:.2f} ms")
    return query_results

def simulate_client(driver, user_ids, movie_ids):
    operations = 0
    start = time.time()
    with driver.session() as session:
        while time.time() - start < 10:
            mode = random.choice(["read", "read", "write"])
            if mode == "read":
                uid = int(random.choice(user_ids))
                session.run("MATCH (u:User {id: $id})-[:RATED]->(m:Movie) RETURN m.title", id=uid).consume()
            else:
                uid = random.randint(5000, 10000)
                mid = int(random.choice(movie_ids))
                session.run("MERGE (u:User {id: $id}) WITH u MATCH (m:Movie {id: $id2}) CREATE (u)-[:RATED {rating: 5}]->(m)", id=uid, id2=mid).consume()
            operations += 1
    return operations

def run_mixed_workload(driver, user_ids, movie_ids):
    print("Running mixed workload with concurrency...")
    start_time = time.time()
    total_ops = 0
    with concurrent.futures.ThreadPoolExecutor(max_workers=CONCURRENCY_CLIENTS) as executor:
        futures = [executor.submit(simulate_client, driver, user_ids, movie_ids) for _ in range(CONCURRENCY_CLIENTS)]
        for future in concurrent.futures.as_completed(futures):
            total_ops += future.result()
    elapsed = time.time() - start_time
    return total_ops / elapsed

if __name__ == "__main__":
    movies, ratings = load_local_data()
    u_users = ratings['userId'].unique().tolist()
    u_movies = movies['movieId'].unique().tolist()
    
    with GraphDatabase.driver(NEO4J_AURA_URI, auth=(NEO4J_AURA_USER, NEO4J_AURA_PASSWORD)) as driver:
        driver.verify_connectivity()
        clear_database(driver)
        create_constraints(driver)
        
        ingest_m = ingest_data(driver, movies, ratings)
        query_m = run_read_workloads(driver, u_users, u_movies)
        mixed_m = run_mixed_workload(driver, u_users, u_movies)
        
        os.makedirs("results", exist_ok=True)
        with open("results/neo4j_full_report.txt", "w") as f:
            f.write("=== NEO4J AURA BENCHMARK REPORT ===\n\n")
            f.write(f"1. DATA LOADING\n   - Wall Time: {ingest_m['wall_time']:.2f} s\n   - Nodes/sec: {ingest_m['nodes_per_sec']:.2f}\n   - Rels/sec: {ingest_m['rels_per_sec']:.2f}\n\n")
            f.write("2. LATENCIES (p50 / p95 ms)\n")
            for k, v in query_m.items():
                f.write(f"   - {k}: p50={v['p50']:.2f} ms, p95={v['p95']:.2f} ms\n")
            f.write(f"\n3. MIXED WORKLOAD CONCURRENCY\n   - Sustained QPS: {mixed_m:.2f} QPS\n\n")
            f.write("4. FOOTPRINT\n   - Specs: Free Tier Tier (Limited vCPU/RAM capped)\n")
    print("All benchmark results saved to results/neo4j_full_report.txt.")
