import os
import random
import time
import concurrent.futures
import numpy as np
import pandas as pd
from dotenv import load_dotenv 
from neo4j import GraphDatabase

load_dotenv()

CONCODB_URI = os.getenv("CONCODB_URI")
CONCODB_USER = os.getenv("CONCODB_USER")   
CONCODB_PASSWORD = os.getenv("CONCODB_PASSWORD")

ITERATIONS = 100
CONCURRENCY_CLIENTS = 10 

DATA_DIR = os.path.join("data", "extracted", "ml-100k")
MOVIES_FILE = os.path.join(DATA_DIR, "u.item")
RATINGS_FILE = os.path.join(DATA_DIR, "u.data")


def test_connection():
    print("Testing connection to ConcoDB...")
    try:
        with GraphDatabase.driver(CONCODB_URI, auth=(CONCODB_USER, CONCODB_PASSWORD)) as driver:
            driver.verify_connectivity()
        print("Connection to ConcoDB successful.")
        return True
    except Exception as e:
        print(f"Connection to ConcoDB failed: {e}")
        return False

def load_local_data():
    print("Loading local data...")
    try:
        movies_df = pd.read_csv(MOVIES_FILE, sep='|', encoding='latin-1', header=None, usecols=[0, 1], names=['movieId', 'title'])
        ratings_df = pd.read_csv(RATINGS_FILE, sep='\t', header=None, names=['userId', 'movieId', 'rating', 'timestamp'])
        print(f"Loaded {len(movies_df)} movies and {len(ratings_df)} ratings.")
        return movies_df, ratings_df
    except Exception as e:
        print(f"Error loading local data: {e}")
        return None, None

def clear_database(driver):
    print("Clearing the database...")
    try:
        with driver.session() as session:
            session.run("MATCH (n) DETACH DELETE n")
        print("Database cleared successfully.")
    except Exception as e:
        print(f"Error clearing the database: {e}")

def create_constraints(driver):
    print("Creating constraints...")
    try:
        with driver.session() as session:
            session.run("CREATE CONSTRAINT UNIQUE_MOVIE_ID IF NOT EXISTS FOR (m:Movie) REQUIRE m.id IS UNIQUE")
            session.run("CREATE CONSTRAINT UNIQUE_USER_ID IF NOT EXISTS FOR (u:User) REQUIRE u.id IS UNIQUE")
        print("Constraints created successfully.")
    except Exception as e:
        print(f"Error creating constraints: {e}")

def ingest_data(driver, movies_df, ratings_df):
    print("Ingesting data into ConcoDB...")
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
    nodes_count = len(movies_df) + len(ratings_df['userId'].unique())
    relationships_count = len(ratings_df)
    
    metrics = {
        "wall_time": total_time,
        "nodes_per_sec": nodes_count / total_time,
        "rels_per_sec": relationships_count / total_time
    }
    print(f"Data ingestion completed in {total_time:.2f} seconds | {metrics['nodes_per_sec']:.2f} nodes/sec | {metrics['rels_per_sec']:.2f} rels/sec")
    return metrics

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
                
            query_results[name] = {
                "p50": np.percentile(latencies, 50),
                "p95": np.percentile(latencies, 95)
            }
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
    print(f"Running mixed workload with {CONCURRENCY_CLIENTS} concurrent clients...")
    print("  - Each client will run for 10 seconds, performing a mix of read and write operations.")
    start_time = time.time()
    total_ops = 0
    
    with concurrent.futures.ThreadPoolExecutor(max_workers=CONCURRENCY_CLIENTS) as executor:
        futures = [executor.submit(simulate_client, driver, user_ids, movie_ids) for _ in range(CONCURRENCY_CLIENTS)]
        for future in concurrent.futures.as_completed(futures):
            total_ops += future.result()
            
    elapsed = time.time() - start_time
    qps = total_ops / elapsed
    print(f"  - Sustained QPS ({CONCURRENCY_CLIENTS} clients): {qps:.2f} Queries/Second (QPS)")
    return qps

def check_footprint(driver):
    print("Checking footprint of the ConcoDB instance...")
    print("  - Note: Free Tier instances have limited visibility into resource usage.")
    print("  - Stored Data Size: Not directly observable via driver (Free Tier limitation)")
    print("  - Instance Specs: Burstable 0.5 vCPU, 256 MB RAM, 1 GB disk")
    return "Burstable 0.5 vCPU, 256 MB RAM"

def save_all_results(ingest, queries, mixed, footprint):
    print("Saving all benchmark results to results/cognodb_full_report.txt...")
    os.makedirs("results", exist_ok=True)
    with open("results/cognodb_full_report.txt", "w") as f:
        f.write("=== COGNODB BENCHMARK REPORT ===\n\n")
        f.write(f"1. DATA LOADING\n   - Wall Time: {ingest['wall_time']:.2f} s\n   - Nodes/sec: {ingest['nodes_per_sec']:.2f}\n   - Rels/sec: {ingest['rels_per_sec']:.2f}\n\n")
        f.write("2. LATENCIES (p50 / p95 ms)\n")
        for k, v in queries.items():
            f.write(f"   - {k}: p50={v['p50']:.2f} ms, p95={v['p95']:.2f} ms\n")
        f.write(f"\n3. MIXED WORKLOAD CONCURRENCY\n   - Sustained QPS ({CONCURRENCY_CLIENTS} clients): {mixed:.2f} QPS\n\n")
        f.write(f"4. FOOTPRINT\n   - Specs: {footprint}\n")
    print("All benchmark results saved successfully.")

if __name__ == "__main__":
    print("Starting CognoDB benchmark script...")
    connection_successful = test_connection()
    if connection_successful:
        movies, ratings = load_local_data()
        u_users = ratings['userId'].unique().tolist()
        u_movies = movies['movieId'].unique().tolist()
        with GraphDatabase.driver(CONCODB_URI, auth=(CONCODB_USER, CONCODB_PASSWORD)) as driver:
            driver.verify_connectivity()
            clear_database(driver)
            create_constraints(driver)
            ingest_m = ingest_data(driver, movies, ratings)
            query_m = run_read_workloads(driver, u_users, u_movies)
            mixed_m = run_mixed_workload(driver, u_users, u_movies)
            footprint_m = check_footprint(driver)
            save_all_results(ingest_m, query_m, mixed_m, footprint_m)
    else:
        print("Benchmark script terminated due to connection failure.")
    print("CognoDB benchmark script completed successfully.")

