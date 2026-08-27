import os
import time
import random
import numpy as np
import pandas as pd
import networkx as nx

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA_DIR = os.path.join(BASE_DIR, "data", "extracted", "ml-100k")
MOVIES_FILE = os.path.join(DATA_DIR, "u.item")
RATINGS_FILE = os.path.join(DATA_DIR, "u.data")

ITERATIONS = 100

def load_local_data():
    movies_df = pd.read_csv(MOVIES_FILE, sep='|', encoding='latin-1', header=None, usecols=[0, 1], names=['movieId', 'title'])
    ratings_df = pd.read_csv(RATINGS_FILE, sep='\t', header=None, names=['userId', 'movieId', 'rating', 'timestamp'])
    return movies_df, ratings_df

def ingest_data(movies_df, ratings_df):
    print("\n=== NetworkX: Loading Data into Memory ===")
    start_time = time.time()
    
    # Create a directed graph
    G = nx.DiGraph()
    
    for _, row in movies_df.iterrows():
        G.add_node(f"Movie_{row['movieId']}", type='Movie', title=row['title'])
        
    # Add user nodes and rating edges
    for _, row in ratings_df.iterrows():
        u_node = f"User_{row['userId']}"
        m_node = f"Movie_{row['movieId']}"
        G.add_node(u_node, type='User')
        G.add_edge(u_node, m_node, rating=row['rating'], timestamp=row['timestamp'])
        
    total_time = time.time() - start_time
    return G, {
        "wall_time": total_time,
        "rels_per_sec": len(ratings_df) / total_time
    }

def run_read_workloads(G, user_ids, movie_ids):
    print("=== NetworkX: Running Query Benchmarks ===")
    query_results = {}
    
    # 1. Point Lookup
    latencies = []
    for _ in range(ITERATIONS):
        rand_id = f"Movie_{random.choice(movie_ids)}"
        t_start = time.perf_counter()
        _ = G.nodes[rand_id].get('title') if rand_id in G else None
        latencies.append((time.perf_counter() - t_start) * 1000)
    query_results["Point_Lookup"] = {"p50": np.percentile(latencies, 50), "p95": np.percentile(latencies, 95)}

    # 2. Indexed Lookup
    latencies = []
    for _ in range(ITERATIONS):
        rand_id = f"User_{random.choice(user_ids)}"
        t_start = time.perf_counter()
        _ = rand_id in G
        latencies.append((time.perf_counter() - t_start) * 1000)
    query_results["Indexed_Lookup"] = {"p50": np.percentile(latencies, 50), "p95": np.percentile(latencies, 95)}

    # 3. 1-Hop Traversal (User -> Rated Movies)
    latencies = []
    for _ in range(ITERATIONS):
        rand_id = f"User_{random.choice(user_ids)}"
        t_start = time.perf_counter()
        _ = list(G.successors(rand_id)) if rand_id in G else []
        latencies.append((time.perf_counter() - t_start) * 1000)
    query_results["1_Hop_Traversal"] = {"p50": np.percentile(latencies, 50), "p95": np.percentile(latencies, 95)}

    # 4. 2-Hop Traversal (User -> Movies -> Other Users)
    latencies = []
    for _ in range(ITERATIONS):
        rand_id = f"User_{random.choice(user_ids)}"
        t_start = time.perf_counter()
        neighbors = set()
        if rand_id in G:
            for movie in G.successors(rand_id):
                for other_user in G.predecessors(movie):
                    neighbors.add(other_user)
        latencies.append((time.perf_counter() - t_start) * 1000)
    query_results["2_Hop_Traversal"] = {"p50": np.percentile(latencies, 50), "p95": np.percentile(latencies, 95)}

    # 5. 3-Hop Traversal (User -> Movies -> Users -> Their Movies) with defensive Limit 50
    latencies = []
    for _ in range(ITERATIONS):
        rand_id = f"User_{random.choice(user_ids)}"
        t_start = time.perf_counter()
        deep_movies = set()
        if rand_id in G:
            movies = list(G.successors(rand_id))
            other_users = list(set(u for m in movies for u in G.predecessors(m)))[:50]  # Limit 50
            for u in other_users:
                for m2 in G.successors(u):
                    deep_movies.add(m2)
        latencies.append((time.perf_counter() - t_start) * 1000)
    query_results["3_Hop_Traversal"] = {"p50": np.percentile(latencies, 50), "p95": np.percentile(latencies, 95)}

    # 6. Aggregation (Average Rating)
    latencies = []
    for _ in range(ITERATIONS):
        rand_id = f"Movie_{random.choice(movie_ids)}"
        t_start = time.perf_counter()
        ratings = [G[u][rand_id]['rating'] for u in G.predecessors(rand_id)] if rand_id in G else []
        _ = sum(ratings) / len(ratings) if ratings else 0
        latencies.append((time.perf_counter() - t_start) * 1000)
    query_results["Aggregation_Avg"] = {"p50": np.percentile(latencies, 50), "p95": np.percentile(latencies, 95)}

    return query_results

if __name__ == "__main__":
    movies, ratings = load_local_data()
    G, ingest_m = ingest_data(movies, ratings)
    query_m = run_read_workloads(G, ratings['userId'].unique().tolist(), movies['movieId'].unique().tolist())
    
    os.makedirs("results", exist_ok=True)
    with open("results/networkx_full_report.txt", "w") as f:
        f.write(f"=== NETWORKX REPORT ===\nLoading Time: {ingest_m['wall_time']:.2f} s\nRels/Sec: {ingest_m['rels_per_sec']:.2f}\n")
        for k, v in query_m.items():
            f.write(f"{k}: p50={v['p50']:.2f} ms, p95={v['p95']:.2f} ms\n")
    print("NetworkX benchmark completed. Results saved to results/networkx_full_report.txt")
