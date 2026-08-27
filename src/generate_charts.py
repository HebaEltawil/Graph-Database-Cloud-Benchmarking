import os
import matplotlib.pyplot as plt


os.makedirs("results", exist_ok=True)

platforms = ['CognoDB', 'Neo4j Aura', 'KùzuDB', 'NetworkX', 'SQLite']
latencies_3hop = [138.44, 65.09, 11.13, 2.25, 390.25]

plt.figure(figsize=(10, 6))
bars = plt.bar(platforms, latencies_3hop, color=['#1f77b4', '#ff7f0e', '#2ca02c', '#d62728', '#9467bd'])

plt.title('3-Hop Traversal Latency Comparison (p50)', fontsize=14, fontweight='bold')
plt.xlabel('Database Platform', fontsize=12)
plt.ylabel('Latency (ms) - Lower is Better', fontsize=12)
plt.yscale('log') # Using logarithmic scale due to the large difference in values for SQLite

# Add latency values on top of each bar
for bar in bars:
    yval = bar.get_height()
    plt.text(bar.get_x() + bar.get_width()/2.0, yval, f'{yval} ms', va='bottom', ha='center', fontsize=10, fontweight='bold')

plt.tight_layout()
plt.savefig('results/latency_comparison.png', dpi=300)
print("Chart saved successfully to results/latency_comparison.png")
