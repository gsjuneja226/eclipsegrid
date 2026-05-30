import time
import sys
import numpy as np
from sklearn.datasets import make_classification
from sklearn.ensemble import RandomForestClassifier

def perform_heavy_computation(duration_seconds=60):
    """
    Pins the CPU by executing a mix of scikit-learn model fitting and
    heavy numpy matrix operations for a controlled duration of time.
    """
    start_time = time.time()
    operations_count = 0
    
    # Generate a large dataset
    X, y = make_classification(n_samples=15000, n_features=25, random_state=42)
    
    while time.time() - start_time < duration_seconds:
        # 1. Train a Random Forest model on all cores
        clf = RandomForestClassifier(n_estimators=30, max_depth=12, random_state=42, n_jobs=-1)
        clf.fit(X, y)
        
        # 2. Perform heavy matrix multiplications
        A = np.random.rand(1500, 1500)
        B = np.random.rand(1500, 1500)
        C = np.dot(A, B)
        
        operations_count += 1
        # Brief sleep to yield system control slightly
        time.sleep(0.1)
        
    return operations_count

def main():
    print("==================================================", flush=True)
    print("      HEAVY 15-MINUTE ML GRID SHOWCASE JOB        ", flush=True)
    print("==================================================", flush=True)
    print("This job is designed to simulate a sustained, real-world", flush=True)
    print("distributed ML training workload over a 15-minute cycle.", flush=True)
    print("It will pin the worker node's CPU usage to demonstrate", flush=True)
    print("load spikes and parallel performance tracking.", flush=True)
    print("--------------------------------------------------\n", flush=True)
    
    total_stages = 15
    stage_duration = 60 # seconds
    start_all = time.time()
    
    for stage in range(1, total_stages + 1):
        stage_start = time.time()
        percent_done = int((stage / total_stages) * 100)
        
        print(f"[STAGE {stage:02d}/{total_stages:02d}] Initializing computation cycle... ({percent_done}% complete)", flush=True)
        print("  Status: Fitting RandomForest models and running matrix dot products...", flush=True)
        
        # Execute heavy load for exactly 60 seconds
        ops = perform_heavy_computation(stage_duration)
        
        elapsed_stage = time.time() - stage_start
        elapsed_total_min = (time.time() - start_all) / 60
        
        print(f"  Result: Completed {ops} computation rounds in {elapsed_stage:.2f} seconds.", flush=True)
        print(f"  Telemetry: CPU spiked. Elapsed elapsed time: {elapsed_total_min:.2f} minutes.", flush=True)
        print("--------------------------------------------------", flush=True)
        
    total_elapsed = time.time() - start_all
    print("\n==================================================", flush=True)
    print("  HEAVY GRID SHOWCASE WORKLOAD COMPLETE!", flush=True)
    print(f"  Total elapsed time: {total_elapsed / 60:.2f} minutes ({total_elapsed:.2f} seconds)", flush=True)
    print("==================================================", flush=True)

if __name__ == "__main__":
    main()
