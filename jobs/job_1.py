import numpy as np
import time
import sys

def main():
    print("=== Matrix Multiplication Demo Job ===", flush=True)
    print("Initializing large random matrices...", flush=True)
    
    # We will run a loop to simulate a steady CPU load spike over ~15 seconds
    iterations = 8
    size = 2500
    
    start_all = time.time()
    for i in range(iterations):
        print(f"Iteration {i+1}/{iterations}: Multiplying {size}x{size} matrices...", flush=True)
        t0 = time.time()
        
        A = np.random.rand(size, size)
        B = np.random.rand(size, size)
        C = np.dot(A, B)
        
        t1 = time.time()
        print(f"Iteration {i+1} completed in {t1 - t0:.2f} seconds. Sum check: {np.sum(C):.2f}", flush=True)
        # Yield slightly to allow process stats to update cleanly
        time.sleep(0.5)
        
    print(f"Demo complete! Total time taken: {time.time() - start_all:.2f} seconds", flush=True)

if __name__ == "__main__":
    main()
