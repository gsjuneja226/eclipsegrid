import random
import time
import sys

def main():
    print("=== Monte Carlo Pi Estimation Demo Job ===", flush=True)
    num_samples = 30000000
    print(f"Target sample size: {num_samples:,} points", flush=True)
    
    inside_circle = 0
    start_time = time.time()
    
    # We will print progress every 10%
    step = num_samples // 10
    
    for i in range(num_samples):
        x = random.random()
        y = random.random()
        if x*x + y*y <= 1.0:
            inside_circle += 1
            
        if (i + 1) % step == 0:
            progress = ((i + 1) // step) * 10
            elapsed = time.time() - start_time
            current_pi = 4.0 * inside_circle / (i + 1)
            print(f"Calculated: {i + 1:,}/{num_samples:,} samples | Progress: {progress}% | Current Pi Estimate: {current_pi:.6f} | Elapsed: {elapsed:.2f}s", flush=True)
            # Sleep slightly to prevent instantaneous completion and show dynamic streaming logs
            time.sleep(0.1)
            
    final_pi = 4.0 * inside_circle / num_samples
    total_time = time.time() - start_time
    print(f"Estimation finished! Final Pi: {final_pi:.6f} (Error: {abs(final_pi - 3.14159265):.6f})", flush=True)
    print(f"Total Pi job execution time: {total_time:.2f} seconds", flush=True)

if __name__ == "__main__":
    main()
