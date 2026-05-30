import os
import sys
import time
import socket
import argparse
import subprocess
import threading
import psutil
import socketio

# Argument Parser
parser = argparse.ArgumentParser(description="EclipseGrid Worker Node Agent")
parser.add_argument("--master", type=str, help="IP address of the Master Node (e.g. 192.168.1.5)")
parser.add_argument("--port", type=int, default=5050, help="Port of the Master Node (default 5050)")
args = parser.parse_args()

# Constants
UDP_PORT = 5001
sio = socketio.Client(reconnection_delay=2, reconnection_delay_max=5)

# Worker runtime status variables
current_job = "None"
worker_status = "idle"
master_ip = None
master_port = args.port

# Robust GPU telemetry collector
def get_gpu_usage():
    # 1. Try importing GPUtil
    try:
        import GPUtil
        gpus = GPUtil.getGPUs()
        if gpus:
            return float(gpus[0].load * 100)
    except Exception:
        pass
    
    # 2. Try executing nvidia-smi CLI command
    try:
        startupinfo = None
        if os.name == 'nt':
            startupinfo = subprocess.STARTUPINFO()
            startupinfo.dwFlags |= subprocess.STARTF_USESHOWWINDOW
            
        out = subprocess.check_output(
            ["nvidia-smi", "--query-gpu=utilization.gpu", "--format=csv,noheader,nounits"],
            startupinfo=startupinfo,
            text=True
        )
        return float(out.strip())
    except Exception:
        pass
        
    return 0.0

# Get the specific local IP used to contact the Master
def get_local_ip(dest_ip):
    try:
        # Create dummy socket to retrieve local IP bound to the master subnet interface
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect((dest_ip, master_port))
        ip = s.getsockname()[0]
        s.close()
        return ip
    except Exception:
        # Fallback to local hostname resolution
        try:
            return socket.gethostbyname(socket.gethostname())
        except Exception:
            return "127.0.0.1"

# UDP Broadcast Receiver for Auto-Discovery
def discover_master():
    print(f"\n[DISCOVERY] Bounded to LAN. Listening for master beacon on UDP port {UDP_PORT}...")
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    try:
        s.bind(("", UDP_PORT))
    except Exception as e:
        print(f"[DISCOVERY ERROR] Cannot bind to UDP port {UDP_PORT}: {e}")
        print("Please check firewall permissions. Exiting.")
        sys.exit(1)
        
    while True:
        try:
            data, addr = s.recvfrom(1024)
            msg = data.decode('utf-8')
            if msg.startswith("ECLIPSEGRID_MASTER"):
                _, port_str = msg.split(":")
                discovered_ip = addr[0]
                discovered_port = int(port_str)
                print(f"[DISCOVERY] Found Master Coordinator: {discovered_ip}:{discovered_port}")
                s.close()
                return discovered_ip, discovered_port
        except Exception as e:
            print(f"[DISCOVERY WARNING] Broadcast listen warning: {e}")
            time.sleep(1.0)

# Thread: Sends real-time telemetry heartbeats to master
def telemetry_heartbeat_sender():
    while True:
        if sio.connected:
            try:
                cpu = psutil.cpu_percent(interval=None)
                ram = psutil.virtual_memory().percent
                gpu = get_gpu_usage()
                
                # Emit to master
                sio.emit('stats_update', {
                    'cpu': cpu,
                    'ram': ram,
                    'gpu': gpu
                })
            except Exception as e:
                print(f"\n[TELEMETRY ERROR] Heartbeat failed: {e}")
        time.sleep(3.0)

# Thread: Prints a clean, lightweight terminal UI
def terminal_ui_renderer():
    hostname = socket.gethostname()
    while True:
        os.system('cls' if os.name == 'nt' else 'clear')
        print(f"========================================================")
        print(f"               ECLIPSEGRID WORKER AGENT                 ")
        print(f"========================================================")
        print(f" Hostname      : {hostname}")
        if master_ip:
            local_ip = get_local_ip(master_ip)
            print(f" LAN IP Address: {local_ip}")
            print(f" Master Server : {master_ip}:{master_port}")
            print(f" Status        : {worker_status.upper()}")
            print(f" Active Job    : {current_job}")
            print(f" Connection    : {'CONNECTED' if sio.connected else 'RECONNECTING...'}")
        else:
            print(f" LAN IP Address: Fetching...")
            print(f" Master Server : DISCOVERING...")
            print(f" Connection    : DISCONNECTED")
        print(f"--------------------------------------------------------")
        
        # Telemetry preview
        try:
            cpu = psutil.cpu_percent(interval=None)
            ram = psutil.virtual_memory().percent
            print(f" CPU Usage     : {cpu}%")
            print(f" RAM Usage     : {ram}%")
            try:
                gpu = get_gpu_usage()
                print(f" GPU Load      : {gpu}%")
            except Exception:
                print(f" GPU Load      : N/A")
        except Exception:
            pass
            
        print(f"========================================================")
        print(f" Press Ctrl+C to terminate the worker agent.")
        time.sleep(3.0)

# Target stdout reader thread to capture stream without blocking timeout
def process_stdout_reader(p, job_id):
    try:
        # Read stdout line by line as it is printed (flushed) by script
        for line in iter(p.stdout.readline, ''):
            if not line:
                break
            # Stream line instantly to master coordinator
            sio.emit('job_log', {
                'job_id': job_id,
                'text': line.rstrip(),
                'type': 'stdout'
            })
    except Exception as e:
        pass

# Thread: Performs sandboxed execution of job script
def execute_job_sandbox(job_id, filename, content):
    global current_job, worker_status
    current_job = f"Job #{job_id} ({filename})"
    worker_status = "busy"
    
    temp_file = f"temp_job_{job_id}.py"
    
    # Save script content
    with open(temp_file, "w", encoding="utf-8") as f:
        f.write(content)
        
    sio.emit('job_log', {
        'job_id': job_id,
        'text': f"[WORKER] Spawned execution environment. Initializing subprocess...",
        'type': 'system'
    })
    
    # Run in subprocess with standard IO redirected
    try:
        startupinfo = None
        if os.name == 'nt':
            startupinfo = subprocess.STARTUPINFO()
            startupinfo.dwFlags |= subprocess.STARTF_USESHOWWINDOW
            
        p = subprocess.Popen(
            [sys.executable, temp_file],
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            bufsize=1,
            startupinfo=startupinfo
        )
        
        # Launch non-blocking stdout pipe reader thread
        reader_thread = threading.Thread(target=process_stdout_reader, args=(p, job_id), daemon=True)
        reader_thread.start()
        
        # Wait up to 20 minutes (1200 seconds) for completion
        p.wait(timeout=1200.0)
        
        # Read final exit code
        if p.returncode == 0:
            sio.emit('job_completed', {'job_id': job_id})
        else:
            sio.emit('job_failed', {
                'job_id': job_id,
                'error': f"Script crashed. Exit code: {p.returncode}"
            })
            
    except subprocess.TimeoutExpired:
        # Process took too long, terminate
        try:
            p.kill()
            p.wait()  # Reap process to prevent zombie states
        except Exception:
            pass
            
        sio.emit('job_log', {
            'job_id': job_id,
            'text': f"[SYSTEM WARNING] Execution exceeded 20-minute limit. Job terminated by watchdog.",
            'type': 'error'
        })
        sio.emit('job_failed', {
            'job_id': job_id,
            'error': "Job execution exceeded 20-minute limit (Timeout)"
        })
        
    except Exception as e:
        sio.emit('job_failed', {
            'job_id': job_id,
            'error': f"Failed to launch sandbox: {str(e)}"
        })
        
    finally:
        # Cleanup temp file
        try:
            if os.path.exists(temp_file):
                os.remove(temp_file)
        except Exception:
            pass
            
        current_job = "None"
        worker_status = "idle"

# SocketIO Events
@sio.on('connect')
def on_connect():
    hostname = socket.gethostname()
    local_ip = get_local_ip(master_ip)
    
    # Announce presence and self-register
    sio.emit('register_worker', {
        'hostname': hostname,
        'ip': local_ip
    })

@sio.on('disconnect')
def on_disconnect():
    pass

@sio.on('run_job')
def on_run_job(data):
    job_id = data.get('job_id')
    filename = data.get('filename')
    content = data.get('content')
    
    # Execute job on a separate thread to prevent blocking heartbeat emissions
    exec_thread = threading.Thread(
        target=execute_job_sandbox,
        args=(job_id, filename, content),
        daemon=True
    )
    exec_thread.start()

def main():
    global master_ip, master_port
    
    # Master node coordinates parsing
    if args.master:
        master_ip = args.master
        print(f"[CONFIG] Master node coordinates configured: {master_ip}:{master_port}")
    else:
        # LAN Broadcaster mode
        print("[CONFIG] Auto-discovery mode enabled. Searching for Master...")
        try:
            master_ip, master_port = discover_master()
        except KeyboardInterrupt:
            print("\nAuto-discovery aborted by user. Exiting.")
            sys.exit(0)

    # Establish socket connection to Master with robust retry loop
    master_url = f"http://{master_ip}:{master_port}"
    
    connected = False
    while not connected:
        try:
            print(f"[CONNECT] Attempting to connect to Master Coordinator at {master_url}...")
            sio.connect(master_url, wait_timeout=5)
            connected = True
        except Exception as e:
            print(f"[CONNECT ERROR] Connection failed: {e}")
            print("Coordinator might be offline. Worker will retry in 5 seconds...")
            time.sleep(5.0)

    # Launch stats heartbeat thread
    telemetry_thread = threading.Thread(target=telemetry_heartbeat_sender, daemon=True)
    telemetry_thread.start()

    # Launch Terminal UI renderer
    ui_thread = threading.Thread(target=terminal_ui_renderer, daemon=True)
    ui_thread.start()

    # Block main thread so background tasks process cleanly
    try:
        while True:
            time.sleep(1.0)
    except KeyboardInterrupt:
        print("\nWorker agent shutting down. Goodbye!")
        try:
            sio.disconnect()
        except Exception:
            pass
        sys.exit(0)

if __name__ == "__main__":
    main()
