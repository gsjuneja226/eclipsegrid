import os
import sys
import time
import sqlite3
import socket
import threading
from flask import Flask, render_template, request, jsonify, send_from_directory
from flask_socketio import SocketIO

# Configuration
PORT = 5050
UDP_PORT = 5001
DB_PATH = "eclipsegrid.db"
JOBS_DIR = "jobs"
RESULTS_DIR = "results"
DEMO_DIR = "demo_jobs"

# Create essential directories
for d in [JOBS_DIR, RESULTS_DIR]:
    if not os.path.exists(d):
        os.makedirs(d)

# Setup Flask & SocketIO
app = Flask(__name__, template_folder='templates', static_folder='static')
app.config['SECRET_KEY'] = 'eclipsegrid_secret_key_9918'
# Using threading mode for clean, native subprocess and database support on Windows
socketio = SocketIO(app, async_mode='threading', cors_allowed_origins="*")

# In-memory mapping of active websocket sid -> worker info
# used for quick cleanup on socket disconnection
connected_workers = {}

def get_db():
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    return conn

def init_db():
    conn = get_db()
    cursor = conn.cursor()
    # Workers table
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS workers (
            id TEXT PRIMARY KEY,
            hostname TEXT NOT NULL,
            ip TEXT NOT NULL,
            cpu_usage REAL NOT NULL DEFAULT 0.0,
            ram_usage REAL NOT NULL DEFAULT 0.0,
            gpu_usage REAL,
            status TEXT NOT NULL DEFAULT 'offline',
            last_seen REAL NOT NULL,
            last_assigned_at REAL NOT NULL DEFAULT 0.0
        )
    """)
    # Jobs table
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS jobs (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            filename TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'pending',
            worker_id TEXT,
            submitted_at REAL NOT NULL,
            started_at REAL,
            completed_at REAL,
            error TEXT
        )
    """)
    conn.commit()
    conn.close()

# Helper: broadcast cluster state to Web UI clients
def broadcast_cluster_update():
    conn = get_db()
    cursor = conn.cursor()
    cursor.execute("SELECT * FROM workers ORDER BY hostname ASC")
    rows = cursor.fetchall()
    conn.close()

    now = time.time()
    workers = []
    for r in rows:
        is_online = (now - r['last_seen']) <= 10.0 and r['status'] != 'offline'
        workers.append({
            'id': r['id'],
            'hostname': r['hostname'],
            'ip': r['ip'],
            'cpu_usage': r['cpu_usage'],
            'ram_usage': r['ram_usage'],
            'gpu_usage': r['gpu_usage'],
            'status': r['status'] if is_online else 'offline',
            'is_online': is_online
        })
    socketio.emit('cluster_update', workers)

# Helper: broadcast recent job queue to Web UI clients
def broadcast_queue_update():
    conn = get_db()
    cursor = conn.cursor()
    # Fetch latest 40 jobs
    cursor.execute("""
        SELECT j.id, j.filename, j.status, j.worker_id, j.error,
               w.hostname AS worker_hostname, w.ip AS worker_ip
        FROM jobs j
        LEFT JOIN workers w ON j.worker_id = w.id
        ORDER BY j.id DESC LIMIT 40
    """)
    rows = cursor.fetchall()
    conn.close()

    jobs = []
    for r in rows:
        jobs.append({
            'id': r['id'],
            'filename': r['filename'],
            'status': r['status'],
            'worker_hostname': r['worker_hostname'],
            'worker_ip': r['worker_ip'],
            'error': r['error']
        })
    socketio.emit('queue_update', jobs)

# Load-Aware Round-Robin Scheduling Engine
def schedule_jobs():
    conn = get_db()
    cursor = conn.cursor()
    
    # 1. Fetch pending jobs
    cursor.execute("SELECT * FROM jobs WHERE status = 'pending' ORDER BY id ASC")
    pending_jobs = cursor.fetchall()
    if not pending_jobs:
        conn.close()
        return

    # 2. Query eligible worker nodes
    # Must be online (last seen within 10s), status 'idle', and CPU load < 80%
    # Sort by last_assigned_at (Round-Robin) and CPU (load-aware)
    threshold = time.time() - 10.0
    cursor.execute("""
        SELECT * FROM workers 
        WHERE status = 'idle' AND cpu_usage < 80.0 AND last_seen > ?
        ORDER BY last_assigned_at ASC, cpu_usage ASC
    """, (threshold,))
    eligible_workers = cursor.fetchall()
    
    if not eligible_workers:
        conn.close()
        return
        
    assigned_any = False
    for job in pending_jobs:
        if not eligible_workers:
            break
            
        # Select best worker node (Round-Robin order)
        worker = eligible_workers.pop(0)
        
        job_id = job['id']
        worker_id = worker['id']
        worker_hostname = worker['hostname']
        worker_ip = worker['ip']
        
        now = time.time()
        # Mark Job as running and assign to worker
        cursor.execute("UPDATE jobs SET status = 'running', worker_id = ?, started_at = ? WHERE id = ?", (worker_id, now, job_id))
        # Mark Worker as busy and update its assignment timestamp
        cursor.execute("UPDATE workers SET status = 'busy', last_assigned_at = ? WHERE id = ?", (now, worker_id))
        conn.commit()
        assigned_any = True
        
        # Prepare the job result text output file
        log_file_path = os.path.join(RESULTS_DIR, f"job_{job_id}_output.txt")
        with open(log_file_path, "w", encoding="utf-8") as f:
            f.write(f"=== Job #{job_id} ({job['filename']}) Execution Log ===\n")
            f.write(f"Assigned Worker: {worker_hostname} ({worker_ip})\n")
            f.write(f"Dispatched At: {time.strftime('%Y-%m-%d %H:%M:%S', time.localtime(now))}\n")
            f.write("------------------------------------------------------------\n\n")

        # Read job script code
        script_path = os.path.join(JOBS_DIR, f"job_{job_id}.py")
        with open(script_path, "r", encoding="utf-8") as sf:
            script_content = sf.read()

        # Command worker over socket to run the script
        socketio.emit('run_job', {
            'job_id': job_id,
            'filename': job['filename'],
            'content': script_content
        }, to=worker_id)
        
        # Log event system-wide
        socketio.emit('job_log', {
            'job_id': job_id,
            'text': f"Job enqueued and successfully dispatched to {worker_hostname}.",
            'type': 'system'
        })
        
    if assigned_any:
        # Broadcast state updates
        broadcast_queue_update()
        broadcast_cluster_update()
        
    conn.close()

# Background thread: Broadcast presence on LAN via UDP
def udp_broadcaster():
    print(f"[DISCOVERY] Launching UDP identity broadcaster on port {UDP_PORT}...")
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    s.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
    
    # Broadcast signature
    broadcast_msg = f"ECLIPSEGRID_MASTER:{PORT}".encode('utf-8')
    
    while True:
        try:
            # Broadcast to LAN standard broadcast address
            s.sendto(broadcast_msg, ("255.255.255.255", UDP_PORT))
        except Exception as e:
            # Ignore network transient issues
            pass
        time.sleep(2.0)

# Background watchdog: clean up workers that stopped heartbeating
def watchdog_cleaner():
    while True:
        time.sleep(4.0)
        try:
            conn = get_db()
            cursor = conn.cursor()
            now = time.time()
            
            # Select workers that have expired heartbeats but are marked active
            threshold = now - 10.0
            cursor.execute("SELECT * FROM workers WHERE status != 'offline' AND last_seen < ?", (threshold,))
            dead_workers = cursor.fetchall()
            
            if dead_workers:
                for dw in dead_workers:
                    worker_id = dw['id']
                    print(f"[WATCHDOG] Worker {dw['hostname']} ({dw['ip']}) timed out. Cleaning up...")
                    
                    # 1. Update worker status to offline
                    cursor.execute("UPDATE workers SET status = 'offline' WHERE id = ?", (worker_id,))
                    
                    # 2. Find jobs currently running on this worker and fail them
                    cursor.execute("SELECT id, filename FROM jobs WHERE worker_id = ? AND status = 'running'", (worker_id,))
                    interrupted_jobs = cursor.fetchall()
                    
                    for ij in interrupted_jobs:
                        job_id = ij['id']
                        cursor.execute("UPDATE jobs SET status = 'failed', error = 'Worker node disconnected unexpectedly', completed_at = ? WHERE id = ?", (now, job_id))
                        
                        # Write failure message to output file
                        log_file_path = os.path.join(RESULTS_DIR, f"job_{job_id}_output.txt")
                        if os.path.exists(log_file_path):
                            with open(log_file_path, "a", encoding="utf-8") as lf:
                                lf.write("\n[SYSTEM ERROR] Worker node disconnected or went offline during execution.\n")
                                lf.write("Job aborted.\n")
                        
                        socketio.emit('job_log', {
                            'job_id': job_id,
                            'text': "Worker node went offline. Job aborted.",
                            'type': 'error'
                        })
                        socketio.emit('job_failed', {
                            'job_id': job_id,
                            'filename': ij['filename'],
                            'worker_hostname': dw['hostname'],
                            'error': 'Worker node disconnected'
                        })
                
                conn.commit()
                broadcast_cluster_update()
                broadcast_queue_update()
                
            conn.close()
        except Exception as e:
            print(f"[WATCHDOG ERROR] {e}")

# HTTP REST Routes
@app.route('/')
def index():
    return render_template('dashboard.html')

@app.route('/results/<int:job_id>')
def download_result(job_id):
    # Fetch result file
    filename = f"job_{job_id}_output.txt"
    return send_from_directory(RESULTS_DIR, filename, as_attachment=True)

# Submit Job Endpoint
@app.route('/api/jobs/submit', methods=['POST'])
def submit_job():
    demo_select = request.form.get('demo_select')
    file_uploaded = request.files.get('job_file')
    
    script_content = ""
    filename = ""
    
    if demo_select:
        # Predefined demo script path
        demo_path = os.path.join(DEMO_DIR, demo_select)
        if not os.path.exists(demo_path):
            return jsonify({'success': False, 'message': 'Demo script file not found'}), 400
        with open(demo_path, 'r', encoding='utf-8') as f:
            script_content = f.read()
        filename = demo_select
    elif file_uploaded:
        if not file_uploaded.filename.endswith('.py'):
            return jsonify({'success': False, 'message': 'Only Python (.py) scripts are supported'}), 400
        script_content = file_uploaded.read().decode('utf-8')
        filename = file_uploaded.filename
    else:
        return jsonify({'success': False, 'message': 'No job content supplied'}), 400

    try:
        conn = get_db()
        cursor = conn.cursor()
        now = time.time()
        
        # 1. Insert pending job to database
        cursor.execute("INSERT INTO jobs (filename, status, submitted_at) VALUES (?, 'pending', ?)", (filename, now))
        job_id = cursor.lastrowid
        conn.commit()
        
        # 2. Save script file locally for archiving/debugging
        script_save_path = os.path.join(JOBS_DIR, f"job_{job_id}.py")
        with open(script_save_path, 'w', encoding='utf-8') as f:
            f.write(script_content)
            
        conn.close()
        
        # Broadcast queue state update to UI
        broadcast_queue_update()
        
        # Stream dispatch announcement
        socketio.emit('job_log', {
            'job_id': job_id,
            'text': f"Job enqueued. Searching for idle worker node...",
            'type': 'system'
        })
        
        # Trigger scheduling check on separate thread to keep API responsive
        socketio.start_background_task(schedule_jobs)
        
        return jsonify({'success': True, 'job_id': job_id, 'filename': filename})
    except Exception as e:
        return jsonify({'success': False, 'message': str(e)}), 500

# SocketIO Event Handlers
@socketio.on('register_worker')
def register_worker(data):
    sid = request.sid
    hostname = data.get('hostname', 'Unknown')
    ip = data.get('ip', 'Unknown')
    
    print(f"[GRID CONNECT] Worker '{hostname}' connected from {ip} (Session ID: {sid})")
    
    # Save connection tracking mapping
    connected_workers[sid] = {'hostname': hostname, 'ip': ip}
    
    # Insert or update worker state in database
    conn = get_db()
    cursor = conn.cursor()
    now = time.time()
    cursor.execute("""
        INSERT INTO workers (id, hostname, ip, cpu_usage, ram_usage, gpu_usage, status, last_seen, last_assigned_at)
        VALUES (?, ?, ?, 0.0, 0.0, 0.0, 'idle', ?, 0.0)
        ON CONFLICT(id) DO UPDATE SET
            hostname = excluded.hostname,
            ip = excluded.ip,
            status = 'idle',
            last_seen = excluded.last_seen
    """, (sid, hostname, ip, now))
    conn.commit()
    conn.close()
    
    # Broadcast to update dashboard
    broadcast_cluster_update()
    
    # Trigger scheduling immediately to see if we can dispatch any pending jobs to the new worker
    socketio.start_background_task(schedule_jobs)

@socketio.on('stats_update')
def stats_update(data):
    sid = request.sid
    cpu = data.get('cpu', 0.0)
    ram = data.get('ram', 0.0)
    gpu = data.get('gpu', 0.0)
    
    conn = get_db()
    cursor = conn.cursor()
    now = time.time()
    
    # Update telemetry fields
    cursor.execute("""
        UPDATE workers 
        SET cpu_usage = ?, ram_usage = ?, gpu_usage = ?, last_seen = ?
        WHERE id = ? AND status != 'offline'
    """, (cpu, ram, gpu, now, sid))
    conn.commit()
    conn.close()
    
    # Broadcast stats update
    broadcast_cluster_update()
    
    # Run scheduling loop to see if we can dispatch tasks
    schedule_jobs()

@socketio.on('job_log')
def handle_job_log(data):
    # data: { job_id, text, type }
    job_id = data.get('job_id')
    text = data.get('text', '')
    log_type = data.get('type', 'stdout')
    
    # Save line to results log file in real time
    log_file_path = os.path.join(RESULTS_DIR, f"job_{job_id}_output.txt")
    try:
        with open(log_file_path, "a", encoding="utf-8") as lf:
            lf.write(text + "\n")
    except Exception as e:
        print(f"[FILE LOG ERROR] {e}")
        
    # Broadcast log event to dashboard clients
    socketio.emit('job_log', data)

@socketio.on('job_completed')
def handle_job_completed(data):
    # data: { job_id, output }
    job_id = data.get('job_id')
    sid = request.sid
    
    conn = get_db()
    cursor = conn.cursor()
    now = time.time()
    
    # Get job and worker info
    cursor.execute("SELECT filename FROM jobs WHERE id = ?", (job_id,))
    job_row = cursor.fetchone()
    filename = job_row['filename'] if job_row else "Job"
    
    cursor.execute("SELECT hostname FROM workers WHERE id = ?", (sid,))
    worker_row = cursor.fetchone()
    worker_hostname = worker_row['hostname'] if worker_row else "Worker"
    
    # Update Job to done
    cursor.execute("UPDATE jobs SET status = 'done', completed_at = ? WHERE id = ?", (now, job_id))
    # Reset Worker status to idle
    cursor.execute("UPDATE workers SET status = 'idle' WHERE id = ?", (sid,))
    conn.commit()
    conn.close()
    
    # Finalize log file
    log_file_path = os.path.join(RESULTS_DIR, f"job_{job_id}_output.txt")
    try:
        with open(log_file_path, "a", encoding="utf-8") as lf:
            lf.write("\n------------------------------------------------------------\n")
            lf.write(f"Job successfully finished at: {time.strftime('%Y-%m-%d %H:%M:%S', time.localtime(now))}\n")
            lf.write("Status: DONE\n")
    except Exception as e:
        pass
        
    # Broadcast results
    broadcast_queue_update()
    broadcast_cluster_update()
    
    socketio.emit('job_completed', {
        'job_id': job_id,
        'filename': filename,
        'worker_hostname': worker_hostname
    })
    
    # Trigger scheduling for any other pending items
    socketio.start_background_task(schedule_jobs)

@socketio.on('job_failed')
def handle_job_failed(data):
    # data: { job_id, error }
    job_id = data.get('job_id')
    err_msg = data.get('error', 'Execution error')
    sid = request.sid
    
    conn = get_db()
    cursor = conn.cursor()
    now = time.time()
    
    cursor.execute("SELECT filename FROM jobs WHERE id = ?", (job_id,))
    job_row = cursor.fetchone()
    filename = job_row['filename'] if job_row else "Job"
    
    cursor.execute("SELECT hostname FROM workers WHERE id = ?", (sid,))
    worker_row = cursor.fetchone()
    worker_hostname = worker_row['hostname'] if worker_row else "Worker"
    
    # Update Job to failed
    cursor.execute("UPDATE jobs SET status = 'failed', error = ?, completed_at = ? WHERE id = ?", (err_msg, now, job_id))
    # Reset Worker status to idle
    cursor.execute("UPDATE workers SET status = 'idle' WHERE id = ?", (sid,))
    conn.commit()
    conn.close()
    
    # Finalize log file with error
    log_file_path = os.path.join(RESULTS_DIR, f"job_{job_id}_output.txt")
    try:
        with open(log_file_path, "a", encoding="utf-8") as lf:
            lf.write("\n------------------------------------------------------------\n")
            lf.write(f"Job failed at: {time.strftime('%Y-%m-%d %H:%M:%S', time.localtime(now))}\n")
            lf.write(f"Error Message: {err_msg}\n")
            lf.write("Status: FAILED\n")
    except Exception as e:
        pass
        
    # Broadcast failure status
    broadcast_queue_update()
    broadcast_cluster_update()
    
    socketio.emit('job_failed', {
        'job_id': job_id,
        'filename': filename,
        'worker_hostname': worker_hostname,
        'error': err_msg
    })
    
    # Trigger scheduling for other pending items
    socketio.start_background_task(schedule_jobs)

@socketio.on('disconnect')
def handle_disconnect():
    sid = request.sid
    if sid in connected_workers:
        info = connected_workers[sid]
        print(f"[GRID DISCONNECT] Worker '{info['hostname']}' ({info['ip']}) socket disconnected.")
        
        conn = get_db()
        cursor = conn.cursor()
        now = time.time()
        
        # Mark worker offline
        cursor.execute("UPDATE workers SET status = 'offline' WHERE id = ?", (sid,))
        
        # Abort any job running on this socket session id
        cursor.execute("SELECT id, filename FROM jobs WHERE worker_id = ? AND status = 'running'", (sid,))
        running_jobs = cursor.fetchall()
        for rj in running_jobs:
            job_id = rj['id']
            cursor.execute("UPDATE jobs SET status = 'failed', error = 'Worker connection lost', completed_at = ? WHERE id = ?", (now, job_id))
            
            log_file_path = os.path.join(RESULTS_DIR, f"job_{job_id}_output.txt")
            if os.path.exists(log_file_path):
                with open(log_file_path, "a", encoding="utf-8") as lf:
                    lf.write("\n[SYSTEM ERROR] Worker connection dropped. Job aborted.\n")
            
            socketio.emit('job_log', {
                'job_id': job_id,
                'text': "Worker connection lost. Job aborted.",
                'type': 'error'
            })
            socketio.emit('job_failed', {
                'job_id': job_id,
                'filename': rj['filename'],
                'worker_hostname': info['hostname'],
                'error': 'Connection dropped'
            })
            
        conn.commit()
        conn.close()
        
        # Remove tracking cache
        del connected_workers[sid]
        
        # Broadcast updates
        broadcast_cluster_update()
        broadcast_queue_update()

if __name__ == '__main__':
    # Initialize DB
    print("[SYSTEM] Initializing SQLite cluster state tracker database...")
    init_db()
    
    # Clear out-of-sync worker states on startup
    try:
        conn = get_db()
        cursor = conn.cursor()
        cursor.execute("UPDATE workers SET status = 'offline'")
        # Reset any stuck running jobs to failed
        cursor.execute("UPDATE jobs SET status = 'failed', error = 'Master server restarted' WHERE status = 'running'")
        conn.commit()
        conn.close()
    except Exception as e:
        print(f"[DB RESET ERROR] {e}")
        
    # Start UDP Discovery Broadcaster Thread
    udp_thread = threading.Thread(target=udp_broadcaster, daemon=True)
    udp_thread.start()
    
    # Start Watchdog Telemetry Cleaner Thread
    watchdog_thread = threading.Thread(target=watchdog_cleaner, daemon=True)
    watchdog_thread.start()
    
    print(f"\n========================================================")
    print(f"  ECLIPSEGRID MASTER NODE ACTIVE AT http://localhost:{PORT}")
    print(f"  UDP Broadcast beacon running on port {UDP_PORT}")
    print(f"========================================================\n")
    
    # Run the socketio Flask server on standard IPv4 interface
    # This allows both loopback (127.0.0.1) and LAN worker PC connections (e.g. 192.168.x.x)
    try:
        socketio.run(app, host='0.0.0.0', port=PORT, debug=False, allow_unsafe_werkzeug=True)
    except Exception as e:
        print(f"[SYSTEM ERROR] Server failed to start: {e}")
