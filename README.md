# EclipseGrid: Distributed Grid Computing System

EclipseGrid is a lightweight, zero-configuration distributed grid computing system designed for running parallelized execution environments across a LAN cluster. It features a central **Master Coordinator** with a real-time web dashboard and load-aware scheduler, and lightweight **Worker Agents** capable of automatic discovery, hardware monitoring, and sandboxed job execution.

---

## System Architecture

```mermaid
graph TD
    subgraph LAN Subnet
        Master[Master Coordinator: Port 5050] <-->|Socket.IO Telemetry & Jobs| Worker1[Worker Agent 1]
        Master <-->|Socket.IO Telemetry & Jobs| Worker2[Worker Agent 2]
        Master <-->|Socket.IO Telemetry & Jobs| Worker3[Worker Agent 3]
        
        Master -.->|UDP Identity Beacon: Port 5001| Worker1
        Master -.->|UDP Identity Beacon: Port 5001| Worker2
        Master -.->|UDP Identity Beacon: Port 5001| Worker3
    end

    User[Web Client] <-->|HTTP/WebSockets| Master Dashboard
```

1. **UDP Auto-Discovery**: The Master broadcasts its presence over the local network via UDP. Worker agents automatically discover and connect to the Master, eliminating the need to manually configure IP addresses.
2. **Telemetry Heartbeats**: Workers stream system resource metrics (CPU, RAM, GPU load) back to the Master every 3 seconds.
3. **Load-Aware Round-Robin Scheduler**: The Master schedules pending jobs by selecting idle workers with less than 80% CPU usage, using a round-robin format sorted by the last assigned timestamp.
4. **Sandboxed Subprocess Execution**: Workers receive python job scripts, run them in a separate process, and stream stdout/stderr lines in real time back to the Master.
5. **Robust Fault Tolerance**: The Master watchdog monitors heartbeats. If a worker goes offline unexpectedly, active jobs on that worker are marked as failed, and resources are cleaned up.

---

## Features

### 💻 Master Coordinator (`master.py`)
- **Centralized Database**: Uses SQLite (`eclipsegrid.db`) to log workers, queue jobs, track execution timestamps, and record failures.
- **Web Dashboard**: An interactive browser interface displaying connected workers, active queue statistics, and live streaming execution logs.
- **Background Threads**:
  - **UDP Identity Broadcaster**: Broadcasts server credentials.
  - **Watchdog Sweeper**: Automatically handles worker crash detection.

### ⚙️ Worker Agent (`worker.py`)
- **Zero-Config Discovery**: Automatically resolves the Master's IP over a shared subnet.
- **Terminal UI Dashboard**: Prints a clean CLI resource meter showing current load, connectivity, and active jobs.
- **Telemetry Gathering**: Integrates `psutil` and `nvidia-smi` query parsing to measure GPU, CPU, and RAM load dynamically.

---

## Folder Structure

```text
eclipsegrid/
│
├── master.py             # Main coordinator, Web Server, DB, & scheduler
├── worker.py             # Worker daemon script running on cluster machines
├── requirements.txt      # Python dependencies
├── .gitignore            # Excludes SQLite databases and temp execution files
│
├── templates/
│   └── dashboard.html    # Web UI Dashboard HTML structure
│
├── static/
│   ├── style.css         # Dashboard visual styling
│   └── socket.io.min.js  # Frontend WebSocket communication client
│
├── demo_jobs/            # Ready-to-run demo scripts
│   ├── demo_pi.py
│   ├── demo_matrix.py
│   ├── demo_ml.py
│   └── demo_heavy_ml.py
│
├── jobs/                 # Submissions stored as physical archives [Auto-generated]
└── results/              # Real-time stdout logs for each job [Auto-generated]
```

---

## Getting Started

### 1. Prerequisites
Install the required dependencies across all devices (Coordinator and Worker machines):
```bash
pip install -r requirements.txt
```

### 2. Launch the Master Node
Start the coordinator server. By default, it runs the dashboard web interface on port `5050`:
```bash
python master.py
```
Open a browser and navigate to `http://localhost:5050` to view the dashboard.

### 3. Launch Worker Nodes
You can start one or multiple worker agents on different terminal windows or separate computers on the same network:

- **Auto-Discovery Mode (Recommended)**:
  ```bash
  python worker.py
  ```
- **Manual Mode (Specify Master IP Address)**:
  If UDP broadcasting is blocked by local firewalls, specify the IP address manually:
  ```bash
  python worker.py --master <MASTER_IP_ADDRESS>
  ```

---

## Submitting Jobs
1. Open the dashboard at `http://localhost:5050`.
2. Under **Submit a New Computational Job**:
   - Choose one of the included demo tasks (e.g., Pi Calculation, ML Training, or Matrix Multiplication).
   - **OR** upload a custom `.py` script.
3. Click **Submit Computational Job**.
4. The load-aware scheduler will immediately dispatch the job to the optimal idle worker.
5. Inspect real-time execution outputs in the **Live Output Logs** terminal on the dashboard.
6. Once completed, click the **Download** button in the queue list to download the job log.
