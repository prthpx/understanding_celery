from flask import Flask, jsonify, request, render_template_string
from celery import group, chain, chord
from tasks import (
    celery,
    send_welcome_email,
    send_email,
    process_image,
    resize_image,
    fetch_data,
    process_data,
    save_to_database,
    aggregate_results,
    fetch_user_data,
    calculate_leaderboard,
    long_running_task,
    cpu_intensive_task,
    failing_task,
    task_with_timeout,
    create_data_pipeline,
    process_images_batch,
    create_leaderboard_workflow
)
import time
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

app = Flask(__name__)

# ============= MONITORING HELPER FUNCTIONS =============

def get_queue_length(queue_name='celery'):
    """Get the number of tasks in a specific queue"""
    try:
        with celery.connection_or_acquire() as conn:
            return conn.default_channel.queue_declare(
                queue=queue_name, passive=True
            ).message_count
    except Exception as e:
        logger.error(f"Error getting queue length: {e}")
        return 0


def get_worker_stats():
    """Get statistics about active workers"""
    try:
        inspector = celery.control.inspect()
        
        # Get various stats
        active = inspector.active()
        registered = inspector.registered()
        stats = inspector.stats()
        scheduled = inspector.scheduled()
        reserved = inspector.reserved()
        
        return {
            'active_tasks': active or {},
            'registered_tasks': registered or {},
            'stats': stats or {},
            'scheduled_tasks': scheduled or {},
            'reserved_tasks': reserved or {},
            'workers_online': len(active) if active else 0
        }
    except Exception as e:
        logger.error(f"Error getting worker stats: {e}")
        return {
            'error': str(e),
            'workers_online': 0
        }


# ============= WEB UI =============

HTML_TEMPLATE = """
<!DOCTYPE html>
<html>
<head>
    <title>Celery Task Dashboard | Production Monitoring</title>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <link href="https://fonts.googleapis.com/css2?family=Inter:wght@300;400;500;600;700&display=swap" rel="stylesheet">
    <style>
        * { 
            margin: 0; 
            padding: 0; 
            box-sizing: border-box; 
        }
        
        :root {
            --primary: #6366f1;
            --primary-dark: #4f46e5;
            --secondary: #8b5cf6;
            --success: #10b981;
            --warning: #f59e0b;
            --danger: #ef4444;
            --dark: #1e293b;
            --light: #f8fafc;
            --gray: #64748b;
            --border: #e2e8f0;
        }
        
        body {
            font-family: 'Inter', -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif;
            background: linear-gradient(135deg, #667eea 0%, #764ba2 100%);
            min-height: 100vh;
            padding: 20px;
            line-height: 1.6;
        }
        
        .container {
            max-width: 1400px;
            margin: 0 auto;
        }
        
        /* Header */
        .header {
            text-align: center;
            margin-bottom: 40px;
            animation: fadeInDown 0.6s ease-out;
        }
        
        h1 {
            color: white;
            font-size: 3em;
            font-weight: 700;
            margin-bottom: 10px;
            text-shadow: 2px 4px 8px rgba(0,0,0,0.2);
            letter-spacing: -0.5px;
        }
        
        .subtitle {
            color: rgba(255,255,255,0.9);
            font-size: 1.1em;
            font-weight: 400;
        }
        
        /* Animations */
        @keyframes fadeInDown {
            from {
                opacity: 0;
                transform: translateY(-30px);
            }
            to {
                opacity: 1;
                transform: translateY(0);
            }
        }
        
        @keyframes fadeInUp {
            from {
                opacity: 0;
                transform: translateY(30px);
            }
            to {
                opacity: 1;
                transform: translateY(0);
            }
        }
        
        @keyframes pulse {
            0%, 100% {
                transform: scale(1);
            }
            50% {
                transform: scale(1.05);
            }
        }
        
        @keyframes spin {
            from {
                transform: rotate(0deg);
            }
            to {
                transform: rotate(360deg);
            }
        }
        /* Info Banner */
        .info-banner {
            background: white;
            padding: 25px 30px;
            border-radius: 16px;
            margin-bottom: 30px;
            box-shadow: 0 20px 60px rgba(0,0,0,0.15);
            border-left: 5px solid var(--primary);
            animation: fadeInUp 0.6s ease-out 0.2s backwards;
        }
        
        .info-banner h3 {
            color: var(--primary);
            margin-bottom: 15px;
            font-size: 1.3em;
            font-weight: 600;
            display: flex;
            align-items: center;
            gap: 10px;
        }
        
        .info-banner p {
            color: var(--gray);
            margin: 8px 0;
            font-size: 0.95em;
            line-height: 1.6;
        }
        
        .info-banner strong {
            color: var(--dark);
            font-weight: 600;
        }
        
        .info-banner a {
            color: var(--primary);
            text-decoration: none;
            font-weight: 600;
            transition: all 0.3s ease;
            border-bottom: 2px solid transparent;
        }
        
        .info-banner a:hover {
            border-bottom-color: var(--primary);
        }
        
        /* Dashboard Grid */
        .dashboard {
            display: grid;
            grid-template-columns: repeat(auto-fit, minmax(320px, 1fr));
            gap: 24px;
            margin-bottom: 40px;
            animation: fadeInUp 0.6s ease-out 0.3s backwards;
        }
        
        .card {
            background: white;
            border-radius: 20px;
            padding: 30px;
            box-shadow: 0 20px 60px rgba(0,0,0,0.15);
            transition: all 0.4s cubic-bezier(0.4, 0, 0.2, 1);
            position: relative;
            overflow: hidden;
        }
        
        .card::before {
            content: '';
            position: absolute;
            top: 0;
            left: 0;
            right: 0;
            height: 4px;
            background: linear-gradient(90deg, var(--primary), var(--secondary));
            transform: scaleX(0);
            transition: transform 0.4s ease;
        }
        
        .card:hover {
            transform: translateY(-8px);
            box-shadow: 0 30px 80px rgba(0,0,0,0.2);
        }
        
        .card:hover::before {
            transform: scaleX(1);
        }
        
        .card h2 {
            color: var(--dark);
            margin-bottom: 20px;
            font-size: 1.2em;
            font-weight: 600;
            display: flex;
            align-items: center;
            gap: 10px;
            padding-bottom: 15px;
            border-bottom: 2px solid var(--border);
        }
        
        .stat {
            display: flex;
            justify-content: space-between;
            align-items: center;
            padding: 16px 0;
            border-bottom: 1px solid var(--border);
            transition: all 0.3s ease;
        }
        
        .stat:last-child {
            border-bottom: none;
        }
        
        .stat:hover {
            padding-left: 10px;
            background: var(--light);
            margin: 0 -10px;
            padding-right: 10px;
            border-radius: 8px;
        }
        
        .stat-label {
            color: var(--gray);
            font-weight: 500;
            font-size: 0.95em;
        }
        
        .stat-value {
            color: var(--dark);
            font-weight: 700;
            font-size: 1.5em;
            min-width: 60px;
            text-align: right;
        }
        
        .stat-value.loading {
            animation: pulse 1.5s ease-in-out infinite;
            color: var(--gray);
        }
        /* Actions Grid */
        .actions {
            display: grid;
            grid-template-columns: repeat(auto-fit, minmax(280px, 1fr));
            gap: 20px;
            margin-bottom: 40px;
            animation: fadeInUp 0.6s ease-out 0.4s backwards;
        }
        
        button {
            background: linear-gradient(135deg, var(--primary) 0%, var(--primary-dark) 100%);
            color: white;
            border: none;
            padding: 18px 30px;
            border-radius: 12px;
            font-size: 1em;
            font-weight: 600;
            cursor: pointer;
            transition: all 0.3s cubic-bezier(0.4, 0, 0.2, 1);
            box-shadow: 0 10px 30px rgba(99, 102, 241, 0.3);
            position: relative;
            overflow: hidden;
            font-family: inherit;
        }
        
        button::before {
            content: '';
            position: absolute;
            top: 50%;
            left: 50%;
            width: 0;
            height: 0;
            border-radius: 50%;
            background: rgba(255,255,255,0.2);
            transform: translate(-50%, -50%);
            transition: width 0.6s, height 0.6s;
        }
        
        button:hover::before {
            width: 300px;
            height: 300px;
        }
        
        button:hover {
            transform: translateY(-4px);
            box-shadow: 0 20px 50px rgba(99, 102, 241, 0.4);
        }
        
        button:active {
            transform: translateY(-2px);
            box-shadow: 0 10px 30px rgba(99, 102, 241, 0.3);
        }
        
        button span {
            position: relative;
            z-index: 1;
        }
        /* Response Area */
        .response {
            background: white;
            border-radius: 16px;
            padding: 30px;
            margin-top: 30px;
            box-shadow: 0 20px 60px rgba(0,0,0,0.15);
            display: none;
            animation: fadeInUp 0.4s ease-out;
        }
        
        .response.show {
            display: block;
        }
        
        .response h2 {
            color: var(--dark);
            margin-bottom: 20px;
            font-size: 1.3em;
            font-weight: 600;
        }
        
        pre {
            background: var(--light);
            padding: 20px;
            border-radius: 12px;
            overflow-x: auto;
            white-space: pre-wrap;
            word-wrap: break-word;
            font-family: 'Consolas', 'Monaco', 'Courier New', monospace;
            font-size: 0.9em;
            line-height: 1.6;
            border: 1px solid var(--border);
        }
        
        /* Status Colors */
        .success { 
            color: var(--success); 
            font-weight: 600; 
        }
        
        .error { 
            color: var(--danger); 
            font-weight: 600; 
        }
        
        /* Refresh Button */
        .refresh-btn {
            position: fixed;
            bottom: 30px;
            right: 30px;
            width: 65px;
            height: 65px;
            border-radius: 50%;
            font-size: 28px;
            padding: 0;
            z-index: 1000;
            box-shadow: 0 10px 40px rgba(99, 102, 241, 0.4);
            display: flex;
            align-items: center;
            justify-content: center;
        }
        
        .refresh-btn:hover {
            animation: spin 0.6s ease-in-out;
        }
        
        /* Experiments Section */
        .experiments {
            background: rgba(255,255,255,0.97);
            padding: 30px;
            border-radius: 16px;
            margin-top: 40px;
            box-shadow: 0 20px 60px rgba(0,0,0,0.15);
            animation: fadeInUp 0.6s ease-out 0.5s backwards;
        }
        
        .experiments h3 {
            color: var(--dark);
            margin-bottom: 20px;
            font-size: 1.4em;
            font-weight: 600;
            display: flex;
            align-items: center;
            gap: 10px;
        }
        
        .experiments-grid {
            display: grid;
            grid-template-columns: repeat(auto-fit, minmax(300px, 1fr));
            gap: 20px;
            margin-bottom: 25px;
        }
        
        .experiment-card {
            background: var(--light);
            padding: 25px;
            border-radius: 12px;
            border-left: 4px solid var(--primary);
            transition: all 0.3s ease;
        }
        
        .experiment-card:hover {
            transform: translateX(5px);
            box-shadow: 0 10px 30px rgba(0,0,0,0.1);
        }
        
        .experiment-card h4 {
            color: var(--dark);
            margin-bottom: 12px;
            font-size: 1.1em;
            font-weight: 600;
        }
        
        .experiment-card p {
            color: var(--gray);
            font-size: 0.95em;
            line-height: 1.6;
        }
        
        .experiment-card code {
            background: white;
            padding: 4px 8px;
            border-radius: 6px;
            font-size: 0.85em;
            border: 1px solid var(--border);
        }
        
        /* Links Section */
        .links {
            display: flex;
            gap: 20px;
            justify-content: center;
            margin-top: 30px;
            flex-wrap: wrap;
        }
        
        .link-card {
            background: white;
            padding: 18px 35px;
            border-radius: 12px;
            text-decoration: none;
            color: var(--primary);
            font-weight: 600;
            box-shadow: 0 10px 30px rgba(0,0,0,0.15);
            transition: all 0.3s cubic-bezier(0.4, 0, 0.2, 1);
            display: flex;
            align-items: center;
            gap: 8px;
        }
        
        .link-card:hover {
            transform: translateY(-4px);
            box-shadow: 0 20px 50px rgba(0,0,0,0.2);
            color: var(--primary-dark);
        }
        
        /* Responsive Design */
        @media (max-width: 768px) {
            h1 {
                font-size: 2em;
            }
            
            .dashboard {
                grid-template-columns: 1fr;
            }
            
            .actions {
                grid-template-columns: 1fr;
            }
            
            .links {
                flex-direction: column;
                align-items: stretch;
            }
            
            .experiments-grid {
                grid-template-columns: 1fr;
            }
        }
    </style>
</head>
<body>
    <div class="container">
        <!-- Header -->
        <div class="header">
            <h1>🚀 Celery Task Dashboard</h1>
            <p class="subtitle">Real-time Task Queue Monitoring & Control</p>
        </div>
        
        <!-- Info Banner -->
        <div class="info-banner">
            <h3>👀 What to Watch</h3>
            <p><strong>Queue Length:</strong> Tasks waiting to be processed (watch this number decrease as workers process them)</p>
            <p><strong>Active Tasks:</strong> Tasks currently executing (maximum = workers × concurrency)</p>
            <p><strong>Workers Online:</strong> Number of active worker processes connected to the queue</p>
            <p><strong>💡 Quick Start:</strong> Click "📦 Create 20 Tasks" and watch the Queue Length drain in real-time!</p>
            <p><strong>📖 Deep Dive:</strong> <a href="https://github.com/your-repo/VISUALIZATION_GUIDE.md" target="_blank">Read VISUALIZATION_GUIDE.md</a> for 6 hands-on experiments</p>
        </div>
        
        <!-- Dashboard Stats -->
        <div class="dashboard" id="dashboard">
            <div class="card">
                <h2>📊 Queue Status</h2>
                <div class="stat">
                    <span class="stat-label">Tasks in Queue</span>
                    <span class="stat-value loading" id="queue-length">...</span>
                </div>
                <div class="stat">
                    <span class="stat-label">Workers Online</span>
                    <span class="stat-value loading" id="workers-online">...</span>
                </div>
            </div>
            
            <div class="card">
                <h2>⚡ Active Tasks</h2>
                <div class="stat">
                    <span class="stat-label">Currently Running</span>
                    <span class="stat-value loading" id="active-tasks">...</span>
                </div>
                <div class="stat">
                    <span class="stat-label">Reserved Tasks</span>
                    <span class="stat-value loading" id="reserved-tasks">...</span>
                </div>
            </div>
            
            <div class="card">
                <h2>📈 System Health</h2>
                <div class="stat">
                    <span class="stat-label">System Status</span>
                    <span class="stat-value success">✅ Online</span>
                </div>
                <div class="stat">
                    <span class="stat-label">Last Updated</span>
                    <span class="stat-value" id="last-update" style="font-size: 0.9em;">Just now</span>
                </div>
            </div>
        </div>

        <!-- Action Buttons -->
        <div class="actions">
            <button onclick="sendEmail()"><span>📧 Send Welcome Email</span></button>
            <button onclick="processImages()"><span>🖼️ Process Images (Parallel)</span></button>
            <button onclick="dataPipeline()"><span>⚙️ Run Data Pipeline (Chain)</span></button>
            <button onclick="createLeaderboard()"><span>🏆 Generate Leaderboard (Chord)</span></button>
            <button onclick="longTask()"><span>⏳ Long Running Task</span></button>
            <button onclick="cpuTask()"><span>🔢 CPU Intensive Task</span></button>
            <button onclick="failingTask()"><span>🔄 Failing Task (Retry)</span></button>
            <button onclick="bulkTasks()"><span>📦 Create 20 Tasks</span></button>
        </div>

        <div class="response" id="response">
            <h2>Response</h2>
            <pre id="response-content"></pre>
        </div>

        <!-- Learning Experiments -->
        <div class="experiments">
            <h3>🎓 Learning Experiments</h3>
            <div class="experiments-grid">
                <div class="experiment-card">
                    <h4>Experiment 1: Queue Dynamics</h4>
                    <p>Click "📦 Create 20 Tasks" and watch the Queue Length decrease as workers process tasks. Open terminal logs with <code>docker compose logs -f worker</code> to see detailed execution!</p>
                </div>
                <div class="experiment-card">
                    <h4>Experiment 2: Retry Logic</h4>
                    <p>Click "🔄 Failing Task" and check logs. You'll see it fail 2 times with 8-second delays, then succeed on attempt 3. This demonstrates automatic retry mechanisms!</p>
                </div>
                <div class="experiment-card">
                    <h4>Experiment 3: Worker Scaling</h4>
                    <p>Run <code>docker compose up --scale worker=3</code> to add more workers, then create 20 tasks. Watch how parallel processing makes everything 3x faster!</p>
                </div>
            </div>
        </div>
        
        <div class="links">
            <a href="/api/status" class="link-card" target="_blank">📊 API Status</a>
            <a href="/api/workers" class="link-card" target="_blank">👷 Worker Stats</a>
            <a href="http://localhost:5555" class="link-card" target="_blank">🌸 Flower Dashboard</a>
            <a href="http://localhost:15672" class="link-card" target="_blank">🐰 RabbitMQ Admin</a>
        </div>

        <button class="refresh-btn" onclick="updateStats()"><span>🔄</span></button>
    </div>

    <script>
        async function updateStats() {
            try {
                const response = await fetch('/api/status');
                const data = await response.json();
                
                // Update values and remove loading class
                const queueLength = document.getElementById('queue-length');
                const workersOnline = document.getElementById('workers-online');
                const activeTasks = document.getElementById('active-tasks');
                const reservedTasks = document.getElementById('reserved-tasks');
                const lastUpdate = document.getElementById('last-update');
                
                queueLength.textContent = data.queue_length || 0;
                workersOnline.textContent = data.workers_online || 0;
                activeTasks.textContent = data.active_tasks_count || 0;
                reservedTasks.textContent = data.reserved_tasks_count || 0;
                lastUpdate.textContent = new Date().toLocaleTimeString();
                
                // Remove loading class
                [queueLength, workersOnline, activeTasks, reservedTasks].forEach(el => {
                    el.classList.remove('loading');
                });
                
                // Add color based on queue length
                if (data.queue_length > 50) {
                    queueLength.style.color = 'var(--danger)';
                } else if (data.queue_length > 20) {
                    queueLength.style.color = 'var(--warning)';
                } else {
                    queueLength.style.color = 'var(--success)';
                }
                
                // Color workers based on status
                if (data.workers_online === 0) {
                    workersOnline.style.color = 'var(--danger)';
                } else {
                    workersOnline.style.color = 'var(--success)';
                }
                
            } catch (error) {
                console.error('Error updating stats:', error);
            }
        }

        async function apiCall(endpoint, method = 'GET', body = null) {
            const responseDiv = document.getElementById('response');
            const responseContent = document.getElementById('response-content');
            
            try {
                const options = {
                    method: method,
                    headers: {'Content-Type': 'application/json'}
                };
                if (body) options.body = JSON.stringify(body);
                
                const response = await fetch(endpoint, options);
                const data = await response.json();
                
                responseContent.textContent = JSON.stringify(data, null, 2);
                responseDiv.classList.add('show');
                
                // Update stats after task creation
                setTimeout(updateStats, 500);
            } catch (error) {
                responseContent.textContent = 'Error: ' + error.message;
                responseDiv.classList.add('show');
            }
        }

        function sendEmail() {
            apiCall('/api/signup', 'POST', {email: 'user@example.com'});
        }

        function processImages() {
            apiCall('/api/process-images', 'POST', {
                images: ['img1.jpg', 'img2.jpg', 'img3.jpg', 'img4.jpg']
            });
        }

        function dataPipeline() {
            apiCall('/api/data-pipeline', 'POST');
        }

        function createLeaderboard() {
            apiCall('/api/leaderboard', 'POST');
        }

        function longTask() {
            apiCall('/api/long-task', 'POST', {duration: 15});
        }

        function cpuTask() {
            apiCall('/api/cpu-task', 'POST', {n: 25});
        }

        function failingTask() {
            apiCall('/api/failing-task', 'POST');
        }

        function bulkTasks() {
            apiCall('/api/bulk-tasks', 'POST', {count: 20});
        }

        // Update stats every 2 seconds
        setInterval(updateStats, 2000);
        
        // Initial load
        updateStats();
    </script>
</body>
</html>
"""


# ============= ROUTES =============

@app.route('/')
def index():
    """Main dashboard"""
    return render_template_string(HTML_TEMPLATE)


@app.route('/api/status')
def api_status():
    """Get current system status"""
    try:
        queue_length = get_queue_length('celery')
        worker_stats = get_worker_stats()
        
        # Count active and reserved tasks
        active_count = sum(len(tasks) for tasks in worker_stats['active_tasks'].values())
        reserved_count = sum(len(tasks) for tasks in worker_stats['reserved_tasks'].values())
        
        return jsonify({
            'status': 'running',
            'queue_length': queue_length,
            'workers_online': worker_stats['workers_online'],
            'active_tasks_count': active_count,
            'reserved_tasks_count': reserved_count,
            'timestamp': time.time()
        })
    except Exception as e:
        return jsonify({'error': str(e)}), 500


@app.route('/api/workers')
def api_workers():
    """Get detailed worker information"""
    try:
        worker_stats = get_worker_stats()
        return jsonify(worker_stats)
    except Exception as e:
        return jsonify({'error': str(e)}), 500


@app.route('/api/task/<task_id>')
def get_task_status(task_id):
    """Check task status"""
    try:
        task = celery.AsyncResult(task_id)
        
        response = {
            'task_id': task_id,
            'state': task.state,
            'ready': task.ready(),
            'successful': task.successful() if task.ready() else None,
            'failed': task.failed() if task.ready() else None,
        }
        
        if task.state == 'PROGRESS':
            response['info'] = task.info
        elif task.ready():
            response['result'] = task.result
        
        return jsonify(response)
    except Exception as e:
        return jsonify({'error': str(e)}), 500


# ============= TASK ENDPOINTS =============

@app.route('/api/signup', methods=['POST'])
def signup():
    """Handle user signup with background email"""
    try:
        data = request.get_json()
        email = data.get('email', 'user@example.com')
        
        task = send_welcome_email.delay(email)
        
        return jsonify({
            'message': 'Signup successful! Welcome email queued.',
            'email': email,
            'task_id': task.id,
            'status': 'queued'
        }), 201
    except Exception as e:
        return jsonify({'error': str(e)}), 500


@app.route('/api/process-images', methods=['POST'])
def process_images_endpoint():
    """Process multiple images in parallel"""
    try:
        data = request.get_json()
        image_paths = data.get('images', ['img1.jpg', 'img2.jpg', 'img3.jpg'])
        
        result = process_images_batch(image_paths, '800x600')
        
        return jsonify({
            'message': f'Processing {len(image_paths)} images in parallel',
            'task_id': result.id,
            'image_count': len(image_paths)
        })
    except Exception as e:
        return jsonify({'error': str(e)}), 500


@app.route('/api/data-pipeline', methods=['POST'])
def data_pipeline_endpoint():
    """Run data processing pipeline (chain)"""
    try:
        result = create_data_pipeline('http://api.example.com/data')
        
        return jsonify({
            'message': 'Data pipeline started (fetch → process → save)',
            'task_id': result.id,
            'workflow': 'chain'
        })
    except Exception as e:
        return jsonify({'error': str(e)}), 500


@app.route('/api/leaderboard', methods=['POST'])
def leaderboard_endpoint():
    """Generate leaderboard (chord - parallel + aggregation)"""
    try:
        user_ids = list(range(1, 11))  # 10 users
        result = create_leaderboard_workflow(user_ids)
        
        return jsonify({
            'message': 'Leaderboard generation started (parallel fetch + aggregate)',
            'task_id': result.id,
            'user_count': len(user_ids),
            'workflow': 'chord'
        })
    except Exception as e:
        return jsonify({'error': str(e)}), 500


@app.route('/api/long-task', methods=['POST'])
def long_task_endpoint():
    """Start a long-running task"""
    try:
        data = request.get_json()
        duration = data.get('duration', 10)
        
        task = long_running_task.delay(duration)
        
        return jsonify({
            'message': f'Long-running task started ({duration}s)',
            'task_id': task.id,
            'duration': duration
        })
    except Exception as e:
        return jsonify({'error': str(e)}), 500


@app.route('/api/cpu-task', methods=['POST'])
def cpu_task_endpoint():
    """Start CPU-intensive task"""
    try:
        data = request.get_json()
        n = 100000000000
        
        task = cpu_intensive_task.delay(n)
        
        return jsonify({
            'message': f'CPU-intensive task started (fibonacci {n})',
            'task_id': task.id,
            'n': n
        })
    except Exception as e:
        return jsonify({'error': str(e)}), 500


@app.route('/api/failing-task', methods=['POST'])
def failing_task_endpoint():
    """Start a task that will fail and retry"""
    try:
        task = failing_task.delay(fail_count=2)
        
        return jsonify({
            'message': 'Failing task started (will retry 2 times)',
            'task_id': task.id,
            'expected_retries': 2
        })
    except Exception as e:
        return jsonify({'error': str(e)}), 500


@app.route('/api/bulk-tasks', methods=['POST'])
def bulk_tasks_endpoint():
    """Create multiple tasks at once"""
    try:
        data = request.get_json()
        count = data.get('count', 10)
        
        task_ids = []
        for i in range(count):
            task = send_email.delay(
                f'user{i}@example.com',
                f'Test Email #{i}',
                f'This is bulk test email number {i}'
            )
            task_ids.append(task.id)
        
        return jsonify({
            'message': f'Created {count} tasks',
            'task_ids': task_ids,
            'count': count
        })
    except Exception as e:
        return jsonify({'error': str(e)}), 500


if __name__ == '__main__':
    app.run(host='0.0.0.0', port=5000, debug=True)

