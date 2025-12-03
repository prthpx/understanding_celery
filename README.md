# 🚀 Celery Task Queue - Visual Learning Environment

Learn Celery by **watching** it work in real-time. All tasks are intentionally slow (5-20 seconds) so you can see queue dynamics, worker behavior, and scaling effects with your own eyes!

## ⚡ Quick Start (2 Minutes)

```bash
# Clone and start
git clone <repository-url>
cd understanding_celery
docker compose up --build

# Open the dashboard
open http://localhost:5000
```

**What you'll see:**
- 🎨 Beautiful web dashboard at http://localhost:5000
- 🌸 Flower monitoring at http://localhost:5555  
- 🐰 RabbitMQ admin at http://localhost:15672 (admin/admin)

## 👀 Your First Experiment (30 Seconds)

1. Open dashboard: http://localhost:5000
2. Click **"📦 Create 20 Tasks"**
3. Watch the numbers change in real-time:
   ```
   Queue: 20 → 16 → 12 → 8 → 4 → 0  (drains as workers process)
   Active: 4 (stays at 4 - that's your concurrency)
   ```

4. Open terminal to see detailed logs:
   ```bash
   docker compose logs -f worker
   ```

**What just happened?** You saw 20 tasks flow through the queue, with 4 processing at a time. This would be invisible with fast tasks!

## 🏗️ Architecture

```
Flask App → RabbitMQ (queue) → Celery Workers → Redis (results)
```

- **RabbitMQ**: Reliable message broker (tasks wait here)
- **Redis**: Stores task results
- **Celery Workers**: Process tasks (default: 1 worker, concurrency=4)
- **Celery Beat**: Runs scheduled tasks
- **Flower**: Monitoring dashboard

## 📊 The Three Dashboards

### 1. Main Dashboard (Port 5000)
Real-time monitoring showing:
- **Queue Length** - Tasks waiting (watch this drain!)
- **Workers Online** - Active worker processes
- **Active Tasks** - Currently executing tasks
- **Reserved Tasks** - Assigned but not started

### 2. Flower (Port 5555)
Professional monitoring:
- Complete task history
- Success/failure rates
- Worker management
- Task execution times

### 3. RabbitMQ Admin (Port 15672)
Message broker internals:
- Queue depths
- Message rates
- Connection status

## 🎓 Six Learning Experiments

### Experiment 1: Queue Dynamics
```bash
# Watch tasks drain from the queue
Click "📦 Create 20 Tasks"
Watch: Queue: 20 → 16 → 12 → 8 → 4 → 0
Time: ~40 seconds (20 tasks × 6 sec ÷ 4 concurrency)
```

### Experiment 2: Worker Scaling
```bash
# See the power of horizontal scaling
docker compose up --scale worker=3

# Now create 20 tasks again
Time: ~13 seconds (3x faster!)
```

### Experiment 3: Retry Logic
```bash
# Watch automatic retries in action
Click "🔄 Failing Task"
Logs show:
[ATTEMPT 1] FAILED → wait 8 sec
[ATTEMPT 2] FAILED → wait 8 sec  
[ATTEMPT 3] SUCCESS!
```

### Experiment 4: Parallel Processing
```bash
# Multiple tasks run simultaneously
Click "🖼️ Process Images (Parallel)"
4 images process at the same time (group)
```

### Experiment 5: Sequential Pipeline
```bash
# Tasks run one after another
Click "⚙️ Run Data Pipeline (Chain)"
Fetch → Process → Save (14 seconds total)
```

### Experiment 6: Parallel + Aggregate
```bash
# Parallel execution then combine results
Click "🏆 Generate Leaderboard (Chord)"
Fetch 10 users in parallel → Calculate leaderboard
```

## 📝 Task Examples

### Simple Task
```python
send_welcome_email.delay('user@example.com')
```

### Parallel Processing (Group)
```python
images = ['img1.jpg', 'img2.jpg', 'img3.jpg']
group(process_image.s(img, '800x600') for img in images).apply_async()
```

### Sequential Pipeline (Chain)
```python
chain(
    fetch_data.s('http://api.example.com'),
    process_data.s(),
    save_to_database.s()
).apply_async()
```

### Parallel + Aggregate (Chord)
```python
chord(
    fetch_user_data.s(user_id) for user_id in range(1, 11)
)(calculate_leaderboard.s()).apply_async()
```

### With Retries
```python
@celery.task(bind=True, max_retries=3, default_retry_delay=10)
def send_email(self, to_email, subject, body):
    try:
        # Send email
        pass
    except Exception as exc:
        raise self.retry(exc=exc)
```

## 🔌 API Endpoints

```bash
# Check system status
curl http://localhost:5000/api/status

# Create a task
curl -X POST http://localhost:5000/api/signup \
  -H "Content-Type: application/json" \
  -d '{"email": "user@example.com"}'

# Check task status
curl http://localhost:5000/api/task/<task_id>

# Create 20 tasks at once
curl -X POST http://localhost:5000/api/bulk-tasks \
  -H "Content-Type: application/json" \
  -d '{"count": 20}'
```

## 📈 Scaling Workers

```bash
# Scale to 3 workers
docker compose up --scale worker=3 -d

# Scale to 5 workers
docker compose up --scale worker=5 -d

# Check current workers
docker compose ps
```

**Result:** More workers = faster processing!
- 1 worker: 20 tasks = 40 seconds
- 3 workers: 20 tasks = 13 seconds (3x faster)
- 5 workers: 20 tasks = 8 seconds (5x faster)

## 🎯 What to Monitor in Production

### Health Indicators

✅ **Healthy:**
```
Queue Length: 0-10
Workers Online: Expected count
Active Tasks: Varying (workers busy but not maxed)
```

⚠️ **Warning:**
```
Queue Length: 50+ and growing
Active Tasks: Always at maximum
```

🚨 **Critical:**
```
Queue Length: Hundreds or thousands
Workers Online: 0 or less than expected
```

### Key Metrics
1. **Queue Length** - First sign of problems if growing
2. **Active Tasks** - Shows worker utilization
3. **Workers Online** - Ensure expected count
4. **Task Failure Rate** - Should be < 5%

## 🐛 Troubleshooting

### Quick Fixes

```bash
# Reset everything
docker compose down -v
docker compose up --build

# Check service status
docker compose ps

# View logs
docker compose logs -f worker
docker compose logs -f rabbitmq
docker compose logs -f redis

# Restart worker
docker compose restart worker
```

### Common Issues

**Queue not draining?**
- Check if workers are running: `docker compose ps`
- Check worker logs: `docker compose logs worker`
- Scale up workers: `docker compose up --scale worker=3`

**No workers online?**
- Restart worker: `docker compose restart worker`
- Check RabbitMQ connection: `docker compose logs rabbitmq`

**Tasks failing?**
- Check worker logs for errors
- Verify RabbitMQ and Redis are healthy
- Check task code for bugs

## 🔧 Configuration

### Adjust Concurrency
Edit `docker-compose.yml`:
```yaml
worker:
  command: celery -A tasks worker --concurrency=8  # Default is 4
```

### For I/O-Bound Tasks
Use gevent for high concurrency:
```yaml
worker:
  command: celery -A tasks worker --pool=gevent --concurrency=100
```

### Task Configuration
Edit `tasks.py`:
```python
celery.conf.update(
    task_acks_late=True,              # Requeue if worker crashes
    worker_prefetch_multiplier=1,     # Fair distribution
    task_time_limit=30 * 60,          # 30 min timeout
    result_expires=3600,              # Results expire after 1 hour
)
```

## 💡 Why Tasks Are Slow (For Learning)

**In this demo:** Tasks take 5-20 seconds  
**In production:** Tasks should be < 1 second

**Why slow?** So you can SEE:
- Queue length changing: 20 → 16 → 12 → 8 → 4 → 0
- Workers picking up tasks in batches
- Retry delays (8 seconds between attempts)
- Scaling effects (1 vs 3 workers)

**For production:** Remove the `time.sleep()` calls in `tasks.py` and optimize your code!

## 📁 Project Structure

```
understanding_celery/
├── app.py                  # Flask web application
├── tasks.py                # Celery tasks
├── docker-compose.yml      # All services
├── Dockerfile             # App container
├── requirements.txt       # Dependencies
└── README.md             # This file
```

## 🎓 For Learning vs Production

### In This Demo
- ✅ Tasks are slow (5-20 sec) for visibility
- ✅ Single worker, concurrency=4
- ✅ Development mode with debug=True
- ✅ Simple configuration

### For Production
- ⚡ Optimize tasks to be fast (< 1 sec)
- 🚀 Multiple workers across servers
- 🔒 Turn off debug mode
- 📊 Add monitoring/alerting (Prometheus, Datadog)
- 💾 Use persistent Redis (not just in-memory)
- 🔐 Secure RabbitMQ with proper credentials
- ⏱️ Set proper timeouts and limits
- 🔄 Configure retry policies per task type

## 🚀 Next Steps

1. **Understand the basics** - Run the 6 experiments above
2. **Read the code** - Check `tasks.py` to see how tasks are defined
3. **Experiment** - Modify tasks, add new ones, break things!
4. **Scale** - Try with 3, 5, or 10 workers
5. **Monitor** - Use Flower and RabbitMQ admin interfaces
6. **Optimize** - Remove delays and make tasks production-ready



