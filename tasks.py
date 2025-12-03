from celery import Celery, chain, group, chord
from celery.schedules import crontab
from celery.exceptions import SoftTimeLimitExceeded
import os
import time
import logging
import random

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Initialize Celery
celery = Celery('tasks')
celery.conf.update(
    broker_url=os.getenv('CELERY_BROKER_URL', 'amqp://admin:admin@localhost:5672//'),
    result_backend=os.getenv('CELERY_RESULT_BACKEND', 'redis://localhost:6379/0'),
    task_serializer='json',
    result_serializer='json',
    accept_content=['json'],
    timezone='UTC',
    enable_utc=True,
    task_acks_late=True,
    worker_prefetch_multiplier=1,
    task_track_started=True,
    result_expires=3600,  # Results expire after 1 hour
    task_time_limit=30 * 60,  # 30 minutes hard limit
    task_soft_time_limit=25 * 60,  # 25 minutes soft limit
)


# ============= BASIC TASKS =============

@celery.task(name='tasks.send_welcome_email')
def send_welcome_email(user_email):
    """Simulate sending a welcome email - Takes 8 seconds to complete"""
    logger.info(f"📧 [STARTED] Preparing to send welcome email to {user_email}")
    logger.info(f"📧 [STEP 1/4] Validating email address: {user_email}")
    time.sleep(2)
    logger.info(f"📧 [STEP 2/4] Connecting to email server...")
    time.sleep(2)
    logger.info(f"📧 [STEP 3/4] Composing email template...")
    time.sleep(2)
    logger.info(f"📧 [STEP 4/4] Sending email...")
    time.sleep(5)
    logger.info(f"✅ [COMPLETED] Welcome email sent successfully to {user_email}")
    return {
        'status': 'success',
        'message': f'Welcome email sent to {user_email}',
        'timestamp': time.time()
    }


@celery.task(name='tasks.send_email', bind=True, max_retries=3, default_retry_delay=10)
def send_email(self, to_email, subject, body):
    """Send email with retry logic - Takes 6-8 seconds per attempt"""
    try:
        attempt = self.request.retries + 1
        logger.info(f"📧 [ATTEMPT {attempt}] Sending email to {to_email} - Subject: {subject}")
        
        # Simulate email sending process
        time.sleep(3)
        
        # Simulate random failures (30% chance to demonstrate retry logic)
        if random.random() < 0.3:
            logger.warning(f"⚠️  [ATTEMPT {attempt} FAILED] Email service temporarily unavailable for {to_email}")
            raise Exception("Email service temporarily unavailable")
        
        time.sleep(3)
        logger.info(f"✅ [SUCCESS after {attempt} attempt(s)] Email sent to {to_email}")
        
        return {
            'status': 'success',
            'to': to_email,
            'subject': subject,
            'retries': self.request.retries,
            'attempts': attempt
        }
    except Exception as exc:
        if self.request.retries < self.max_retries:
            logger.warning(f"🔄 [RETRY SCHEDULED] Will retry in 10 seconds... (Retry {self.request.retries + 1}/{self.max_retries})")
        else:
            logger.error(f"❌ [FINAL FAILURE] Max retries reached for {to_email}")
        raise self.retry(exc=exc, countdown=10)


# ============= IMAGE PROCESSING TASKS =============

@celery.task(name='tasks.process_image')
def process_image(image_path, size):
    """Process a single image - Takes 8-12 seconds"""
    logger.info(f"🖼️  [STARTED] Processing {image_path} to size {size}")
    logger.info(f"🖼️  [STEP 1/3] Loading image from disk...")
    time.sleep(random.uniform(3, 4))
    logger.info(f"🖼️  [STEP 2/3] Resizing and optimizing...")
    time.sleep(random.uniform(3, 4))
    logger.info(f"🖼️  [STEP 3/3] Saving processed image...")
    time.sleep(random.uniform(2, 4))
    logger.info(f"✅ [COMPLETED] Processed {image_path}")
    return {
        'image': image_path,
        'size': size,
        'status': 'processed',
        'processing_time': random.uniform(8, 12)
    }


@celery.task(name='tasks.resize_image')
def resize_image(image_path, width, height):
    """Resize a single image"""
    logger.info(f"📐 Resizing {image_path} to {width}x{height}")
    time.sleep(2)
    logger.info(f"✅ Resized {image_path}")
    return f"Resized {image_path} to {width}x{height}"


# ============= DATA PROCESSING TASKS =============

@celery.task(name='tasks.fetch_data')
def fetch_data(api_url):
    """Fetch data from API - Takes 5 seconds"""
    logger.info(f"🌐 [STARTED] Fetching data from {api_url}")
    logger.info(f"🌐 [CONNECTING] Establishing API connection...")
    time.sleep(2)
    logger.info(f"🌐 [DOWNLOADING] Receiving data...")
    time.sleep(3)
    data = {"data": f"raw data from {api_url}", "records": random.randint(100, 1000)}
    logger.info(f"✅ [COMPLETED] Fetched {data['records']} records")
    return data


@celery.task(name='tasks.process_data')
def process_data(data):
    """Process the fetched data - Takes 5 seconds"""
    logger.info(f"⚙️  [STARTED] Processing data...")
    logger.info(f"⚙️  [VALIDATING] Checking data integrity...")
    time.sleep(2)
    logger.info(f"⚙️  [TRANSFORMING] Applying transformations...")
    time.sleep(3)
    processed = {
        'original': data,
        'processed': data['data'].upper() if isinstance(data, dict) and 'data' in data else str(data).upper(),
        'count': data.get('records', 0) if isinstance(data, dict) else 0
    }
    logger.info(f"✅ [COMPLETED] Data processed successfully")
    return processed


@celery.task(name='tasks.save_to_database')
def save_to_database(processed_data):
    """Save processed data to database - Takes 4 seconds"""
    logger.info(f"💾 [STARTED] Saving to database...")
    logger.info(f"💾 [CONNECTING] Opening database connection...")
    time.sleep(2)
    logger.info(f"💾 [WRITING] Inserting records...")
    time.sleep(2)
    logger.info(f"✅ [COMPLETED] Data saved successfully")
    return {
        'status': 'saved',
        'data': processed_data,
        'db_id': random.randint(1000, 9999)
    }


# ============= AGGREGATE TASKS =============

@celery.task(name='tasks.aggregate_results')
def aggregate_results(results):
    """Aggregate results from parallel tasks"""
    logger.info(f"📊 Aggregating {len(results)} results")
    time.sleep(1)
    return {
        'total_count': len(results),
        'results': results,
        'summary': 'All tasks completed successfully'
    }


@celery.task(name='tasks.fetch_user_data')
def fetch_user_data(user_id):
    """Fetch data for one user - Takes 3-5 seconds"""
    logger.info(f"👤 [STARTED] Fetching data for user {user_id}")
    time.sleep(random.uniform(3, 5))
    score = random.randint(50, 100)
    logger.info(f"✅ [COMPLETED] User {user_id} fetched, score: {score}")
    return {
        'user_id': user_id,
        'score': score,
        'name': f'User_{user_id}'
    }


@celery.task(name='tasks.calculate_leaderboard')
def calculate_leaderboard(results):
    """Calculate leaderboard from all user data - Takes 3 seconds"""
    logger.info(f"🏆 [STARTED] Calculating leaderboard from {len(results)} users")
    logger.info(f"🏆 [AGGREGATING] Collecting all results...")
    time.sleep(1)
    logger.info(f"🏆 [SORTING] Ranking users by score...")
    time.sleep(2)
    sorted_results = sorted(results, key=lambda x: x['score'], reverse=True)
    logger.info(f"✅ [COMPLETED] Leaderboard calculated - Winner: User {sorted_results[0]['user_id']} with {sorted_results[0]['score']} points")
    return {
        'leaderboard': sorted_results,
        'total_users': len(results),
        'top_score': sorted_results[0]['score'] if sorted_results else 0
    }


# ============= LONG RUNNING TASKS =============

@celery.task(name='tasks.long_running_task', bind=True)
def long_running_task(self, duration=20):
    """Simulate a long-running task with progress updates"""
    logger.info(f"⏳ [STARTED] Long-running task (duration: {duration}s)")
    logger.info(f"⏳ Watch the 'Active Tasks' counter on the dashboard!")
    
    for i in range(duration):
        time.sleep(1)
        # Update task state with progress
        self.update_state(
            state='PROGRESS',
            meta={
                'current': i + 1,
                'total': duration,
                'percent': int((i + 1) / duration * 100)
            }
        )
        if (i + 1) % 5 == 0:
            logger.info(f"⏳ [PROGRESS] {i + 1}/{duration} seconds ({int((i + 1) / duration * 100)}% complete)")
    
    logger.info(f"✅ [COMPLETED] Long task finished after {duration} seconds")
    return {
        'status': 'completed',
        'duration': duration,
        'message': 'Task finished successfully'
    }


@celery.task(name='tasks.cpu_intensive_task')
def cpu_intensive_task(n):
    """Simulate CPU-intensive computation"""
    logger.info(f"🔢 Starting CPU-intensive task with n={n}")
    
    # Calculate fibonacci
    def fib(num):
        if num <= 1:
            return num
        return fib(num - 1) + fib(num - 2)
    
    result = fib(min(n, 30))  # Cap at 30 to prevent too long execution
    logger.info(f"✅ Computed fibonacci({n}) = {result}")
    return {
        'n': n,
        'result': result
    }


# ============= ERROR HANDLING TASKS =============

@celery.task(name='tasks.task_with_timeout', time_limit=10, soft_time_limit=8)
def task_with_timeout():
    """Task with time limit"""
    try:
        logger.info(f"⏰ Starting task with timeout")
        time.sleep(5)  # Normal execution
        logger.info(f"✅ Task completed within time limit")
        return {'status': 'success'}
    except SoftTimeLimitExceeded:
        logger.warning(f"⚠️  Soft time limit exceeded, cleaning up...")
        return {'status': 'timeout', 'message': 'Task exceeded time limit'}


@celery.task(name='tasks.failing_task', bind=True, max_retries=3)
def failing_task(self, fail_count=2):
    """Task that fails a certain number of times before succeeding"""
    try:
        current_try = self.request.retries + 1
        logger.info(f"🔄 [ATTEMPT {current_try}] Starting task (will fail {fail_count} times before succeeding)")
        
        # Simulate work being done
        time.sleep(3)
        
        if current_try <= fail_count:
            logger.error(f"❌ [ATTEMPT {current_try} FAILED] Intentional failure - will retry in 8 seconds")
            raise Exception(f"Intentional failure (attempt {current_try})")
        
        time.sleep(2)
        logger.info(f"✅ [SUCCESS ON ATTEMPT {current_try}] Task succeeded after {current_try} total attempts!")
        return {
            'status': 'success',
            'attempts': current_try,
            'message': f'Finally succeeded on attempt {current_try}'
        }
    except Exception as exc:
        if self.request.retries < self.max_retries:
            logger.warning(f"🔄 [RETRY {self.request.retries + 1}/{self.max_retries}] Scheduling retry...")
        raise self.retry(exc=exc, countdown=8)


# ============= SCHEDULED TASKS =============

@celery.task(name='tasks.generate_daily_report')
def generate_daily_report():
    """Scheduled task to generate daily report"""
    logger.info(f"📊 Generating daily report")
    time.sleep(2)
    report = {
        'date': time.strftime('%Y-%m-%d'),
        'total_tasks': random.randint(100, 1000),
        'successful': random.randint(80, 95),
        'failed': random.randint(5, 20)
    }
    logger.info(f"✅ Daily report generated: {report}")
    return report


@celery.task(name='tasks.cleanup_old_data')
def cleanup_old_data():
    """Scheduled task to cleanup old data"""
    logger.info(f"🧹 Cleaning up old data")
    time.sleep(3)
    deleted_count = random.randint(10, 100)
    logger.info(f"✅ Cleaned up {deleted_count} old records")
    return {
        'deleted': deleted_count,
        'timestamp': time.time()
    }


@celery.task(name='tasks.check_health')
def check_health():
    """Health check task"""
    logger.info(f"❤️  Performing health check")
    return {
        'status': 'healthy',
        'timestamp': time.time(),
        'workers': 'active'
    }


# ============= PERIODIC TASK SCHEDULE =============

celery.conf.beat_schedule = {
    'generate-report-every-morning': {
        'task': 'tasks.generate_daily_report',
        'schedule': crontab(hour=9, minute=0),  # Every day at 9 AM
    },
    'cleanup-weekly': {
        'task': 'tasks.cleanup_old_data',
        'schedule': crontab(hour=2, minute=0, day_of_week=1),  # Mondays at 2 AM
    },
    'health-check-every-minute': {
        'task': 'tasks.check_health',
        'schedule': 60.0,  # Every 60 seconds
    },
}


# ============= WORKFLOW HELPER FUNCTIONS =============

def create_data_pipeline(api_url):
    """Create a data processing pipeline"""
    workflow = chain(
        fetch_data.s(api_url),
        process_data.s(),
        save_to_database.s()
    )
    return workflow.apply_async()


def process_images_batch(image_paths, size='800x600'):
    """Process multiple images in parallel"""
    job = group(
        process_image.s(path, size) 
        for path in image_paths
    )
    return job.apply_async()


def create_leaderboard_workflow(user_ids):
    """Create leaderboard by fetching data in parallel and aggregating"""
    workflow = chord(
        fetch_user_data.s(user_id) for user_id in user_ids
    )(calculate_leaderboard.s())
    return workflow.apply_async()

