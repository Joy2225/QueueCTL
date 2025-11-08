"""
Worker process for executing background jobs.

This module contains the worker loop that:
- Continuously polls for pending jobs
- Executes jobs via subprocess
- Handles retries with exponential backoff
- Implements graceful shutdown on SIGTERM/SIGINT
"""

import signal
import time
import subprocess
import sys
import os
from datetime import datetime, timedelta
from queuectl.storage import JobStorage


# Global flag for graceful shutdown
should_stop = False


def signal_handler(signum, frame):
    """Handle SIGTERM and SIGINT signals for graceful shutdown."""
    global should_stop
    print(f"Worker received signal {signum}, finishing current job...", file=sys.stderr)
    should_stop = True


def calculate_next_retry(attempts, backoff_base=2):
    """Calculate the next retry time using exponential backoff.
    
    Args:
        attempts: Number of attempts made so far
        backoff_base: Base for exponential calculation (default: 2)
    
    Returns:
        datetime: The next retry timestamp
    """
    delay_seconds = backoff_base ** attempts
    return datetime.now() + timedelta(seconds=delay_seconds)


def execute_job(job, storage):
    """Execute a single job using subprocess.
    
    Args:
        job: Dictionary containing job details
        storage: JobStorage instance
    
    Returns:
        bool: True if job succeeded, False if failed
    """
    job_id = job['id']
    command = job['command']
    timeout = job.get('timeout', 20)
    
    print(f"Executing job {job_id}: {command} (timeout: {timeout}s)", file=sys.stderr)
    
    try:
        result = subprocess.run(
            command,
            shell=True,
            capture_output=True,
            text=True,
            timeout=timeout
        )
        
        # Update job based on result
        if result.returncode == 0:
            storage.update_job(job_id, {
                'state': 'completed',
                'attempts': job['attempts'] + 1,
                'output': result.stdout,
                'locked_by': None,
                'locked_at': None
            })
            print(f"Job {job_id} completed successfully", file=sys.stderr)
            
            storage.boost_priority_of_old_jobs(age_threshold_seconds=300)
            
            return True
        else:
            # Job failed - will be retried or moved to DLQ
            raise subprocess.CalledProcessError(
                result.returncode, 
                command, 
                result.stdout, 
                result.stderr
            )
            
    except subprocess.TimeoutExpired:
        error_msg = f"Command timed out after {timeout} seconds"
        print(f"Job {job_id} timed out", file=sys.stderr)
        handle_job_failure(job, storage, error_msg)
        return False
        
    except subprocess.CalledProcessError as e:
        error_msg = f"Command failed with exit code {e.returncode}: {e.stderr}"
        print(f"Job {job_id} failed: {error_msg}", file=sys.stderr)
        handle_job_failure(job, storage, error_msg)
        return False
        
    except Exception as e:
        error_msg = f"Unexpected error: {str(e)}"
        print(f"Job {job_id} error: {error_msg}", file=sys.stderr)
        handle_job_failure(job, storage, error_msg)
        return False


def handle_job_failure(job, storage, error_message):
    """Handle a failed job - either retry or move to DLQ.
    
    Args:
        job: Dictionary containing job details
        storage: JobStorage instance
        error_message: Error message from the failure
    """
    job_id = job['id']
    attempts = job['attempts'] + 1
    max_retries = job['max_retries']
    
    backoff_base = job.get('backoff_base', 2)
    
    if attempts < max_retries:
        # Schedule retry
        next_retry = calculate_next_retry(attempts, backoff_base)
        storage.update_job(job_id, {
            'state': 'failed',
            'attempts': attempts,
            'next_retry_at': next_retry.isoformat(),
            'error_message': error_message,
            'locked_by': None,
            'locked_at': None
        })
        print(f"Job {job_id} will retry at {next_retry}", file=sys.stderr)
    else:
        # Move to DLQ (dead state)
        storage.update_job(job_id, {
            'state': 'dead',
            'attempts': attempts,
            'error_message': error_message,
            'locked_by': None,
            'locked_at': None
        })
        print(f"Job {job_id} moved to DLQ after {attempts} attempts", file=sys.stderr)


def worker_loop(worker_id):
    """Main worker loop that continuously processes jobs.
    
    Args:
        worker_id: Unique identifier for this worker process
    """
    global should_stop
    
    signal.signal(signal.SIGTERM, signal_handler)
    signal.signal(signal.SIGINT, signal_handler)
    
    print(f"Worker {worker_id} started (PID: {os.getpid()})", file=sys.stderr)
    
    storage = JobStorage()
    
    try:
        while not should_stop:
            job = storage.acquire_job(worker_id)
            
            if job is None:
                retry_jobs = storage.get_failed_jobs_ready_for_retry()
                if retry_jobs:
                    retry_job = retry_jobs[0]
                    storage.update_job_state(retry_job['id'], 'pending')
                    job = storage.acquire_job(worker_id)
            
            if job:
                execute_job(job, storage)
            else:
                # No jobs available, sleep briefly
                time.sleep(1)
        
        print(f"Worker {worker_id} shutting down gracefully", file=sys.stderr)
        
    except Exception as e:
        print(f"Worker {worker_id} crashed: {e}", file=sys.stderr)
        raise
    finally:
        storage.close()


if __name__ == '__main__':
    # testing
    import sys
    worker_id = sys.argv[1] if len(sys.argv) > 1 else 'worker-1'
    worker_loop(worker_id)
