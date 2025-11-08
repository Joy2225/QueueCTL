import click
import json
from queuectl.storage import JobStorage
from queuectl.worker_manager import WorkerManager


@click.group()
@click.version_option(version='1.0.0')
def cli():
    """QueueCTL - A CLI-based background job queue system
    
    Manage background jobs with worker processes, retries, and Dead Letter Queue.
    """
    pass



# ENQUEUE
@cli.command()
@click.argument('job_data')
def enqueue(job_data):
    """Enqueue a new job to the queue
    
    JOB_DATA should be a JSON string containing job details.
    
    Required fields:
        - id: Unique job identifier
        - command: Shell command to execute
    
    Optional fields:
        - timeout: Maximum execution time in seconds (default: 20)
        - max_retries: Maximum retry attempts (default: 3)
        - backoff_base: Base for exponential backoff (default: 2)
        - priority: Job priority 1-10, higher = more urgent (default: 5)
    
    Examples:
        queuectl enqueue '{"id":"job1","command":"echo Hello World"}'
        queuectl enqueue '{"id":"job2","command":"sleep 30","timeout":60,"priority":8}'
        queuectl enqueue '{"id":"job3","command":"./script.sh","timeout":120,"max_retries":5,"backoff_base":3,"priority":3}'
    """
    try:
        job = json.loads(job_data)
        
        store = JobStorage()
        job_id = store.add_job(job)
        store.close()
        
        click.echo(f"Job '{job_id}' enqueued successfully")
        
    except json.JSONDecodeError as e:
        click.echo(f"Error: Invalid JSON - {e}", err=True)
    except ValueError as e:
        click.echo(f"Error: {e}", err=True)
    except Exception as e:
        click.echo(f"Error: {e}", err=True)



# WORKERS
@cli.group()
def worker():
    """Manage worker processes"""
    pass


@worker.command()
@click.option('--count', default=1, help='Number of workers to start')
def start(count):
    """Start one or more worker processes
    
    Examples:
        queuectl worker start
        queuectl worker start --count 3
    """
    try:
        manager = WorkerManager()
        started = manager.start_workers(count)
        click.echo(f"Started {len(started)} worker(s): {', '.join(started)}")
    except Exception as e:
        click.echo(f"Error: {e}", err=True)


@worker.command()
def stop():
    """Stop running workers gracefully
    
    Example:
        queuectl worker stop
    """
    try:
        manager = WorkerManager()
        stopped = manager.stop_workers()
        if stopped:
            click.echo(f"Stopped {len(stopped)} worker(s): {', '.join(stopped)}")
        else:
            click.echo("No workers were running")
    except Exception as e:
        click.echo(f"Error: {e}", err=True)


@worker.command()
def cleanup():
    """Clean up stale worker entries from tracking file
    
    This removes entries for workers that have died (e.g., via kill -9)
    without properly shutting down.
    
    Example:
        queuectl worker cleanup
    """
    try:
        manager = WorkerManager()
        cleaned = manager.cleanup_dead_workers()
        if cleaned > 0:
            click.echo(f"Cleaned up {cleaned} stale worker entry(ies)")
        else:
            click.echo("No stale worker entries found")
    except Exception as e:
        click.echo(f"Error: {e}", err=True)



# STATUS
@cli.command()
def status():
    """Show summary of all job states and active workers
    
    Example:
        queuectl status
    """
    try:
        store = JobStorage()
        counts = store.get_job_counts()
        total = store.get_total_jobs()
        store.close()
        
        manager = WorkerManager()
        active_workers = manager.count_active_workers()
        
        click.echo("=" * 50)
        click.echo("  QueueCTL Status")
        click.echo("=" * 50)
        click.echo()
        click.echo(f"Total Jobs:          {total}")
        click.echo()
        click.echo("Jobs by State:")
        click.echo(f"  Pending:           {counts.get('pending', 0)}")
        click.echo(f"  Processing:        {counts.get('processing', 0)}")
        click.echo(f"  Completed:         {counts.get('completed', 0)}")
        click.echo(f"  Failed:            {counts.get('failed', 0)}")
        click.echo(f"  Dead (DLQ):        {counts.get('dead', 0)}")
        click.echo()
        click.echo("Workers:")
        click.echo(f"  Active Processes:  {active_workers}")
        click.echo(f"  Currently Working: {counts.get('processing', 0)} jobs")
        click.echo("=" * 50)
        
    except Exception as e:
        click.echo(f"Error: {e}", err=True)



# LIST
@cli.command()
@click.option('--state', default=None, help='Filter jobs by state (pending, processing, completed, failed, dead)')
def list(state):
    """List jobs, optionally filtered by state
    
    
    Examples:
        queuectl list
        queuectl list --state pending
    """
    try:
        store = JobStorage()
        jobs = store.get_jobs(state=state)
        store.close()
        
        if not jobs:
            if state:
                click.echo(f"No jobs found with state: {state}")
            else:
                click.echo("No jobs found")
            return
        
        # Display header
        if state:
            click.echo(f"Jobs with state '{state}':\n")
        else:
            click.echo(f"All jobs ({len(jobs)} total):\n")
        
        # Display jobs in table format
        click.echo(f"{'ID':<20} {'Command':<30} {'State':<12} {'Attempts':<10} {'Priority':<10} {'Output':<30}")
        click.echo("-" * 115)
        
        for job in jobs:
            job_id = job.get('id', '')
            command = job.get('command', '')
            job_state = job.get('state', '')
            attempts = job.get('attempts', 0)
            max_retries = job.get('max_retries', 3)
            priority = job.get('priority', 5)
            output = job.get('output', '') or ''
            
            # Remove newlines from output to keep table formatting
            output = output.replace('\n', ' ').replace('\r', ' ').strip()
            
            # Truncate long fields
            if len(job_id) > 20:
                job_id = job_id[:17] + '...'
            if len(command) > 30:
                command = command[:27] + '...'
            if len(output) > 30:
                output = output[:27] + '...'
            
            click.echo(f"{job_id:<20} {command:<30} {job_state:<12} {attempts}/{max_retries:<8} {priority:<10} {output:<30}")
            
    except Exception as e:
        click.echo(f"Error: {e}", err=True)



# DLQ (Dead Letter Queue)
@cli.group()
def dlq():
    """Manage Dead Letter Queue (permanently failed jobs)"""
    pass


@dlq.command('list')
def dlq_list():
    """List all jobs in the Dead Letter Queue
    
    Example:
        queuectl dlq list
    """
    try:
        store = JobStorage()
        dlq_jobs = store.get_dlq_jobs()
        store.close()
        
        if not dlq_jobs:
            click.echo("Dead Letter Queue is empty")
            return
        
        click.echo(f"Dead Letter Queue ({len(dlq_jobs)} jobs):\n")
        click.echo(f"{'ID':<20} {'Command':<30} {'Attempts':<10} {'Error':<40}")
        click.echo("-" * 105)
        
        for job in dlq_jobs:
            job_id = job.get('id', '')
            command = job.get('command', '')[:30]  # Truncate long commands
            attempts = job.get('attempts', 0)
            error = job.get('error_message', '')[:40]  # Truncate long errors
            
            click.echo(f"{job_id:<20} {command:<30} {attempts:<10} {error:<40}")
    
    except Exception as e:
        click.echo(f"Error: {e}", err=True)


@dlq.command()
@click.argument('job_id')
def retry(job_id):
    """Retry a job from the Dead Letter Queue
    
    Example:
        queuectl dlq retry job1
    """
    try:
        store = JobStorage()
        result = store.retry_dlq_job(job_id)
        store.close()
        
        if result:
            click.echo(f"Job '{job_id}' moved from DLQ back to pending state")
        else:
            click.echo(f"Error: Job '{job_id}' not found in DLQ", err=True)
    
    except Exception as e:
        click.echo(f"Error: {e}", err=True)



# CONFIG
@cli.group()
def config():
    """Manage queue configuration"""
    pass


@config.command()
@click.argument('key')
@click.argument('value')
def set(key, value):
    """Set a configuration value
    
    Available keys:
        max-retries: Maximum number of retry attempts (default: 3)
        backoff-base: Base for exponential backoff calculation (default: 2)
    
    Example:
        queuectl config set max-retries 3
        queuectl config set backoff-base 2
    """
    try:
        # Validate known config keys
        valid_keys = ['max-retries', 'backoff-base']
        if key not in valid_keys:
            click.echo(f"Warning: '{key}' is not a standard config key. Valid keys: {', '.join(valid_keys)}")
        
        # Validate value for known keys
        if key == 'max-retries':
            try:
                int_value = int(value)
                if int_value < 0:
                    click.echo("Error: max-retries must be >= 0", err=True)
                    return
            except ValueError:
                click.echo("Error: max-retries must be an integer", err=True)
                return
        
        if key == 'backoff-base':
            try:
                float_value = float(value)
                if float_value <= 0:
                    click.echo("Error: backoff-base must be > 0", err=True)
                    return
            except ValueError:
                click.echo("Error: backoff-base must be a number", err=True)
                return
        
        store = JobStorage()
        store.set_config(key, value)
        store.close()
        
        click.echo(f"Config '{key}' set to '{value}'")
        
    except Exception as e:
        click.echo(f"Error: {e}", err=True)


@config.command('get')
@click.argument('key', required=False)
def get(key):
    """Get configuration value(s)
    
    Example:
        queuectl config get max-retries
        queuectl config get
    """
    try:
        store = JobStorage()
        
        if key:
            value = store.get_config(key)
            store.close()
            
            if value is None:
                click.echo(f"Config key '{key}' not found")
            else:
                click.echo(f"{key}: {value}")
        else:
            all_config = store.get_all_config()
            store.close()
            
            if not all_config:
                click.echo("No configuration found")
            else:
                click.echo("Configuration:")
                for k, v in all_config.items():
                    click.echo(f"  {k}: {v}")
                    
    except Exception as e:
        click.echo(f"Error: {e}", err=True)



# Clear command (Database Management)

@cli.command()
@click.option('--yes', '-y', is_flag=True, help='Skip confirmation prompt')
def clear(yes):
    """Clear all jobs from the database
    
    Usage:
        queuectl clear
        queuectl clear --yes
    """
    if not yes:
        if not click.confirm('Are you sure you want to delete ALL jobs? This cannot be undone!'):
            click.echo("Operation cancelled")
            return
    try:
        store = JobStorage()
        store.clear_all_jobs()
        store.close()
        
        click.echo("All jobs cleared successfully")
        
    except Exception as e:
        click.echo(f"Error: {e}", err=True)


if __name__ == '__main__':
    cli()