import sqlite3
import json
import os
from datetime import datetime
from contextlib import contextmanager
from typing import Any, Dict, List, Optional
from pathlib import Path

JOB_STATES = ['pending', 'processing', 'completed', 'failed', 'dead']
DEFAULT_MAX_RETRIES = 3
DEFAULT_BACKOFF_BASE = 2
DEFAULT_DB_DIR = '~/.queuectl/data'
DB_FILENAME = 'queuectl.db'

class JobStorage:
    """Handles persistent storage of jobs and configuration using SQLite"""
    
    def __init__(self, db_path: Optional[str] = None):
        """Initialize the job storage
        
        Args:
            db_path: Optional path to database file. Defaults to ~/.queuectl/data/queuectl.db
        """
        if db_path is None:
            # Default path: ~/.queuectl/data/queuectl.db
            data_dir = Path(DEFAULT_DB_DIR).expanduser()
            db_path = data_dir / DB_FILENAME
        else:
            db_path = Path(db_path)
        
        self.ensure_data_directory()
        self.db_path = db_path
        
        # Create connection immediately
        self.conn = sqlite3.connect(self.db_path, check_same_thread=False)
        self.conn.execute("PRAGMA journal_mode=WAL;")
        self.conn.row_factory = sqlite3.Row
        
        self.init_db()
    
    def ensure_data_directory(self):
        """Create data directory if it doesn't exist"""
        data_dir = Path(DEFAULT_DB_DIR).expanduser()
        if not data_dir.exists():
            data_dir.mkdir(parents=True, exist_ok=True)

    def init_db(self):
        """Initialize database schema and default config"""

        schema_path = Path(__file__).parent / 'schema.sql'
        
        try:
            with open(schema_path, 'r') as f:
                schema_sql = f.read()
        except FileNotFoundError:
            raise FileNotFoundError(f"Schema file not found at {schema_path}")
        
        # Execute schema and initialize config
        conn = self.conn
        conn.executescript(schema_sql)
        conn.execute(
            "INSERT OR IGNORE INTO config (key, value) VALUES (?, ?)",
            ('max-retries', str(DEFAULT_MAX_RETRIES))
        )
        conn.execute(
            "INSERT OR IGNORE INTO config (key, value) VALUES (?, ?)",
            ('backoff-base', str(DEFAULT_BACKOFF_BASE))
        )
        conn.commit()

    
    def add_job(self, job_data: Dict[str, Any]) -> str:
        """Add a new job to the queue
        
        Args:
            job_data: Dictionary containing job details (id, command, etc.)
            
        Returns:
            Job ID
        """

        if 'id' not in job_data or 'command' not in job_data:
            raise ValueError("Job data must include 'id' and 'command' fields")
        
        job_data.setdefault('state', 'pending')
        job_data.setdefault('attempts', 0)
        job_data.setdefault('max_retries', self.get_config('max-retries') if 'max_retries' not in job_data else job_data['max_retries'])
        job_data.setdefault('created_at', datetime.now())
        job_data.setdefault('updated_at', datetime.now())

        cursor = self.conn.cursor()
        cursor.execute(
            """
            INSERT INTO jobs (id, command, state, attempts, max_retries, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (
                job_data['id'],
                job_data['command'],
                job_data['state'],
                job_data['attempts'],
                job_data['max_retries'],
                job_data['created_at'],
                job_data['updated_at']
            )
        )
        self.conn.commit()

        return job_data['id']

    
    def get_job(self, job_id: str) -> Optional[Dict[str, Any]]:
        """Retrieve a single job by ID
        
        Args:
            job_id: Job identifier
            
        Returns:
            Job dictionary or None if not found
        """

        cursor = self.conn.cursor()
        cursor.execute("SELECT * FROM jobs WHERE id = ?", (job_id,))
        row = cursor.fetchone()

        return self.serialize_job(row)

    def update_job(self, job_id: str, updates: Dict[str, Any]):
        """Update job fields
        
        Args:
            job_id: Job identifier
            updates: Dictionary of fields to update
        """
        # TODO: Build UPDATE query from updates dict
        # TODO: Set updated_at timestamp
        # TODO: Execute update
        pass
    
    def update_job_state(self, job_id: str, new_state: str, **kwargs):
        """Update job state and optionally other fields
        
        Args:
            job_id: Job identifier
            new_state: New state value
            **kwargs: Additional fields to update
        """
        # TODO: Validate state is valid
        # TODO: Update state and other fields
        # TODO: Update timestamp
        pass
    
    def delete_job(self, job_id: str):
        """Delete a job (optional - may not be needed)
        
        Args:
            job_id: Job identifier
        """
        # TODO: Delete job from database
        pass
    
    
    # Job queries    
    
    def get_jobs(self, state: Optional[str] = None, limit: Optional[int] = None) -> List[Dict[str, Any]]:
        """Get jobs with optional filtering
        
        Args:
            state: Optional state filter
            limit: Optional result limit
            
        Returns:
            List of job dictionaries
        """
        # TODO: Build SELECT query with optional WHERE clause
        # TODO: Execute query
        # TODO: Convert rows to list of dicts
        pass
    
    def get_jobs_by_state(self, state: str) -> List[Dict[str, Any]]:
        """Get all jobs with specific state
        
        Args:
            state: Job state to filter by
            
        Returns:
            List of job dictionaries
        """
        # TODO: Query jobs WHERE state = ?
        pass
    
    def get_pending_jobs(self) -> List[Dict[str, Any]]:
        """Get all pending jobs ready for processing
        
        Returns:
            List of pending job dictionaries
        """
        # TODO: Get jobs with state='pending' and not locked
        pass
    
    def get_failed_jobs_ready_for_retry(self) -> List[Dict[str, Any]]:
        """Get failed jobs that are ready to retry (backoff expired)
        
        Returns:
            List of job dictionaries ready for retry
        """
        # TODO: Query failed jobs WHERE next_retry_at <= current_time
        pass
    
    
    # Job stats    
    
    def get_job_counts(self) -> Dict[str, int]:
        """Get count of jobs by state
        
        Returns:
            Dictionary mapping state -> count
        """
        # TODO: Query COUNT(*) GROUP BY state
        # TODO: Return dict of counts
        pass
    
    def get_total_jobs(self) -> int:
        """Get total number of jobs
        
        Returns:
            Total job count
        """
        # TODO: Query COUNT(*) from jobs
        pass
    
    
    # DLQ Operations    
    
    def get_dlq_jobs(self) -> List[Dict[str, Any]]:
        """Get all jobs in Dead Letter Queue
        
        Returns:
            List of dead jobs
        """
        # TODO: Get jobs with state='dead'
        pass
    
    def retry_dlq_job(self, job_id: str):
        """Move job from DLQ back to pending for retry
        
        Args:
            job_id: Job identifier
        """
        # TODO: Reset state to 'pending'
        # TODO: Reset attempts to 0
        # TODO: Clear error_message
        # TODO: Clear next_retry_at
        pass
    
    
    # job locking    
    
    def acquire_job(self, job_id: str, worker_id: str) -> bool:
        """Atomically lock a job for processing
        
        Args:
            job_id: Job identifier
            worker_id: Worker identifier
            
        Returns:
            True if lock acquired, False otherwise
        """
        # TODO: Update job SET locked_by=?, locked_at=? WHERE id=? AND locked_by IS NULL
        # TODO: Check if update was successful (rowcount)
        # TODO: Return success boolean
        pass
    
    def release_job(self, job_id: str):
        """Release lock on a job
        
        Args:
            job_id: Job identifier
        """
        # TODO: Update job SET locked_by=NULL, locked_at=NULL WHERE id=?
        pass
    
    
    # Config Management    
    
    def get_config(self, key: str) -> Optional[str]:
        """Get configuration value
        
        Args:
            key: Configuration key
            
        Returns:
            Configuration value or None
        """

        result = self.conn.execute("SELECT value FROM config WHERE key = ?", (key,)).fetchone()
        return result['value'] if result else None
    
    
    def set_config(self, key: str, value: str):
        """Set configuration value
        
        Args:
            key: Configuration key
            value: Configuration value
        """

        self.conn.execute("INSERT OR REPLACE INTO config (key, value) VALUES (?, ?)", (key, value))
        self.conn.commit()
    
    def get_all_config(self) -> Dict[str, str]:
        """Get all configuration values
        
        Returns:
            Dictionary of all config key-value pairs
        """
        # TODO: Query all config rows
        # TODO: Return as dictionary
        pass
    
    
    # Helper methods    
    
    def serialize_job(self, row: sqlite3.Row) -> Dict[str, Any]:
        """Convert database row to job dictionary
        
        Args:
            row: SQLite row object
            
        Returns:
            Job dictionary
        """
        
        if row is None:
            return None
        
        return dict(row)
    

