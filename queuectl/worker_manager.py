"""
Worker Manager for managing worker processes.

This module provides the WorkerManager class that:
- Starts and stops worker processes
- Tracks worker PIDs in workers.json
- Sends SIGTERM signals for graceful shutdown
- Checks process status
"""

import json
import os
import signal
import sys
import time
from pathlib import Path
from multiprocessing import Process
from queuectl.worker import worker_loop


class WorkerManager:
    """Manages worker processes for the job queue."""
    
    def __init__(self, data_dir=None):
        """Initialize the WorkerManager.
        
        Args:
            data_dir: Directory to store workers.json (default: ~/.queuectl/data)
        """
        if data_dir is None:
            data_dir = Path.home() / '.queuectl' / 'data'
        else:
            data_dir = Path(data_dir)
        
        data_dir.mkdir(parents=True, exist_ok=True)
        self.workers_file = data_dir / 'workers.json'
        
    def load_workers(self):
        """Load worker information from workers.json.
        
        Returns:
            dict: Dictionary of worker_id -> pid mappings
        """
        if not self.workers_file.exists():
            return {}
        
        try:
            with open(self.workers_file, 'r') as f:
                return json.load(f)
        except (json.JSONDecodeError, IOError):
            return {}
    
    def save_workers(self, workers):
        """Save worker information to workers.json.
        
        Args:
            workers: Dictionary of worker_id -> pid mappings
        """
        with open(self.workers_file, 'w') as f:
            json.dump(workers, f, indent=2)
    
    def is_process_running(self, pid):
        """Check if a process is running.
        
        Args:
            pid: Process ID to check
            
        Returns:
            bool: True if process is running, False otherwise
        """
        try:
            # Send signal 0 to check if process exists
            os.kill(pid, 0)
            return True
        except OSError:
            return False
    
    def start_workers(self, count=1):
        """Start worker processes.
        
        Args:
            count: Number of worker processes to start
            
        Returns:
            list: List of started worker IDs
        """
        workers = self.load_workers()
        initial_count = len(workers)
        

        workers = {wid: pid for wid, pid in workers.items() 
                   if self.is_process_running(pid)}
        

        cleaned = initial_count - len(workers)
        if cleaned > 0:
            print(f"Cleaned up {cleaned} stale worker entry(ies) before starting new workers")
        
        started = []
        
        existing_nums = []
        for wid in workers.keys():
            if wid.startswith("worker-"):
                try:
                    num = int(wid.split("-")[1])
                    existing_nums.append(num)
                except (IndexError, ValueError):
                    pass
        
        next_worker_num = max(existing_nums) + 1 if existing_nums else 1
        
        for i in range(count):

            worker_num = next_worker_num + i
            worker_id = f"worker-{worker_num}"
            

            process = Process(target=worker_loop, args=(worker_id,), daemon=False)
            process.start()
            

            workers[worker_id] = process.pid
            started.append(worker_id)
            
            print(f"Started {worker_id} with PID {process.pid}")
        
        self.save_workers(workers)
        
        return started
    
    def stop_workers(self, worker_ids=None):
        """Stop worker processes gracefully.
        
        Args:
            worker_ids: List of specific worker IDs to stop, or None to stop all
            
        Returns:
            list: List of stopped worker IDs
        """
        workers = self.load_workers()
        
        if not workers:
            print("No workers are running")
            return []
        
        # Determine which workers to stop
        if worker_ids is None:
            # Stop all workers
            to_stop = list(workers.items())
        else:
            # Stop specific workers
            to_stop = [(wid, pid) for wid, pid in workers.items() 
                      if wid in worker_ids]
        
        stopped = []
        
        for worker_id, pid in to_stop:
            if not self.is_process_running(pid):
                print(f"{worker_id} (PID {pid}) is not running")
                del workers[worker_id]
                continue
            
            try:
                # Send SIGTERM for graceful shutdown
                os.kill(pid, signal.SIGTERM)
                print(f"Sent SIGTERM to {worker_id} (PID {pid})")
                
                for _ in range(10):
                    if not self.is_process_running(pid):
                        break
                    time.sleep(1)
                
                # If still running, force kill
                if self.is_process_running(pid):
                    print(f"Worker {worker_id} did not stop gracefully, sending SIGKILL")
                    os.kill(pid, signal.SIGKILL)
                    time.sleep(0.5)
                
                stopped.append(worker_id)
                del workers[worker_id]
                
            except OSError as e:
                print(f"Error stopping {worker_id}: {e}")
        
        self.save_workers(workers)
        
        return stopped
    
    def list_workers(self):
        """List all tracked workers and their status.
        
        Returns:
            list: List of tuples (worker_id, pid, is_running)
        """
        workers = self.load_workers()
        result = []
        
        for worker_id, pid in workers.items():
            is_running = self.is_process_running(pid)
            result.append((worker_id, pid, is_running))
        
        return result
    
    def count_active_workers(self):
        """Count the number of currently running workers and clean up stale entries.
        
        Returns:
            int: Number of active worker processes
        """
        workers = self.load_workers()
        
        active_workers = {wid: pid for wid, pid in workers.items() 
                         if self.is_process_running(pid)}
        
        if len(active_workers) < len(workers):
            stale_count = len(workers) - len(active_workers)
            print(f"Cleaned up {stale_count} stale worker entries from tracking file", file=sys.stderr)
            self.save_workers(active_workers)
        
        return len(active_workers)
    
    def cleanup_dead_workers(self):
        """Remove dead workers from tracking file.
        
        Returns:
            int: Number of dead workers cleaned up
        """
        workers = self.load_workers()
        initial_count = len(workers)
        
        workers = {wid: pid for wid, pid in workers.items() 
                   if self.is_process_running(pid)}
        
        self.save_workers(workers)
        
        cleaned = initial_count - len(workers)
        return cleaned
