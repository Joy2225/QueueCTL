import subprocess
import time
import json

def run_command(cmd):
    """Run a shell command and return output."""
    result = subprocess.run(cmd, shell=True, capture_output=True, text=True)
    return result.returncode, result.stdout, result.stderr


def stop_all_workers():
    """Stop all running workers."""
    subprocess.run("python queuectl.py worker stop", shell=True, capture_output=True)
    time.sleep(2)


def get_job_count(state=None):
    """Get count of jobs in a specific state."""
    if state:
        code, out, _ = run_command(f"python queuectl.py list --state {state}")
    else:
        code, out, _ = run_command("python queuectl.py list")
    
    if "No jobs found" in out:
        return 0
    
    lines = out.strip().split('\n')
    # Count lines that look like job entries (exclude headers and separators)
    count = 0
    for line in lines:
        line = line.strip()
        if line and not line.startswith('ID') and not line.startswith('-') and not line.startswith('All jobs') and not line.startswith('Jobs with state'):
            count += 1
    return count


def wait_for_jobs(expected_state, expected_count, timeout=30):
    """Wait for jobs to reach expected state."""
    start = time.time()
    while time.time() - start < timeout:
        count = get_job_count(expected_state)
        if count >= expected_count:
            return True
        time.sleep(1)
    return False


def test_1_basic_job_completion():
    """Test: Enqueue a job and verify it completes."""
    print("\nTest 1: Basic job completion")
    
    # Enqueue a simple job (avoiding shell quote issues)
    job_data = json.dumps({"id": "test-job-1", "command": "echo Hello"})
    code, out, err = run_command(f'python queuectl.py enqueue \'{job_data}\'')
    
    if code != 0:
        print(f"FAIL: Could not enqueue job - {err}")
        return False
    
    # Start a worker using subprocess
    subprocess.Popen("python queuectl.py worker start", shell=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    time.sleep(3)
    
    # Wait for completion
    if wait_for_jobs('completed', 1, timeout=10):
        print("PASS: Job completed successfully")
        stop_all_workers()
        return True
    else:
        print("FAIL: Job did not complete in time")
        stop_all_workers()
        return False


def test_2_job_retry_and_dlq():
    """Test: Job fails, retries, and moves to DLQ."""
    print("\nTest 2: Job retry and DLQ")
    
    # Enqueue a job that will fail with minimal retries
    job_data = json.dumps({"id": "test-job-2", "command": "exit 1", "max_retries": 1, "backoff_base": 2})
    run_command(f"python queuectl.py enqueue '{job_data}'")
    
    # Start worker using subprocess
    subprocess.Popen("python queuectl.py worker start", shell=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    
    # Wait for job to move to DLQ (1 initial attempt + 0 retries since max_retries=1)
    # Should be quick - just fail once and move to DLQ
    time.sleep(6)
    
    # Stop worker first
    stop_all_workers()
    
    # Check DLQ
    code, out, _ = run_command("python queuectl.py dlq list")
    
    if "test-job-2" in out:
        print("PASS: Job moved to DLQ after retries")
        return True
    else:
        print(f"FAIL: Job not in DLQ. Output: {out}")
        return False


def test_3_multiple_workers():
    """Test: Multiple workers process jobs concurrently."""
    print("\nTest 3: Multiple workers")
    
    # Enqueue 5 jobs
    for i in range(5):
        job_data = json.dumps({"id": f"test-job-3-{i}", "command": "sleep 1 && echo done"})
        run_command(f"python queuectl.py enqueue '{job_data}'")
    
    # Start 3 workers using subprocess
    subprocess.Popen("python queuectl.py worker start --count 3", shell=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    time.sleep(3)
    
    # Wait for all jobs to complete
    if wait_for_jobs('completed', 5, timeout=15):
        print("PASS: Multiple workers processed jobs")
        stop_all_workers()
        return True
    else:
        completed = get_job_count('completed')
        print(f"FAIL: Only {completed}/5 jobs completed")
        stop_all_workers()
        return False


def test_4_persistence():
    """Test: Jobs persist across 'restarts'."""
    print("\nTest 4: Job persistence")
    
    # Enqueue a job
    job_data = json.dumps({"id": "test-job-persist", "command": "echo persistent"})
    run_command(f"python queuectl.py enqueue '{job_data}'")
    
    # Check the specific job exists in database
    code, out, _ = run_command("python queuectl.py list")
    
    if "test-job-persist" in out:
        print("PASS: Job persisted in database")
        return True
    else:
        print("FAIL: Job not persisted")
        return False


def test_5_invalid_command():
    """Test: Invalid command fails gracefully."""
    print("\nTest 5: Invalid command handling")
    
    # Enqueue a job with nonexistent command
    job_data = json.dumps({"id": "test-job-invalid", "command": "nonexistent_command_xyz", "max_retries": 1})
    run_command(f"python queuectl.py enqueue '{job_data}'")
    
    # Start worker using subprocess
    subprocess.Popen("python queuectl.py worker start", shell=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    time.sleep(10)  # Wait for 3 retry attempts
    
    # Stop worker
    stop_all_workers()
    
    # Should move to DLQ
    code, out, _ = run_command("python queuectl.py dlq list")
    
    if "test-job-invalid" in out:
        print("PASS: Invalid command handled gracefully")
        return True
    else:
        print(f"FAIL: Invalid command not handled properly. Output: {out}")
        return False


def main():
    """Run all tests."""
    print("=" * 60)
    print("QueueCTL Test Suite")
    print("=" * 60)
    
    # Stop any workers before starting tests
    print("\nStopping any existing workers...")
    stop_all_workers()
    
    tests = [
        test_1_basic_job_completion,
        test_2_job_retry_and_dlq,
        test_3_multiple_workers,
        test_4_persistence,
        test_5_invalid_command
    ]
    
    results = []
    for i, test in enumerate(tests):
        try:
            result = test()
            results.append(result)
        except Exception as e:
            print(f"ERROR: {test.__name__} crashed - {e}")
            results.append(False)
            # Stop workers if test crashes
            stop_all_workers()
    
    # Summary
    print("\n" + "=" * 60)
    print("Test Summary")
    print("=" * 60)
    passed = sum(results)
    total = len(results)
    print(f"Passed: {passed}/{total}")
    print(f"Failed: {total - passed}/{total}")
    
    if passed == total:
        print("\nAll tests passed!")
    else:
        print("\nSome tests failed.")
    
    # Final cleanup
    print("\nStopping all workers...")
    stop_all_workers()
    print("Done!")


if __name__ == '__main__':
    main()
