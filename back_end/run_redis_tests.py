#!/usr/bin/env python3
"""
Redis Integration Test Runner
Runs connection → datahub tests in sequence, stopping on first failure
@author: Enrico
"""

import sys
import os
import subprocess
import time
from pathlib import Path

def run_test(test_name: str, script_path: str) -> bool:  # #UPDATED: Removed config_override parameter
    """Runs a single test script and returns success/failure"""
    print(f"\n{'='*60}")
    print(f"RUNNING: {test_name}")
    print(f"Script: {script_path}")
    print(f"{'='*60}")
    # Tests now create their own temporary configs - no override needed
    start_time = time.time()
    try:
        # Run the test script
        result = subprocess.run([
            sys.executable, script_path
        ], capture_output=True, text=True, timeout=300)  # 5 minute timeout
        duration = time.time() - start_time
        if result.returncode == 0:
            print(f"PASSED: {test_name} ({duration:.1f}s)")
            if result.stdout:
                print(f"STDOUT:\n{result.stdout}")  # Last 1000 chars
            return True
        else:
            print(f"FAILED: {test_name} ({duration:.1f}s)")
            print(f"Exit code: {result.returncode}")
            if result.stdout:
                print(f"STDOUT:\n{result.stdout}")
            if result.stderr:
                print(f"STDERR:\n{result.stderr}")
            return False
    except subprocess.TimeoutExpired:
        print(f"TIMEOUT: {test_name} after 5 minutes")
        return False
    except Exception as e:
        print(f"ERROR: {test_name} crashed: {e}")
        return False

def main():
    """Main test runner"""
    print("PAW Engine Redis Integration Test Suite")
    print("Running tests in sequence: connection → datahub → multi → staggered → unsubscribe")
    # Define test sequence - tests now create their own temp configs
    tests = [
        {
            'name': 'Redis Connection Test', 
            'script': 'tests/simulation/test_redis_connection.py'
        },
        {
            'name': 'DataHub Integration Test',
            'script': 'tests/integration/test_redis_datahub.py'
        },
        {
            'name': 'Multi-Engine Integration Test',
            'script': 'tests/integration/test_redis_multi.py'
        },
        {
            'name': 'Staggered Engine Connection Test',
            'script': 'tests/integration/test_redis_staggered.py'
        },
        {
            'name': 'Staggered Engine Unsubscribe Test',
            'script': 'tests/integration/test_redis_staggered_unsubscribe.py'
        }
    ]  # #UPDATED: Added all Redis tests, removed supabase_override
    project_root = Path(__file__).parent
    os.chdir(project_root)
    passed_tests = 0
    total_tests = len(tests)
    overall_start = time.time()
    for test in tests:
        script_path = project_root / test['script']
        if not script_path.exists():
            print(f"ERROR: Test script not found: {script_path}")
            return 1
        success = run_test(
            test['name'], 
            str(script_path)
        )  # #UPDATED: Removed config_override parameter
        if success:
            passed_tests += 1
            print(f"Progress: {passed_tests}/{total_tests} tests passed")
        else:
            print(f"\nSTOPPING: {test['name']} failed")
            print(f"Final result: {passed_tests}/{total_tests} tests passed")
            return 1
    overall_duration = time.time() - overall_start
    print(f"\nALL TESTS PASSED: {passed_tests}/{total_tests}")
    print(f"Total time: {overall_duration:.1f}s")
    return 0

if __name__ == "__main__":
    try:
        exit_code = main()
        sys.exit(exit_code)
    except KeyboardInterrupt:
        print("\nTests interrupted by user")
        sys.exit(1)
    except Exception as e:
        print(f"Test runner crashed: {e}")
        sys.exit(1)