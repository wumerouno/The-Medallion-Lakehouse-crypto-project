import os
import sys
import subprocess
import logging

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] orchestrator: %(message)s",
    handlers=[logging.StreamHandler()]
)
logger = logging.getLogger("orchestrator")

# Directory Configuration
BASE_DIR = os.path.abspath(os.path.dirname(__file__))

def get_python_executable():
    """Locates the local virtual environment Python executable."""
    venv_python = os.path.join(BASE_DIR, ".venv", "Scripts", "python.exe")
    if os.path.exists(venv_python):
        return venv_python
    logger.warning("Local virtual environment python.exe not found. Falling back to sys.executable.")
    return sys.executable

def get_dbt_executable():
    """Locates the local virtual environment dbt executable."""
    venv_dbt = os.path.join(BASE_DIR, ".venv", "Scripts", "dbt.exe")
    if os.path.exists(venv_dbt):
        return venv_dbt
    logger.warning("Local virtual environment dbt.exe not found. Falling back to global 'dbt'.")
    return "dbt"

def run_command(cmd_args: list, step_name: str) -> bool:
    logger.info(f"=== Starting Step: {step_name} ===")
    logger.info(f"Running command: {' '.join(cmd_args)}")
    try:
        # Run process and stream logs to stdout
        process = subprocess.Popen(
            cmd_args,
            cwd=BASE_DIR,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            bufsize=1
        )
        
        # Read output line by line as it is printed
        for line in process.stdout:
            sys.stdout.write(line)
            sys.stdout.flush()
            
        process.wait()
        
        if process.returncode == 0:
            logger.info(f"=== Finished Step: {step_name} [SUCCESS] ===\n")
            return True
        else:
            logger.error(f"=== Finished Step: {step_name} [FAILED with exit code {process.returncode}] ===\n")
            return False
            
    except Exception as e:
        logger.error(f"Failed to run command for step '{step_name}': {e}\n")
        return False

def main():
    logger.info("Starting Project 1 Crypto Pipeline Orchestrator")
    
    python_bin = get_python_executable()
    dbt_bin = get_dbt_executable()
    
    # 1. Step 1: Ingest Live API Data
    ingest_args = [python_bin, os.path.join("pipelines", "crypto", "ingest_crypto.py")]
    if not run_command(ingest_args, "Bronze Ingestion (CoinGecko API)"):
        logger.error("Pipeline failed at Ingestion step. Aborting.")
        sys.exit(1)
        
    # 2. Step 2: Silver Cleaning and Deduplication
    clean_args = [python_bin, os.path.join("pipelines", "crypto", "clean_crypto.py")]
    if not run_command(clean_args, "Silver Transformation & Conforming"):
        logger.error("Pipeline failed at Silver Transformation step. Aborting.")
        sys.exit(1)
        
    # 3. Step 3: Gold modeling (dbt run)
    dbt_run_args = [dbt_bin, "run", "--project-dir", "dbt_platform", "--profiles-dir", "dbt_platform"]
    if not run_command(dbt_run_args, "Gold Warehousing (dbt run)"):
        logger.error("Pipeline failed at dbt run step. Aborting.")
        sys.exit(1)
        
    # 4. Step 4: Validate DQ Rules (dbt test)
    dbt_test_args = [dbt_bin, "test", "--project-dir", "dbt_platform", "--profiles-dir", "dbt_platform"]
    if not run_command(dbt_test_args, "Warehouse Data Quality Checks (dbt test)"):
        logger.error("Pipeline failed at dbt test step. Aborting.")
        sys.exit(1)
        
    # 5. Step 5: Query and Analytics Preview
    query_args = [python_bin, "query_gold.py"]
    if not run_command(query_args, "Warehouse Analytics Verification"):
        logger.error("Pipeline failed at Analytics Verification step. Aborting.")
        sys.exit(1)
        
    logger.info("=== All Pipeline Steps Executed Successfully! Project 1 Complete ===")

if __name__ == "__main__":
    main()
