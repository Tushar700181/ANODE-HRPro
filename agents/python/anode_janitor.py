import subprocess
import time
import sys

MAX_STUCK_TIME = 60

def get_jobs():
    cmd = "mapred job -list"
    try:
        output = subprocess.check_output(cmd, shell=True, stderr=subprocess.DEVNULL).decode()
    except subprocess.CalledProcessError:
        return []
    
    jobs = []
    # parse lines looking for job_
    for line in output.split('\n'):
        if line.startswith("job_"):
            parts = line.split()
            if len(parts) >= 2:
                # job_id, state
                jobs.append((parts[0], parts[1]))
    return jobs

def main(timeout=60):
    print(f"[*] ANODE Janitor Started (Timeout: {timeout}s). Monitoring for stuck jobs...")
    stuck_tracker = {}
    
    while True:
        try:
            current_jobs = get_jobs()
            active_ids = []
            
            for jid, state in current_jobs:
                active_ids.append(jid)
                if state == "PREP" or state == "1":
                    if jid not in stuck_tracker:
                        stuck_tracker[jid] = time.time()
                        print(f"    [JANITOR] Tracking new job pending PREP: {jid}")
                    else:
                        elapsed = time.time() - stuck_tracker[jid]
                        if elapsed > timeout:
                            print(f"    [⚠ GUILLOTINE] Job {jid} stuck in PREP for {elapsed:.1f}s (> {timeout}s). TERMINATING.")
                            subprocess.run(f"mapred job -kill {jid}", shell=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
                            del stuck_tracker[jid]
                else:
                    if jid in stuck_tracker:
                        print(f"    [JANITOR] Job {jid} escaped PREP (State: {state})! Timer reset.")
                        del stuck_tracker[jid]
            
            # Clean up disappeared jobs
            for jid in list(stuck_tracker.keys()):
                if jid not in active_ids:
                    del stuck_tracker[jid]

            time.sleep(10)
        except KeyboardInterrupt:
            print("\n[*] Janitor Shutting Down.")
            break
        except Exception as e:
            # Prevent crashes from killing daemon
            time.sleep(10)

if __name__ == "__main__":
    t = int(sys.argv[1]) if len(sys.argv) > 1 else MAX_STUCK_TIME
    main(t)
