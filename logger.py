import time, csv

LOG_FILE = "events.csv"

def log_event(event, sensor_id="", counter="", detail=""):
    with open(LOG_FILE, "a", newline="") as f:
        csv.writer(f).writerow([round(time.time(), 3), event, sensor_id, counter, detail])