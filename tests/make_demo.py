"""Generate ONLY small artificial fixtures to test the pipeline. Not hackathon data."""
import csv
import json
from pathlib import Path

root=Path("data/demo")
root.mkdir(parents=True,exist_ok=True)
def write(name,columns,rows):
    with (root/name).open("w",encoding="utf-8",newline="") as f:
        w=csv.writer(f);w.writerow(columns);w.writerows(rows)

write("infra.csv",["cell_id","region","city","technology","installation_date","equipment_type","vendor"],
      [["1","TEST","TEST","4G","2025-01-01","TEST","TEST"]])
write("kpi.csv",["timestamp","tower_id","users_connected","download_speed","upload_speed","latency","weather","congestion"],
      [["2025-01-01 1:00:00","1",100,5,4,50,"Clear",0],
       ["2025-01-01 2:00:00","1",110,5,4,80,"Rain",1],
       ["2025-01-01 2:00:00","1",110,5,4,80,"Rain",1],
       ["2025-01-01 3:00:00","1",110,5,4,-1,"Rain",1],
       ["2025-01-01 4:00:00","999",110,5,4,80,"Rain",1],
       ["2025-01-01 5:00:00","1","",5,4,80,"Rain",1]])
write("late.csv",["timestamp","tower_id","users_connected","download_speed","upload_speed","latency","weather","congestion"],
      [["2025-01-01 0:00:00","1",90,5,4,30,"Clear",0]])
(root/"events.json").write_text(json.dumps([{"event_id":"TEST1","cell_id":"1","event_timestamp":"2025-01-01 2:00:00","event_type":"TEST","severity":"low","description":"Artificial test record","resolution_status":"open"}]),encoding="utf-8")
print("Small test fixtures created in data/demo; NOT submitted dataset.")
