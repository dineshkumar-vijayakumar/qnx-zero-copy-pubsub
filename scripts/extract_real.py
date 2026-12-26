"""Extract a real-vehicle CAN log (CSS Electronics public sample, J1939 heavy-duty truck)
into a flat CSV: t_s, can_id (29-bit), dlc, data_hex.  Run with: python3 -I extract_real.py <mf4>... <out.csv>"""
import sys, numpy as np
from asammdf import MDF
files, out = sys.argv[1:-1], sys.argv[-1]
rows = []
for f in files:
    m = MDF(f)
    idc = m.get("CAN_DataFrame.ID", raw=True)
    dl = m.get("CAN_DataFrame.DataLength", raw=True)
    db = m.get("CAN_DataFrame.DataBytes", raw=True)
    t = idc.timestamps + m.header.start_time.timestamp()
    for ti, i, n, d in zip(t, idc.samples, dl.samples, db.samples):
        rows.append((float(ti), int(i) & 0x1FFFFFFF, int(n), bytes(d[:n]).hex().upper()))
rows.sort()
t0 = rows[0][0]
with open(out, "w") as fo:
    fo.write("# REAL vehicle CAN log - CSS Electronics public sample (github.com/CSS-Electronics/api-examples, LOG/958D2219)\n")
    fo.write("t_s,can_id_hex,dlc,data_hex\n")
    for ti, i, n, d in rows:
        fo.write(f"{ti-t0:.6f},{i:08X},{n},{d}\n")
print("frames", len(rows), "duration %.1f s" % (rows[-1][0]-t0))
