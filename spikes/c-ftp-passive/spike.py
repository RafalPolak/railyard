"""Spike C: a passive-mode FTP round trip. Standard library only, so it runs on any host."""

import io
import os
import sys
from ftplib import FTP

host, port, password = sys.argv[1], int(sys.argv[2]), os.environ["FTP_PARTNER_A_PASSWORD"]
payload = os.urandom(3 * 1024 * 1024)
with FTP(timeout=15) as ftp:
    ftp.connect(host, port)
    ftp.login("partner_a", password)
    ftp.set_pasv(True)
    print("server advertises", ftp.sendcmd("PASV"))
    for attempt in range(12):  # more transfers than the 10 passive ports
        ftp.storbinary("STOR spike.part", io.BytesIO(payload))
        ftp.rename("spike.part", "spike.xml")
        received = io.BytesIO()
        ftp.retrbinary("RETR spike.xml", received.write)
        assert received.getvalue() == payload, f"corrupt transfer {attempt}"
    assert "spike.xml" in ftp.nlst()
    ftp.delete("spike.xml")
print(f"SPIKE C PASSED via {host}:{port}")
