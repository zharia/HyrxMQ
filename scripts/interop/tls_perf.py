#!/usr/bin/env python3
"""Paired plaintext-vs-TLS performance probe for HyrxMQ.

Starts two isolated instances of the same broker binary and compares the same
pika workload over loopback. This measures transport overhead only; it is not
a cross-broker TLS comparison. TLS uses the existing interop fixture cert.
"""
import argparse, json, os, statistics, subprocess, tempfile, time, socket, ssl, sys
import pika

HERE=os.path.dirname(os.path.abspath(__file__))
ROOT=os.path.abspath(os.path.join(HERE,"..",".."))
BIN=os.environ.get("HYRXMQ_BIN",os.path.join(ROOT,"build","hyrxmq-listen"))
sys.path.insert(0,HERE)
from tls_probe import CERT_PEM, KEY_PEM, has_structured_event

PLAIN_PORT=5697
TLS_PORT=5698
REPS=3
OPS=1200
PAYLOAD=1024

def wait_port(proc,port,logpath):
    deadline=time.monotonic()+12
    while time.monotonic()<deadline:
        if proc.poll() is not None:
            raise RuntimeError("broker exited: "+open(logpath).read())
        # Do not make a bare connect to TLS listener: its serial SSL_accept
        # would block the serving thread. Broker log is the safe readiness cue.
        with open(logpath, encoding="utf-8", errors="replace") as fh:
            output = fh.read()
        if has_structured_event(output, "listener.started", transport="tcp", port=port):
            return
        time.sleep(.1)
    raise RuntimeError("broker did not announce port "+str(port))

def launch(port,tls,cert,key,work):
    logpath=os.path.join(work,"broker-%d.log"%port)
    log=open(logpath,"w")
    env=dict(os.environ,HYRXMQ_HOST="127.0.0.1",HYRXMQ_PORT=str(port),
             HYRXMQ_USERS="admin:password")
    if tls:
        env.update(HYRXMQ_TLS_ENABLED="true",HYRXMQ_TLS_CERT=cert,
                   HYRXMQ_TLS_KEY=key,HYRXMQ_TLS_VERIFY_PEER="false")
    proc=subprocess.Popen([BIN],env=env,stdout=log,stderr=subprocess.STDOUT)
    wait_port(proc,port,logpath)
    return proc,log

def connect(port,tls):
    params=dict(host="127.0.0.1",port=port,virtual_host="/",
        credentials=pika.PlainCredentials("admin","password"),heartbeat=0,
        frame_max=131072,connection_attempts=1,socket_timeout=8,stack_timeout=12)
    if tls:
        ctx=ssl.create_default_context()
        ctx.check_hostname=False
        ctx.verify_mode=ssl.CERT_NONE
        params["ssl_options"]=pika.SSLOptions(ctx,"localhost")
    return pika.BlockingConnection(pika.ConnectionParameters(**params))

def measure(port,tls,rep):
    conn=connect(port,tls)
    ch=conn.channel()
    tag="tlsperf-%s-%d-%d"%(("tls" if tls else "plain"),rep,time.time_ns())
    x,q="x."+tag,"q."+tag
    ch.exchange_declare(exchange=x,exchange_type="direct",auto_delete=True)
    ch.queue_declare(queue=q,exclusive=True,auto_delete=True)
    ch.queue_bind(queue=q,exchange=x,routing_key="rk")
    body=b"x"*PAYLOAD
    for _ in range(100):
        ch.basic_publish(exchange=x,routing_key="rk",body=body)
        ch.basic_get(queue=q,auto_ack=True)
    lat=[]
    t0=time.perf_counter()
    for _ in range(OPS):
        start=time.perf_counter()
        ch.basic_publish(exchange=x,routing_key="rk",body=body)
        method,props,got=ch.basic_get(queue=q,auto_ack=True)
        if method is None or got!=body:
            raise RuntimeError("publish/get integrity failure")
        lat.append((time.perf_counter()-start)*1e6)
    elapsed=time.perf_counter()-t0
    # Force-close: broker's current protocol implementation does not complete
    # the close-ok exchange; teardown is outside measured time.
    try:
        sock=conn._impl._transport._sock
        sock.shutdown(socket.SHUT_RDWR); sock.close()
    except Exception: pass
    return {"throughput_msg_s":OPS/elapsed,"latency_p50_us":statistics.median(lat),
            "latency_p95_us":sorted(lat)[int(.95*(len(lat)-1))],
            "ops":OPS,"payload_bytes":PAYLOAD}

def main():
    if not os.path.isfile(BIN):
        print("Missing listener binary: "+BIN); return 2
    work=tempfile.mkdtemp(prefix="hyrxmq-tls-perf-")
    cert=os.path.join(work,"cert.pem"); key=os.path.join(work,"key.pem")
    open(cert,"w").write(CERT_PEM); open(key,"w").write(KEY_PEM)
    procs=[]
    try:
        for port,tls in ((PLAIN_PORT,False),(TLS_PORT,True)):
            proc,log=launch(port,tls,cert,key,work); procs.append((proc,log))
        rows={"plain":[],"tls":[]}
        # Alternate order to reduce warm-up/order bias.
        for rep in range(REPS):
            order=[("plain",PLAIN_PORT,False),("tls",TLS_PORT,True)]
            if rep%2: order.reverse()
            for name,port,tls in order:
                row=measure(port,tls,rep); rows[name].append(row)
                print("%s rep %d: %.0f msg/s, p50 %.1f us"%(name,rep+1,
                    row["throughput_msg_s"],row["latency_p50_us"]),flush=True)
        summary={}
        for name in ("plain","tls"):
            summary[name]={
                "throughput_msg_s_median":statistics.median(r["throughput_msg_s"] for r in rows[name]),
                "latency_p50_us_median":statistics.median(r["latency_p50_us"] for r in rows[name]),
                "latency_p95_us_median":statistics.median(r["latency_p95_us"] for r in rows[name]),
                "runs":rows[name]}
        p=summary["plain"]["throughput_msg_s_median"]
        t=summary["tls"]["throughput_msg_s_median"]
        summary["tls_overhead"]={"throughput_delta_pct":(t/p-1)*100,
            "p50_latency_delta_pct":(summary["tls"]["latency_p50_us_median"]/
            summary["plain"]["latency_p50_us_median"]-1)*100}
        out=os.environ.get("HYRXMQ_TLS_PERF_OUT",os.path.join(work,"tls-perf.json"))
        with open(out,"w") as fh: json.dump(summary,fh,indent=2)
        print(json.dumps(summary["tls_overhead"],indent=2))
        print("JSON: "+out)
        return 0
    finally:
        for proc,log in procs:
            proc.terminate()
            try: proc.wait(timeout=3)
            except Exception: proc.kill()
            log.close()

if __name__=="__main__":
    sys.exit(main())
