"""Raw, append-only experimental events. Each process writes its own CSV to avoid cross-host file sharing."""
import csv, os, time, threading, uuid
from pathlib import Path
from definitions import EXPERIMENT_ID  # mesma origem dos CSVs legados
_LOCK = threading.RLock()
_FIELDS = ['experiment_id','host','process','event','wall_unix','monotonic_ns','request_uid','plan_uid','task_uid','event_id','topic','offset','status','reason','value','agent_id']
def record(event, **kw):
    path = Path(__file__).resolve().parent / 'performance' / ('trace_' + str(os.getpid()) + '.csv')
    row = dict(experiment_id=EXPERIMENT_ID,host=__import__('socket').gethostname(),process=os.getpid(),event=event,wall_unix=time.time(),monotonic_ns=time.monotonic_ns())
    row.update({k:v for k,v in kw.items() if k in _FIELDS})
    with _LOCK:
        path.parent.mkdir(exist_ok=True)
        fresh = not path.exists() or path.stat().st_size == 0
        with path.open('a',newline='',encoding='utf-8') as f:
            w=csv.DictWriter(f,fieldnames=_FIELDS,extrasaction='ignore')
            if fresh: w.writeheader()
            w.writerow(row)

def resource_sampler(interval=1.0):
    try:
        import psutil
    except ImportError:
        record('resource_sampler_unavailable',reason='install psutil')
        return
    p=psutil.Process(os.getpid()); p.cpu_percent(None)
    def loop():
        while True:
            try:
                record('cpu_percent',value=p.cpu_percent(None))
                record('ram_rss_mb',value=p.memory_info().rss/1048576)
            except Exception as exc: record('resource_error',reason=str(exc))
            time.sleep(interval)
    threading.Thread(target=loop,daemon=True,name='maestro-resource-sampler').start()
