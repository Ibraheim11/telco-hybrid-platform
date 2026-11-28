import pathlib,json,hashlib,datetime
import psycopg
from dataclasses import asdict
from app.config import DatabaseSettings
with psycopg.connect(**asdict(DatabaseSettings.from_env())) as c:
 for query,expected in [('SELECT count(*) FROM raw.customers',80),('SELECT count(*) FROM raw.daily_activity',160),('SELECT count(*) FROM analytics.customer_churn_features',80),("SELECT count(*) FROM raw.live_events WHERE event_id='p9b2-live-001'",1),('SELECT count(*) FROM serving.predictions WHERE customer_id=1',1)]:
  value=c.execute(query).fetchone()[0];assert value==expected;print(json.dumps({'sql':query,'observed':value,'expected':expected,'status':'PASS'}))
 row=c.execute("SELECT p.model_version,p.churn_probability,p.risk_level,e.created_at,g.snapshot_date FROM serving.predictions p JOIN raw.live_events e USING(customer_id) JOIN analytics.customer_churn_features g USING(customer_id) WHERE p.customer_id=1").fetchone();manifest=json.loads(pathlib.Path('artifacts/current.json').read_text());assert row[0]==manifest['model_version'];assert row[3].date()>row[4];print('joined_model_event_gold',json.dumps(row,default=str))
for p in sorted(pathlib.Path('runtime/live-checkpoint').rglob('*')):
 if p.is_file():print('checkpoint',str(p),hashlib.sha256(p.read_bytes()).hexdigest())
print('memory.events',pathlib.Path('/sys/fs/cgroup/memory.events').read_text())
