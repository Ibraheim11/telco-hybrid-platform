import json,pathlib,hashlib,datetime,subprocess,time,os
import psycopg,httpx
from app.config import DatabaseSettings,FEATURES
from dataclasses import asdict
from ml.model_service import ModelService
root=pathlib.Path.cwd()
with psycopg.connect(**asdict(DatabaseSettings.from_env())) as conn:
 for query in ['SELECT count(*) FROM raw.customers','SELECT count(*) FROM raw.daily_activity','SELECT count(*) FROM analytics.customer_churn_features','SELECT * FROM analytics.customer_churn_features ORDER BY customer_id LIMIT 2','SELECT * FROM raw.live_events ORDER BY event_id','SELECT * FROM serving.predictions ORDER BY customer_id']:
  result=conn.execute(query).fetchall();print(json.dumps({'sql':query,'result':result},default=str))
 row=conn.execute('SELECT '+','.join(FEATURES)+' FROM analytics.customer_churn_features WHERE customer_id=1').fetchone()
record={k:float(v) if hasattr(v,'as_tuple') else v for k,v in zip(FEATURES,row)}
for source in sorted((root/'data/source').glob('*.csv')):
 bronze=list((root/'data/bronze').rglob(source.name));a=hashlib.sha256(source.read_bytes()).hexdigest();assert len(bronze)==1;assert hashlib.sha256(bronze[0].read_bytes()).hexdigest()==a
 print(json.dumps({'source':source.name,'sha256':a,'bronze_unchanged':True}))
manifest=json.loads((root/'artifacts/current.json').read_text());print('model_manifest',json.dumps(manifest));run=root/'artifacts/runs'/manifest['run'];print('selected_features', (run/'feature_selection.json').read_text()); print('metrics',json.dumps(json.loads((run/'metrics.json').read_text())['heldout']))
service=ModelService(root/'artifacts');expected=service.predict(record)
p=subprocess.Popen(['/tmp/phase9b2-runtime/bin/python','-m','uvicorn','app.main:app','--host','127.0.0.1','--port','28001'],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
try:
 for _ in range(40):
  try:
   r=httpx.get('http://127.0.0.1:28001/health',timeout=2)
   if r.status_code==200:break
  except httpx.TransportError:pass
  time.sleep(.25)
 r.raise_for_status();print('GET /health',r.status_code,r.text)
 r=httpx.post('http://127.0.0.1:28001/predict',json=record,timeout=10);r.raise_for_status();assert r.json()==expected;print('POST /predict input',json.dumps(record),'response',r.text,'matches_ModelService',True)
 r=httpx.get('http://127.0.0.1:28001/predictions/recent',timeout=5);r.raise_for_status();print('GET /predictions/recent',r.text)
 os.environ['TELCO_API_BASE_URL']='http://127.0.0.1:28001'
 from streamlit.testing.v1 import AppTest
 app=AppTest.from_file(str(root/'ui/streamlit_app.py'),default_timeout=20).run()
 assert not app.exception
 print('Streamlit AppTest real API exceptions',len(app.exception),'selectboxes',len(app.selectbox),'numeric_inputs',len(app.number_input),'metrics',[m.value for m in app.metric])
 assert len(app.selectbox)+len(app.number_input)==12
 next(b for b in app.button if b.label=='Predict churn').click().run();assert not app.exception
 assert len(app.metric)>=3
 print('Streamlit real API form submit metrics',[m.value for m in app.metric])
finally:p.terminate();p.wait(timeout=15)
print('PASS actual API/Streamlit fixture verification')
