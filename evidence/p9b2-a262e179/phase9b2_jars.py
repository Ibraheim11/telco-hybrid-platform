import pathlib,json,subprocess,hashlib
s=json.loads(pathlib.Path('/tmp/phase9b2-state.json').read_text());target=pathlib.Path(s['work'])/'runtime/kafka-jars';target.mkdir(exist_ok=True)
for group,name,version in [('org.apache.spark','spark-sql-kafka-0-10_2.12','3.5.3'),('org.apache.spark','spark-token-provider-kafka-0-10_2.12','3.5.3'),('org.apache.kafka','kafka-clients','3.4.1'),('org.apache.commons','commons-pool2','2.11.1')]:
 url=f'https://repo.maven.apache.org/maven2/{group.replace(".","/")}/{name}/{version}/{name}-{version}.jar';file=target/f'{name}-{version}.jar';subprocess.run(['curl','--fail','--silent','--show-error','--max-time','30',url,'-o',str(file)],check=True);print(url,hashlib.sha256(file.read_bytes()).hexdigest())
s['env']['SPARK_KAFKA_JARS_DIR']=str(target);pathlib.Path('/tmp/phase9b2-state.json').write_text(json.dumps(s))
