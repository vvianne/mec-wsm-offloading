"""One-shot read-only API snapshots -> validated CPU -> WSM candidate.

Fixture/injected clients are always MOCK. No DNS write, watch, retry or periodic
loop is implemented. Live API reads require explicit CLI/client opt-in.
"""

from __future__ import annotations

import argparse
import copy
import hashlib
import http.client
import json
import math
import re
import ssl
import time
import urllib.error
import urllib.request
import uuid
from datetime import datetime, timezone, timedelta
from decimal import Decimal, DecimalException
from pathlib import Path
from urllib.parse import urlsplit

from . import controller as core
from .offline import fresh, timestamp, number

ROLES=('LOCAL','NEIGHBOR','CORE')
MAX_RESPONSE_BYTES=8_388_608


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def quantity_cores(value):
    """Bounded CPU quantity subset n/u/m/core, including decimal/exponent forms."""
    if not isinstance(value,str) or not re.fullmatch(r'\+?(?:[0-9]+(?:\.[0-9]+)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?[num]?',value):
        raise ValueError('CPU quantity must be a nonnegative n/u/m/core string')
    suffix=value[-1] if value[-1] in 'num' else ''
    try:
        amount=Decimal(value[:-1] if suffix else value)
        decimal=amount*{'n':Decimal('1e-9'),'u':Decimal('1e-6'),'m':Decimal('1e-3'),'':Decimal(1)}[suffix]
        result=float(decimal)
        if not math.isfinite(result) or amount!=0 and result==0:
            raise ValueError('CPU quantity overflow/underflow')
        return result
    except (DecimalException,OverflowError) as error:
        raise ValueError('invalid CPU quantity') from error


def api_paths(namespace):
    if not isinstance(namespace,str) or not re.fullmatch(r'[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?',namespace):
        raise ValueError('explicit Kubernetes namespace required')
    return {'deployments':f'/apis/apps/v1/namespaces/{namespace}/deployments',
            'replicasets':f'/apis/apps/v1/namespaces/{namespace}/replicasets',
            'pods':f'/api/v1/namespaces/{namespace}/pods',
            'metrics':f'/apis/metrics.k8s.io/v1beta1/namespaces/{namespace}/pods'}


def validate_config(config):
    fields={'schema_version','patch_enabled','namespace','max_metric_age_s',
            'max_collection_duration_s','reference_policy','sources'}
    if not isinstance(config,dict) or set(config)!=fields:
        raise ValueError('unknown/missing collector config fields; algorithm overrides prohibited')
    if type(config['schema_version']) is not int or config['schema_version']!=1 or config['patch_enabled'] is not False:
        raise ValueError('v1 config with patch_enabled=false required')
    if config['reference_policy']!='LIMIT_MATCH_ORIGINAL_PER_REPLICA':
        raise ValueError('CPU reference must preserve original per-replica1-core meaning')
    api_paths(config['namespace'])
    number(config['max_metric_age_s'],'max metric age',positive=True)
    number(config['max_collection_duration_s'],'max collection duration',positive=True)
    if not isinstance(config['sources'],dict) or set(config['sources'])!={'RAN2','RAN3'}:
        raise ValueError('exact RAN2/RAN3 source-relative configuration required')
    for source in config['sources'].values():
        if not isinstance(source,dict) or set(source)!=set(ROLES):
            raise ValueError('LOCAL/NEIGHBOR/CORE roles required')
        for destination in source.values():
            required={'status','deployment','placement','containers'}
            allowed=required|{'node_name','capacity_policy'}
            if not isinstance(destination,dict) or not required<=set(destination) or not set(destination)<=allowed:
                raise ValueError('destination collector contract mismatch')
            if destination['status'] not in ('CONFIGURED','UNVERIFIED'):
                raise ValueError('explicit topology configuration status required')
            policy=destination.get('capacity_policy','ORIGINAL_LIMIT')
            if policy not in ('ORIGINAL_LIMIT','PENDING_EXPLICIT_CAPACITY'):
                raise ValueError('capacity policy must be original limit or explicitly pending')
            if destination['status']=='CONFIGURED':
                deployment=destination['deployment']
                placement=destination['placement']
                node_name=destination.get('node_name')
                if (not isinstance(deployment,str) or not re.fullmatch(r'[a-z0-9][a-z0-9.-]{0,252}',deployment)
                        or not any(isinstance(value,str) and re.fullmatch(r'[a-z0-9][a-z0-9.-]{0,252}',value)
                                   for value in (placement,node_name))
                        or any(value is not None and (not isinstance(value,str) or not re.fullmatch(r'[a-z0-9][a-z0-9.-]{0,252}',value))
                               for value in (placement,node_name))):
                    raise ValueError('configured deployment and placement or node_name required')
                names=destination['containers']
                if (not isinstance(names,list) or not names or any(not isinstance(n,str) or not n for n in names)
                        or len(set(names))!=len(names)):
                    raise ValueError('explicit unique application container whitelist required')
            elif (destination['deployment'] is not None or destination['placement'] is not None
                  or destination.get('node_name') is not None or destination['containers']!=[]
                  or policy!='ORIGINAL_LIMIT'):
                raise ValueError('unverified role must not invent backend selector/reference')
    return config


def _json(raw):
    def unique(pairs):
        result={}
        for key,value in pairs:
            if key in result:raise ValueError('duplicate JSON key')
            result[key]=value
        return result
    def invalid(value):raise ValueError('nonfinite JSON constant')
    return json.loads(raw,object_pairs_hook=unique,parse_constant=invalid)


class RejectRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self,*args,**kwargs):
        raise ValueError('Kubernetes redirect rejected')


class ReadOnlyKubernetesClient:
    def __init__(self,namespace,api_server,token_file,ca_file,*,enable_reads=False,opener=None):
        if enable_reads is not True:
            raise ValueError('explicit enable_reads/--enable-read-only-api required')
        if not isinstance(api_server,str) or '\\' in api_server or any(ord(c)<33 or ord(c)>126 for c in api_server):
            raise ValueError('explicit HTTPS API server required')
        parsed=urlsplit(api_server)
        if (parsed.scheme!='https' or not parsed.hostname or parsed.username or parsed.password
                or parsed.query or parsed.fragment or parsed.path not in ('','/')
                or parsed.port is not None and not 1<=parsed.port<=65535):
            raise ValueError('API server must be an HTTPS origin without credentials/path/query')
        self.allowed_paths=frozenset(api_paths(namespace).values())
        self.api_server=api_server.rstrip('/')
        self.token_file=Path(token_file)
        self.live_reads=opener is None
        # Injection never falls back based on truthiness and never becomes LIVE.
        self.opener=opener if opener is not None else urllib.request.build_opener(
            urllib.request.ProxyHandler({}),RejectRedirect(),
            urllib.request.HTTPSHandler(context=ssl.create_default_context(cafile=str(ca_file))))

    def get(self,path):
        if path not in self.allowed_paths:
            raise ValueError('only four exact namespaced read-only list paths are allowed')
        token=self.token_file.read_text(encoding='utf-8').strip()
        if not token or len(token)>65536 or any(ord(c)<33 or ord(c)>126 for c in token):
            raise ValueError('invalid bearer token file')
        request=urllib.request.Request(self.api_server+path,method='GET',
            headers={'Authorization':'Bearer '+token,'Accept':'application/json'})
        try:
            with self.opener.open(request,timeout=5) as response:
                body=response.read(MAX_RESPONSE_BYTES+1)
                if len(body)>MAX_RESPONSE_BYTES:raise ValueError('API response exceeds size limit')
                return _json(body)
        except urllib.error.HTTPError as error:
            raise RuntimeError(f'Kubernetes GET HTTP {error.code}') from None
        except urllib.error.URLError as error:
            raise RuntimeError(f'Kubernetes GET failed ({type(error).__name__})') from None
        except http.client.HTTPException as error:
            raise RuntimeError(f'incomplete/invalid Kubernetes HTTP response ({type(error).__name__})') from None


class FixtureAPI:
    """Synthetic envelopes only; cannot confer live provenance."""
    def __init__(self,responses):
        self.responses=copy.deepcopy(responses)
        self.calls=[]

    def get(self,path):
        self.calls.append(path)
        value=self.responses[path]
        if isinstance(value,Exception):raise value
        return copy.deepcopy(value)


def _list(payload,kind,namespace):
    generic=isinstance(payload,dict) and payload.get('kind')=='List'
    item_kind={'DeploymentList':'Deployment','ReplicaSetList':'ReplicaSet','PodList':'Pod'}.get(kind)
    item_api_version='v1' if kind=='PodList' else 'apps/v1'
    if (not isinstance(payload,dict) or payload.get('kind')!=kind and not (generic and item_kind)
            or generic and payload.get('apiVersion')!='v1'
            or not isinstance(payload.get('metadata'),dict)
            or payload['metadata'].get('continue') not in (None,'')
            or not isinstance(payload.get('items'),list)):
        raise ValueError(f'incomplete/malformed/paginated {kind}')
    seen=set();uids=set()
    for item in payload['items']:
        if generic and (item.get('kind')!=item_kind or item.get('apiVersion')!=item_api_version):
            raise ValueError(f'generic List contains wrong {item_kind} kind/apiVersion')
        meta=item['metadata']
        if meta.get('namespace')!=namespace or not isinstance(meta.get('name'),str) or not meta['name']:
            raise ValueError('resource namespace/name mismatch')
        if meta['name'] in seen:raise ValueError('duplicate namespaced resource')
        seen.add(meta['name'])
        if kind!='PodMetricsList' and (not isinstance(meta.get('uid'),str) or not meta['uid']):
            raise ValueError('inventory UID missing')
        if kind!='PodMetricsList':
            if meta['uid'] in uids:raise ValueError('duplicate inventory UID')
            uids.add(meta['uid'])
    return payload['items']


def _inventory_digest(items):
    projected=copy.deepcopy(items)
    for item in projected:item['metadata'].pop('resourceVersion',None)
    projected.sort(key=lambda item:item['metadata']['name'])
    return hashlib.sha256(json.dumps(projected,sort_keys=True,allow_nan=False).encode()).hexdigest()


def _owner(meta,kind):
    owners=[o for o in meta.get('ownerReferences',[]) if o.get('controller') is True]
    if len(owners)>1:raise ValueError('multiple controlling owners')
    if not owners or owners[0].get('kind')!=kind:return None
    return owners[0].get('uid')


def _window(value):
    pattern=r'(?:[0-9]+(?:\.[0-9]+)?(?:ns|us|ms|s|m|h))+'
    if not isinstance(value,str) or not re.fullmatch(pattern,value):
        raise ValueError('metric window must be explicit positive Kubernetes duration')
    units={'ns':1e-9,'us':1e-6,'ms':1e-3,'s':1,'m':60,'h':3600}
    return number(math.fsum(float(n)*units[u] for n,u in re.findall(r'([0-9]+(?:\.[0-9]+)?)(ns|us|ms|s|m|h)',value)),
                  'metric window',positive=True)


def _resources(containers,names,capacity_policy='ORIGINAL_LIMIT'):
    rows=[]
    for name in names:
        found=[c for c in containers if c['name']==name]
        if len(found)!=1:raise ValueError('missing/duplicate application container resource reference')
        resources=found[0].get('resources',{})
        limit_quantity=resources.get('limits',{}).get('cpu')
        request_quantity=resources.get('requests',{}).get('cpu')
        if limit_quantity is None and capacity_policy=='ORIGINAL_LIMIT':
            raise ValueError('CPU limit missing; original capacity reference unavailable')
        limit=quantity_cores(limit_quantity) if limit_quantity is not None else None
        request=quantity_cores(request_quantity) if request_quantity is not None else None
        if limit is not None and (limit<=0 or request is not None and request>limit):
            raise ValueError('zero CPU limit or requests exceed limit')
        rows.append({'name':name,'limit_quantity':limit_quantity,'limit_cores':limit,
                     'request_quantity':request_quantity,'request_cores':request})
    if capacity_policy=='ORIGINAL_LIMIT' and math.fsum(r['limit_cores'] for r in rows)!=core.CPU_LIMIT:
        raise ValueError('CPU limits do not match original1-core per-replica reference; no method change')
    return rows


def _cpu(destination,config,snapshot,now,snapshot_errors):
    row={'valid':False,'status':'INVALID','errors':[],'ratio':None,'unclipped_ratio':None,
         'used_cores':None,'denominator_cores':None,'request_cores':None,'replicas':[],
         'deployment':destination['deployment'],'desired_replicas':None,
         'placement':destination['placement'],'node_name':destination.get('node_name'),
         'capacity_policy':destination.get('capacity_policy','ORIGINAL_LIMIT'),
         'ownership_verified':False,
         'reference_policy':config['reference_policy'],'provenance':'KUBERNETES_METRICS_API'}
    if destination['status']=='UNVERIFIED':
        row.update(status='UNAVAILABLE',errors=['candidate topology UNVERIFIED'])
        return row
    if snapshot_errors:
        row.update(status='UNAVAILABLE',errors=list(snapshot_errors))
        return row
    try:
        matches=[d for d in snapshot['deployments'] if d['metadata']['name']==destination['deployment']]
        if len(matches)!=1:
            row['status']='UNAVAILABLE'
            raise ValueError('deployment unavailable')
        deployment=matches[0]
        meta=deployment['metadata'];spec=deployment['spec'];status=deployment['status']
        desired=spec['replicas'];row['desired_replicas']=desired
        if type(desired) is not int or desired<=0:raise ValueError('deployment has no valid desired replicas')
        if (meta.get('deletionTimestamp') is not None or type(meta.get('generation')) is not int
                or status.get('observedGeneration')!=meta['generation']
                or any(type(status.get(k)) is not int or status[k]!=desired for k in
                       ('replicas','updatedReplicas','readyReplicas','availableReplicas'))):
            raise ValueError('deployment rollout/readiness/replica snapshot incomplete')
        selector=spec['selector']
        if selector.get('matchExpressions') or not isinstance(selector.get('matchLabels'),dict) or not selector['matchLabels']:
            raise ValueError('explicit matchLabels selector required; expressions not supported')
        labels=selector['matchLabels']
        template=spec['template']
        if (destination['placement'] is not None
                and template['metadata']['labels'].get('placement')!=destination['placement']):
            raise ValueError('deployment placement mismatch')
        policy=row['capacity_policy']
        references=_resources(template['spec']['containers'],destination['containers'],policy)
        rs={r['metadata']['uid']:r for r in snapshot['replicasets']}
        selected=[]
        for pod in snapshot['pods']:
            pm=pod['metadata'];rs_uid=_owner(pm,'ReplicaSet')
            owned=rs_uid in rs and _owner(rs[rs_uid]['metadata'],'Deployment')==meta['uid']
            labeled=all(pm.get('labels',{}).get(k)==v for k,v in labels.items())
            if not owned and not labeled:continue
            if not owned:raise ValueError('matching pod has unverified deployment/ReplicaSet ownership')
            if rs[rs_uid]['metadata'].get('deletionTimestamp') is not None:
                raise ValueError('owning ReplicaSet is terminating')
            if (not labeled or destination['placement'] is not None
                    and pm.get('labels',{}).get('placement')!=destination['placement']):
                raise ValueError('owned pod placement/selector mismatch')
            selected.append(pod)
        if len(selected)!=desired:raise ValueError('owned pod count does not match ALL desired replicas')
        if len({p['metadata']['uid'] for p in selected})!=desired:raise ValueError('duplicate pod UID')
        row['ownership_verified']=True
        for pod in sorted(selected,key=lambda p:p['metadata']['name']):
            pm=pod['metadata'];pod_status=pod['status']
            raw={'pod_name':pm['name'],'pod_uid':pm['uid'],'containers':[],'valid':False}
            row['replicas'].append(raw)
            if (pm.get('deletionTimestamp') is not None or pod_status.get('phase')!='Running'
                    or not any(c.get('type')=='Ready' and c.get('status')=='True' for c in pod_status.get('conditions',[]))):
                raise ValueError('owned replica unready/terminating/not Running')
            if row['node_name'] is not None and pod['spec'].get('nodeName')!=row['node_name']:
                raise ValueError('owned pod nodeName mismatch')
            resources=_resources(pod['spec']['containers'],destination['containers'],policy)
            if [(r['name'],r['limit_cores']) for r in resources]!=[(r['name'],r['limit_cores']) for r in references]:
                raise ValueError('pod and deployment CPU limits disagree')
            metrics=[m for m in snapshot['metrics'] if m['metadata']['name']==pm['name']]
            if len(metrics)!=1:raise ValueError('missing/duplicate replica CPU metric')
            metric=metrics[0]
            if metric['metadata'].get('uid',pm['uid'])!=pm['uid']:raise ValueError('metric pod UID mismatch')
            age=fresh(metric['timestamp'],now,config['max_metric_age_s'])
            window=_window(metric['window'])
            if timestamp(metric['timestamp'])-timedelta(seconds=window)<timestamp(pm['creationTimestamp']):
                raise ValueError('metric window predates current pod identity')
            for reference in resources:
                found=[c for c in metric['containers'] if c['name']==reference['name']]
                if len(found)!=1:raise ValueError('missing/duplicate application CPU metric')
                quantity=found[0]['usage']['cpu']
                diagnostic={**reference,'usage_quantity':quantity,'used_cores':None}
                raw['containers'].append(diagnostic)
                diagnostic['used_cores']=quantity_cores(quantity)
            raw.update(valid=True,metric_timestamp_utc=metric['timestamp'],age_s=age,window_s=window,
                       used_cores=math.fsum(c['used_cores'] for c in raw['containers']),
                       reference_cores=(math.fsum(c['limit_cores'] for c in raw['containers'])
                                        if all(c['limit_cores'] is not None for c in raw['containers']) else None),
                       request_cores=(math.fsum(c['request_cores'] for c in raw['containers'])
                                      if all(c['request_cores'] is not None for c in raw['containers']) else None))
        total=math.fsum(r['used_cores'] for r in row['replicas'])
        requests=(math.fsum(r['request_cores'] for r in row['replicas'])
                  if all(r['request_cores'] is not None for r in row['replicas']) else None)
        if policy=='PENDING_EXPLICIT_CAPACITY':
            row.update(status='CAPACITY_UNRESOLVED',used_cores=total,request_cores=requests,
                       errors=['capacity policy pending methodological decision; no CPU ratio'])
            return row
        denominator=math.fsum(r['reference_cores'] for r in row['replicas'])
        ratio=total/denominator
        row.update(valid=True,status='VALID',used_cores=total,denominator_cores=denominator,
                   request_cores=requests,
                   ratio=min(ratio,1.0),unclipped_ratio=ratio)
    except (KeyError,TypeError,ValueError,OverflowError,AttributeError,ZeroDivisionError) as error:
        row['errors'].append(f'{type(error).__name__}: {error}')
    return row


def _latency(payload,source_site,destination,role,now,max_age,*,origin='MOCK',require_health=False):
    result={'valid':False,'value_ms':None,'errors':['latency unavailable; not inferred from CPU or historical smoke test']}
    if payload is None:return result
    try:
        if payload.get('data_origin')!=origin or payload.get('source_site')!=source_site:
            raise ValueError('latency provenance/source mismatch')
        fresh(payload['timestamp_utc'],now,max_age)
        sample=payload['latency'][role]
        if sample.get('valid') is not True or sample.get('deployment')!=destination['deployment']:
            raise ValueError('latency destination/validity mismatch')
        if type(sample.get('sample_count')) is not int or sample['sample_count']<=0:
            raise ValueError('latency sample count unavailable')
        if require_health and (payload.get('probe_kind')!='HTTP_HEALTH'
                               or sample.get('probe_kind')!='HTTP_HEALTH'
                               or not sample.get('service_ip')):
            raise ValueError('explicit HTTP_HEALTH backend/source provenance required')
        result.update(valid=True,value_ms=number(sample['median_ms'],'latency median'),errors=[],
                      probe_kind=sample.get('probe_kind'),service_ip=sample.get('service_ip'),
                      sample_count=sample['sample_count'])
    except (KeyError,TypeError,ValueError,AttributeError) as error:
        result['errors']=[str(error)]
    return result


def collect_once(config,client,*,source_site,profile,now=None,latency_payload=None,latency_collector=None):
    validate_config(config)
    if source_site not in config['sources'] or profile not in core.PROFILES:
        raise ValueError('unknown source_site/profile')
    live=isinstance(client,ReadOnlyKubernetesClient) and client.live_reads
    if live and (now is not None or latency_payload is not None):
        raise ValueError('live reads cannot use fixture evaluation time or injected MOCK latency')
    if latency_payload is not None and latency_collector is not None:
        raise ValueError('choose fixture latency or in-window latency collector')
    if live and latency_collector is not None and getattr(latency_collector,'live_reads',False) is not True:
        raise ValueError('live API reads require a live HTTP health collector')
    started=time.perf_counter();started_utc=utc_now()
    paths=api_paths(config['namespace']);snapshot={};errors=[];reads=[];latency_errors=[]
    kinds={'deployments':'DeploymentList','replicasets':'ReplicaSetList','pods':'PodList','metrics':'PodMetricsList'}
    for key in ('deployments','replicasets','pods','metrics','deployments','pods'):
        try:
            payload=client.get(paths[key])
            items=_list(payload,kinds[key],config['namespace'])
            if key in snapshot:
                if _inventory_digest(items)!=_inventory_digest(snapshot[key]):
                    raise ValueError(f'{key} inventory changed during collection')
            else:snapshot[key]=items
            reads.append({'resource':key,'path':paths[key],'success':True,'observed_at_utc':utc_now()})
        except (KeyError,TypeError,ValueError,RuntimeError,OSError,AttributeError) as error:
            message=f'{key}: {type(error).__name__}: {error}'
            errors.append(message)
            reads.append({'resource':key,'path':paths[key],'success':False,'error':message})
        if key=='metrics' and latency_collector is not None:
            if errors:
                latency_errors.append('CPU inventory incomplete before HTTP health probe')
            else:
                try:
                    latency_payload=latency_collector(snapshot,config,source_site)
                except (KeyError,TypeError,ValueError,RuntimeError,OSError,AttributeError) as error:
                    latency_errors.append(f'{type(error).__name__}: {error}')
    elapsed=time.perf_counter()-started
    if elapsed>config['max_collection_duration_s']:errors.append('collection duration exceeds consistency limit')
    evaluated=utc_now() if now is None else now
    timestamp(evaluated)
    candidates={}
    for role,destination in config['sources'][source_site].items():
        cpu=_cpu(destination,config,snapshot,evaluated,errors)
        latency=_latency(latency_payload,source_site,destination,role,evaluated,config['max_metric_age_s'],
                         origin='HTTP_HEALTH_LIVE' if live and latency_collector is not None else 'MOCK',
                         require_health=latency_collector is not None)
        candidates[role]={'topology_status':destination['status'],'cpu':cpu,'latency':latency,
                          'eligible':destination['status']=='CONFIGURED' and cpu['valid'] and latency['valid']}
    row={'schema_version':1,'event_type':'KUBERNETES_CPU_ONE_SHOT','decision_id':uuid.uuid4().hex,
         'timestamp_utc':utc_now(),'evaluation_timestamp_utc':evaluated,
         'collection_started_at_utc':started_utc,'collection_elapsed_ms':elapsed*1000,
         'provenance':'KUBERNETES_METRICS_API','data_origin':'KUBERNETES_METRICS_API' if live else 'MOCK',
         'api_server':client.api_server if live else None,
         'source_site':source_site,'service_profile':profile,'namespace':config['namespace'],
         'snapshot_valid':not errors,'snapshot_errors':errors,'api_reads':reads,
         'latency_errors':latency_errors,
         'latency_provenance':latency_payload.get('data_origin') if isinstance(latency_payload,dict) else None,
         'latency_probe_kind':latency_payload.get('probe_kind') if isinstance(latency_payload,dict) else None,
         'latency_source_ip':latency_payload.get('source_ip') if isinstance(latency_payload,dict) else None,
         'latency_source_hostname':latency_payload.get('source_hostname') if isinstance(latency_payload,dict) else None,
         'latency_samples':latency_payload.get('samples') if isinstance(latency_payload,dict) else None,
         'latency_identity':latency_payload.get('identity') if isinstance(latency_payload,dict) else None,
         'latency_identity_inventory_digest':latency_payload.get('identity_inventory_digest') if isinstance(latency_payload,dict) else None,
         'candidates':candidates,'availability_policy':'REQUIRE_ALL_THREE_VALID',
         'status':'BLOCKED','reasons':[f'{r}: CPU {c["cpu"]["status"]}; latency {"VALID" if c["latency"]["valid"] else "UNAVAILABLE"}; topology {c["topology_status"]}'
                                       for r,c in candidates.items() if not c['eligible']],
         'selected_destination':None,'actual_destination':None,'selected_cost':None,'costs':{},'graph':{},
         'algorithm':'controller.controller.calculate','ed_algorithm_executed':False,
         'patch_enabled':False,'dns_update_applied':False,'stabilized_route_decision':False,
         'periodic_controller_executed':False,'profile_weights':core.PROFILE_WEIGHTS[profile],
         'active_profile':profile,'w_comm':core.weights_for_profile(profile)['latency'],
         'w_comp':core.weights_for_profile(profile)['cpu'],'weight_config_id':core.WEIGHT_CONFIG_ID,
         'latency_reference_ms':core.LAT_REF,'original_cpu_reference_cores_per_replica':core.CPU_LIMIT,
         'controller_source_sha256':hashlib.sha256(Path(core.__file__).read_bytes()).hexdigest()}
    if all(c['eligible'] for c in candidates.values()):
        cpu=core.update_ewma(None,{r:c['cpu']['ratio'] for r,c in candidates.items()})
        latency=core.update_ewma(None,{r:c['latency']['value_ms'] for r,c in candidates.items()})
        selected,cost,costs=core.calculate(profile,cpu,latency,graph_out=row['graph'])
        row.update(status='CANDIDATE_ONLY',selected_destination=selected,selected_cost=cost,
                   costs=costs,ed_algorithm_executed=True)
    return row


def main(argv=None):
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--config',type=Path,required=True)
    mode=parser.add_mutually_exclusive_group(required=True)
    mode.add_argument('--fixture',type=Path)
    mode.add_argument('--live',action='store_true')
    parser.add_argument('--enable-read-only-api',action='store_true')
    parser.add_argument('--api-server')
    parser.add_argument('--token-file',type=Path)
    parser.add_argument('--ca-file',type=Path)
    parser.add_argument('--source-site',choices=('RAN2','RAN3'),required=True)
    parser.add_argument('--profile',choices=core.PROFILES,required=True)
    parser.add_argument('--output',type=Path)
    args=parser.parse_args(argv)
    try:
        config_bytes=args.config.read_bytes()
        config=validate_config(_json(config_bytes))
        if args.output and args.output.exists():raise ValueError('output exists; refusing another collection')
        if args.fixture:
            if args.enable_read_only_api or any(v is not None for v in (args.api_server,args.token_file,args.ca_file)):
                raise ValueError('fixture mode cannot accept live network/credential flags')
            raw=args.fixture.read_bytes();fixture=_json(raw)
            if fixture.get('data_origin')!='MOCK':raise ValueError('fixture must be explicitly MOCK; historical snapshots are not LIVE')
            client=FixtureAPI(fixture['responses'])
            row=collect_once(config,client,source_site=args.source_site,profile=args.profile,
                             now=fixture['evaluation_timestamp_utc'])
            row['fixture_sha256']=hashlib.sha256(raw).hexdigest()
        else:
            if not args.enable_read_only_api or any(v is None for v in (args.api_server,args.token_file,args.ca_file)):
                raise ValueError('--live requires --enable-read-only-api, HTTPS API server, token file and CA file')
            client=ReadOnlyKubernetesClient(config['namespace'],args.api_server,args.token_file,args.ca_file,enable_reads=True)
            row=collect_once(config,client,source_site=args.source_site,profile=args.profile)
        row['config_sha256']=hashlib.sha256(config_bytes).hexdigest()
        serialized=json.dumps(row,sort_keys=True,allow_nan=False)+'\n'
        if args.output:
            args.output.parent.mkdir(parents=True,exist_ok=True)
            with args.output.open('x',encoding='utf-8',newline='\n') as stream:stream.write(serialized)
        else:print(serialized,end='')
        return 0
    except (OSError,ValueError,KeyError,TypeError) as error:
        parser.exit(2,f'error: {error}\n')


if __name__=='__main__':
    raise SystemExit(main())
