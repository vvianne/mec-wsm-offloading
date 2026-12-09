"""Finite fixture replay of controller.calculate/stabilize; no network operations."""

from __future__ import annotations

import argparse
import copy
import hashlib
import ipaddress
import json
import math
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlsplit

from . import controller as core

ROLES = ('LOCAL', 'NEIGHBOR', 'CORE')
SOURCES = ('RAN2', 'RAN3')


def number(value, name, *, positive=False):
    if type(value) not in (int, float) or not 0 <= value < float('inf') or positive and value == 0:
        raise ValueError(f'{name} must be a finite nonnegative number')
    return float(value)


def timestamp(value):
    if not isinstance(value, str):
        raise ValueError('timezone-aware timestamp required')
    result = datetime.fromisoformat(value.replace('Z', '+00:00'))
    if result.tzinfo is None:
        raise ValueError('timestamp timezone is missing')
    return result


def fresh(value, now, max_age):
    age = (timestamp(now) - timestamp(value)).total_seconds()
    if not 0 <= age <= max_age:
        raise ValueError('metric stale or from the future')
    return age


def validate_config(config):
    allowed = {'schema_version','data_origin','patch_enabled','namespace','app_selector',
               'placement_label','cpu_reference_cores_per_replica','max_metric_age_s','sources','backends'}
    if not isinstance(config, dict) or type(config.get('schema_version')) is not int:
        raise ValueError('controller config requires explicit schema_version')
    version = config['schema_version']
    expected = allowed if version == 1 else allowed | {'topology_mode','cpu_reference_basis','cpu_reference_method_id'}
    if version not in (1, 2) or set(config) != expected:
        raise ValueError('controller config fields missing/unknown; algorithm constants are not overrides')
    if config['patch_enabled'] is not False or config['data_origin'] not in ('MOCK','DRY_RUN'):
        raise ValueError('offline patch_enabled=false and MOCK/DRY_RUN required')
    if version == 1:
        if config['placement_label'] != 'placement':
            raise ValueError('legacy placement label required; no variant fallback')
        if number(config['cpu_reference_cores_per_replica'], 'CPU reference', positive=True) != core.CPU_LIMIT:
            raise ValueError('preserve original CPU_LIMIT reference in legacy v1')
    else:
        if (config['topology_mode'] != 'SOURCE_RELATIVE_RESEARCH'
                or config['placement_label'] != 'variant'
                or config['cpu_reference_cores_per_replica'] is not None
                or config['cpu_reference_basis'] not in ('POD_LIMIT','APPROVED_BENCHMARK',
                                                          'PROVISIONAL_ENGINEERING_REFERENCE')):
            raise ValueError('research v2 requires source-relative variant mapping and explicit per-backend CPU basis')
        method=config['cpu_reference_method_id']
        if (config['cpu_reference_basis']=='POD_LIMIT' and method is not None
                or config['cpu_reference_basis'] in ('APPROVED_BENCHMARK','PROVISIONAL_ENGINEERING_REFERENCE')
                and (not isinstance(method,str) or not method.strip())):
            raise ValueError('benchmark CPU reference requires explicit method identity')
    number(config['max_metric_age_s'], 'max metric age', positive=True)
    if config['namespace'] is not None and (not isinstance(config['namespace'],str) or not config['namespace']):
        raise ValueError('namespace must be explicit or null for unresolved draft')
    if (not isinstance(config['app_selector'],dict) or not config['app_selector']
            or any(not isinstance(k,str) or not isinstance(v,str) or not k or not v
                   for k,v in config['app_selector'].items())):
        raise ValueError('app_selector must be explicit label strings')
    if 'variant' in config['app_selector']:
        raise ValueError('variant label is not supported in the new contract')
    if not isinstance(config['backends'],dict):
        raise ValueError('backends must be an object')
    for key, backend in config['backends'].items():
        if (not isinstance(key,str) or not key or not isinstance(backend,dict)
                or not {'placement','containers','expected_replicas'} <= set(backend)
                or not set(backend) <= {'placement','containers','expected_replicas','cpu_reference_cores_per_replica',
                                        'cpu_reference_evidence'}
                or not isinstance(backend['placement'],str) or not backend['placement']
                or not isinstance(backend['containers'],list) or not backend['containers']
                or any(not isinstance(c,str) or not c for c in backend['containers'])
                or len(set(backend['containers'])) != len(backend['containers'])
                or type(backend['expected_replicas']) is not int or backend['expected_replicas'] <= 0):
            raise ValueError('backend requires placement, container whitelist and expected replica count')
        if ('cpu_reference_cores_per_replica' in backend
                and backend['cpu_reference_cores_per_replica'] is not None):
            number(backend['cpu_reference_cores_per_replica'], 'backend CPU reference cores', positive=True)
        if version == 1 and backend.get('cpu_reference_cores_per_replica', core.CPU_LIMIT) is None:
            raise ValueError('legacy backend CPU reference cannot be null')
        if version == 1 and 'cpu_reference_evidence' in backend:
            raise ValueError('legacy backend evidence field is unsupported')
        if version == 2:
            evidence=backend.get('cpu_reference_evidence')
            reference=backend.get('cpu_reference_cores_per_replica')
            if (config['cpu_reference_basis']=='POD_LIMIT' and evidence is not None
                    or config['cpu_reference_basis'] in ('APPROVED_BENCHMARK','PROVISIONAL_ENGINEERING_REFERENCE') and reference is not None
                    and (not isinstance(evidence,str) or not evidence.strip())):
                raise ValueError('benchmark backend reference requires explicit evidence')
    if not isinstance(config['sources'],dict) or set(config['sources']) != set(SOURCES):
        raise ValueError('source configuration must contain exactly RAN2/RAN3')
    for source in config['sources'].values():
        if not isinstance(source,dict) or set(source) != {'resolver_source_key','latency_probe_url','routing_paths','destinations'}:
            raise ValueError('source configuration contract mismatch')
        key = source['resolver_source_key']
        if key is not None and (not isinstance(key,str) or ipaddress.IPv4Network(key).prefixlen != 32):
            raise ValueError('resolver key must be verified IPv4 /32 or null; never inferred from UE IP')
        url = source['latency_probe_url']
        if url is not None:
            parsed = urlsplit(url)
            if (parsed.scheme not in ('http','https') or not parsed.hostname or parsed.username
                    or parsed.password or parsed.fragment or any(ord(c)<33 for c in url)):
                raise ValueError('invalid configurable probe URL')
        if not isinstance(source['routing_paths'],dict) or set(source['routing_paths']) != set(core.PROFILES):
            raise ValueError('routing_paths must cover original profiles')
        if any(p is not None and (not isinstance(p,str) or not p.startswith('/api/v1/namespaces/'))
               for p in source['routing_paths'].values()):
            raise ValueError('routing paths must be Kubernetes data paths or null; never accessed offline')
        if not isinstance(source['destinations'],dict) or set(source['destinations']) != set(ROLES):
            raise ValueError('source-relative LOCAL/NEIGHBOR/CORE mapping required')
        for destination in source['destinations'].values():
            if (not isinstance(destination,dict) or set(destination) != {'status','backend_id','backend_ip'}
                    or destination['status'] not in ('UNVERIFIED','VERIFIED','FIXTURE_ONLY')):
                raise ValueError('destination requires explicit verification status')
            if destination['status'] == 'FIXTURE_ONLY' and config['data_origin'] != 'MOCK':
                raise ValueError('fixture topology requires MOCK provenance')
            if destination['backend_id'] is not None and destination['backend_id'] not in config['backends']:
                raise ValueError('unknown configured backend ID')
            if destination['backend_ip'] is not None:
                ipaddress.IPv4Address(destination['backend_ip'])
            if version == 2 and destination['backend_id'] is None:
                raise ValueError('research destination backend identity required even when unverified')
            if (version == 2 and destination['status'] != 'UNVERIFIED'
                    and destination['backend_ip'] is None):
                raise ValueError('verified research destination requires service IP')
    if version == 2:
        a = config['sources']['RAN2']['destinations']
        b = config['sources']['RAN3']['destinations']
        if (len({a[r]['backend_id'] for r in ROLES}) != 3
                or a['LOCAL']['backend_id'] != b['NEIGHBOR']['backend_id']
                or a['NEIGHBOR']['backend_id'] != b['LOCAL']['backend_id']
                or a['CORE']['backend_id'] != b['CORE']['backend_id']
                or a['LOCAL']['backend_ip'] != b['NEIGHBOR']['backend_ip']
                or a['NEIGHBOR']['backend_ip'] != b['LOCAL']['backend_ip']
                or a['CORE']['backend_ip'] != b['CORE']['backend_ip']
                or len({config['backends'][a[r]['backend_id']]['placement'] for r in ROLES}) != 3):
            raise ValueError('research RAN2/RAN3 source-relative inverse mapping required')
    return config


def unavailable(reason, **fields):
    return {'valid':False,'value':None,'reason':str(reason),**fields}


def cpu_metrics_for_source(config, source_site, pods, metrics, now):
    """Join namespaced pod inventory and PodMetrics, never last-pod overwrite.

    All expected replicas and whitelisted containers must be present. Original
    CPU_LIMIT remains a 1-core reference, not discovered CPU limits or node load.
    An explicit backend reference overrides only offline normalization; it is
    CPU cores per application replica, not requests/s or a discovered CPU limit.
    """
    result = {}
    for role, destination in config['sources'][source_site]['destinations'].items():
        total = None
        backend = config['backends'].get(destination['backend_id'])
        try:
            if backend is None or config['namespace'] is None:
                raise ValueError('backend selector/namespace unresolved')
            selected=[]
            for pod in pods['items']:
                meta=pod['metadata']
                labels=meta.get('labels',{})
                if (meta.get('namespace') == config['namespace']
                        and all(labels.get(k)==v for k,v in config['app_selector'].items())
                        and labels.get(config['placement_label']) == backend['placement']):
                    selected.append(pod)
            if len(selected) != backend['expected_replicas']:
                raise ValueError('expected replica inventory count mismatch')
            usages=[]
            rows=[]
            keys=set()
            for pod in sorted(selected,key=lambda p:p['metadata']['name']):
                meta=pod['metadata']
                key=(meta['namespace'],meta['name'])
                if key in keys or not meta.get('uid'):
                    raise ValueError('duplicate pod or missing UID')
                keys.add(key)
                if (meta.get('deletionTimestamp') is not None or pod['status'].get('phase') != 'Running'
                        or not any(c.get('type')=='Ready' and c.get('status')=='True'
                                   for c in pod['status'].get('conditions',[]))):
                    raise ValueError('expected pod not Ready/Running')
                matches=[m for m in metrics['items'] if (m['metadata'].get('namespace'),m['metadata'].get('name'))==key]
                if len(matches)!=1:
                    raise ValueError('missing/duplicate pod CPU metric')
                metric=matches[0]
                age=fresh(metric['timestamp'],now,config['max_metric_age_s'])
                window=metric['window']
                if not isinstance(window,str) or not window.endswith('s'):
                    raise ValueError('CPU window must be explicit seconds')
                number(float(window[:-1]),'CPU window',positive=True)
                used=[]
                for container in backend['containers']:
                    found=[c for c in metric['containers'] if c['name']==container]
                    if len(found)!=1:
                        raise ValueError('missing/duplicate application container CPU')
                    quantity=found[0]['usage']['cpu']
                    if not isinstance(quantity,str) or not quantity:
                        raise ValueError('CPU quantity must be a Kubernetes quantity string')
                    used.append(number(core.cpu_cores(quantity),'CPU cores'))
                cores=math.fsum(used)
                usages.append(cores)
                rows.append({'pod_name':meta['name'],'pod_uid':meta['uid'],'used_cores':cores,
                             'timestamp_utc':metric['timestamp'],'window':window,'age_s':age})
            total=math.fsum(usages)
            reference=backend.get('cpu_reference_cores_per_replica',
                                  core.CPU_LIMIT if config['schema_version']==1 else None)
            if config['schema_version']==2:
                if reference is None:
                    raise ValueError('approved CPU reference unavailable')
                if config['cpu_reference_basis']=='POD_LIMIT':
                    for pod in selected:
                        limits=[]
                        for name in backend['containers']:
                            container=next(c for c in pod['spec']['containers'] if c['name']==name)
                            quantity=container['resources']['limits']['cpu']
                            limits.append(number(core.cpu_cores(quantity),'Pod CPU limit',positive=True))
                        if not math.isclose(math.fsum(limits),reference,rel_tol=0,abs_tol=1e-12):
                            raise ValueError('Pod CPU limit and approved reference mismatch')
            denominator=number(backend['expected_replicas']*reference,'CPU denominator',positive=True)
            ratio=total/denominator
            result[role]={'valid':True,'value':min(ratio,1.0),'reason':None,'unit':'ratio',
                          'used_cores':total,'denominator_cores':denominator,'unclipped_ratio':ratio,
                          'aggregation':'SUM_APP_CORES_OVER_REPLICA_REFERENCE_CORES',
                          'reference_cores_per_replica':reference,
                          'reference_policy':config['cpu_reference_basis'] if config['schema_version']==2 else
                                             ('EXPLICIT_BACKEND_CPU_REFERENCE' if 'cpu_reference_cores_per_replica' in backend
                                              else 'ORIGINAL_CPU_LIMIT'),
                          'reference_method_id':config['cpu_reference_method_id'] if config['schema_version']==2 else None,
                          'reference_evidence':backend.get('cpu_reference_evidence'),
                          'replicas':rows,'expected_replicas':backend['expected_replicas']}
        except (KeyError,TypeError,ValueError,OverflowError,AttributeError) as error:
            result[role]=unavailable(error,unit='ratio',used_cores=total,denominator_cores=None)
    return result


def endpoint_metrics_for_source(config, source_site, pods, evidence, now):
    result={}
    for role,destination in config['sources'][source_site]['destinations'].items():
        try:
            backend_id=destination['backend_id']
            backend=config['backends'][backend_id]
            item=evidence[backend_id]
            if set(item)!={'timestamp_utc','service_ip','ready_pod_uids'}:
                raise ValueError('EndpointSlice evidence fields invalid')
            fresh(item['timestamp_utc'],now,config['max_metric_age_s'])
            if item['service_ip']!=destination['backend_ip']:
                raise ValueError('service IP mismatch')
            selected={p['metadata']['uid'] for p in pods['items']
                      if all(p['metadata']['labels'].get(k)==v for k,v in config['app_selector'].items())
                      and p['metadata']['labels'].get(config['placement_label'])==backend['placement']}
            ready=item['ready_pod_uids']
            if (not isinstance(ready,list) or len(ready)!=backend['expected_replicas']
                    or len(set(ready))!=len(ready) or set(ready)!=selected):
                raise ValueError('ready EndpointSlice Pod UIDs do not match expected replicas')
            result[role]={'valid':True,'reason':None,'ready_pod_uids':ready}
        except (KeyError,TypeError,ValueError,AttributeError) as error:
            result[role]={'valid':False,'reason':str(error),'ready_pod_uids':[]}
    return result


def latency_metrics_for_source(config, source_site, payload, now):
    result={}
    for role,destination in config['sources'][source_site]['destinations'].items():
        try:
            if payload['source_site'] != source_site:
                raise ValueError('latency source_site mismatch')
            age=fresh(payload['timestamp_utc'],now,config['max_metric_age_s'])
            sample=payload['latency'][role]
            if not isinstance(sample,dict):
                raise ValueError('latency sample must be an object')
            if sample.get('valid') is not True or sample.get('backend_id') != destination['backend_id']:
                raise ValueError('probe invalid or backend context mismatch')
            if type(sample.get('sample_count')) is not int or sample['sample_count']<=0:
                raise ValueError('latency sample_count missing/zero')
            if sample.get('probe_kind') != 'HTTP_HEALTH':
                raise ValueError('expected explicit legacy HTTP health latency semantic')
            result[role]={'valid':True,'value':number(sample['median_ms'],'median_ms'),
                          'reason':None,'unit':'ms','timestamp_utc':payload['timestamp_utc'],
                          'age_s':age,'sample_count':sample['sample_count'],'probe_kind':sample['probe_kind']}
        except (KeyError,TypeError,ValueError,OverflowError,AttributeError) as error:
            result[role]=unavailable(error,unit='ms')
    return result


def initial_state(source_site,profile,offset_s,*,last_switch=None):
    return {'source_site':source_site,'profile':profile,'ewma_cpu':None,'ewma_latency':None,
            'last_evaluated_offset_s':None,'last_seen_offset_s':None,
            'clock_anchor_offset_s':None,'clock_anchor_timestamp_utc':None,
            'stabilization':{'pending_candidate':None,'pending_count':0,
                             'last_switch':offset_s-core.MIN_DWELL if last_switch is None else last_switch}}


def evaluate_cycle(config,cycle,*,source_site,profile,state=None):
    validate_config(config)
    if source_site not in SOURCES or profile not in core.PROFILES:
        raise ValueError('unknown source/profile; profile names retain original lower-case contract')
    now=cycle['timestamp_utc']
    timestamp(now)
    offset=number(cycle['offset_s'],'cycle offset')
    state=copy.deepcopy(state) if state is not None else initial_state(source_site,profile,offset)
    if state['source_site']!=source_site or state['profile']!=profile:
        raise ValueError('state cannot be shared across source/profile')
    if state['last_seen_offset_s'] is not None and offset<=state['last_seen_offset_s']:
        raise ValueError('cycle offsets must increase')
    if state['clock_anchor_timestamp_utc'] is None:
        state['clock_anchor_offset_s']=offset
        state['clock_anchor_timestamp_utc']=now
    elapsed_utc=(timestamp(now)-timestamp(state['clock_anchor_timestamp_utc'])).total_seconds()
    if abs(elapsed_utc-(offset-state['clock_anchor_offset_s']))>1e-6:
        raise ValueError('fixture UTC and monotonic clock elapsed times disagree')
    # Cursor advances even for unavailable cycles. Algorithm smoothing/pending/
    # last-switch state remains untouched when required metrics are unavailable.
    state['last_seen_offset_s']=offset
    cpu=core.get_cpu(config=config,source_site=source_site,pods=cycle.get('pods',{}),
                     metrics=cycle.get('cpu_metrics',{}),now=now)
    latency=core.get_latency(config=config,source_site=source_site,
                             payload=cycle.get('latency',{}).get(source_site,{}),now=now)
    endpoints=(endpoint_metrics_for_source(config,source_site,cycle.get('pods',{}),
                                          cycle.get('service_endpoints',{}),now)
               if config['schema_version']==2 else None)
    source=config['sources'][source_site]
    metrics={}
    for role,destination in source['destinations'].items():
        available=destination['status'] in ('VERIFIED','FIXTURE_ONLY') and destination['backend_id'] is not None
        metrics[role]={'backend_id':destination['backend_id'],'topology_status':destination['status'],
                       'valid':available and cpu[role]['valid'] and latency[role]['valid']
                               and (endpoints is None or endpoints[role]['valid']),
                       'cpu':cpu[role],'latency':latency[role]}
        if endpoints is not None:
            metrics[role]['endpoint']=endpoints[role]
    current=cycle.get('current_destinations',{}).get(source_site,{}).get(profile)
    if current is not None and current not in ROLES:
        raise ValueError('unknown current destination')
    row={'schema_version':1,'decision_id':core.uuid.uuid4().hex,
         'event_type':'PERIODIC_DECISION_OFFLINE','data_origin':config['data_origin'],
         'method':'EXTENDED_DIJKSTRA_OFFLINE','algorithm':'controller.controller.calculate',
         'timestamp_utc':datetime.now(timezone.utc).isoformat(),
         'metric_evaluation_timestamp_utc':now,'source_site':source_site,'service_profile':profile,
         'active_profile':profile,'w_comm':core.weights_for_profile(profile)['latency'],
         'w_comp':core.weights_for_profile(profile)['cpu'],'weight_config_id':core.WEIGHT_CONFIG_ID,
         'cycle_offset_s':offset,'clock_domain':'FIXTURE_MONOTONIC',
         'patch_enabled':False,'ed_algorithm_executed':False,'network_access_performed':False,
         'availability_policy':('REQUIRE_ALL_THREE_VALID_AND_ENDPOINTS' if endpoints is not None
                                else 'REQUIRE_ALL_THREE_VALID'),'metrics':metrics,
         'latency_probe_url':source['latency_probe_url'],
         'profile_weights':core.PROFILE_WEIGHTS[profile],'latency_reference_ms':core.LAT_REF,
         'cpu_reference_cores_per_replica':(core.CPU_LIMIT if config['schema_version']==1 else None),
         'cpu_reference_cores_by_destination':{
             role:config['backends'].get(destination['backend_id'],{}).get('cpu_reference_cores_per_replica',
                  core.CPU_LIMIT if config['schema_version']==1 else None)
             if destination['backend_id'] in config['backends'] else None
             for role,destination in source['destinations'].items()},
         'stabilization_parameters':{'ewma_alpha':core.EWMA_ALPHA,'hysteresis':core.HYSTERESIS,
                                    'confirm_cycles':core.CONFIRM_CYCLES,'min_dwell_s':core.MIN_DWELL},
         'current_destination':current,'effective_destination':current,'actual_destination':None,
         'selected_destination':None,'selected_cost':None,'costs':{},'graph':{},
         'ewma_cpu':None,'ewma_latency_ms':None,'normalized_latency':None,
         'action':'BLOCKED','reason':'unavailable_required_metrics_or_topology','improvement_ratio':None}
    if config['schema_version']==2:
        row.update(topology_mode=config['topology_mode'],cpu_reference_basis=config['cpu_reference_basis'],
                   cpu_reference_method_id=config['cpu_reference_method_id'])
    if all(m['valid'] for m in metrics.values()):
        state['ewma_cpu']=core.update_ewma(state['ewma_cpu'],{r:cpu[r]['value'] for r in ROLES})
        state['ewma_latency']=core.update_ewma(state['ewma_latency'],{r:latency[r]['value'] for r in ROLES})
        graph={}
        selected,cost,costs=core.calculate(profile,state['ewma_cpu'],state['ewma_latency'],graph_out=graph)
        row.update(ed_algorithm_executed=True,selected_destination=selected,selected_cost=cost,costs=costs,
                   graph=graph,ewma_cpu=state['ewma_cpu'],ewma_latency_ms=state['ewma_latency'],
                   normalized_latency={r:state['ewma_latency'][r]/core.LAT_REF for r in ROLES})
        try:
            action,reason,improvement=core.stabilize(current,selected,cost,costs,state['stabilization'],offset)
            row.update(action=action,reason=reason,improvement_ratio=improvement)
        except ZeroDivisionError:
            # Preserve the original undefined division; record a blocked cycle,
            # never invent an epsilon or quietly change the hysteresis equation.
            row.update(action='BLOCKED',reason='undefined_improvement_current_cost_zero')
        state['last_evaluated_offset_s']=offset
    selected=row['selected_destination']
    target=source['destinations'].get(selected,{})
    missing=[name for name,value in (('resolver_source_key',source['resolver_source_key']),
             ('routing_path',source['routing_paths'][profile]),('backend_ip',target.get('backend_ip'))) if value is None]
    row['dns_update']={'status':'PLANNED_ONLY','applied':False,'patch_enabled':False,
                       'would_change_route':row['action']=='WOULD_SWITCH','selected_destination':selected,
                       'resolver_source_key':source['resolver_source_key'],'routing_path':source['routing_paths'][profile],
                       'target_ip':target.get('backend_ip'),'missing_configuration':missing,
                       'routing_entry':f"{source['resolver_source_key']}={target['backend_ip']}" if not missing else None}
    row['state_after']=copy.deepcopy(state)
    return row,state


def main(argv=None):
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--fixture',type=Path,required=True)
    parser.add_argument('--config',type=Path,help='optional cluster draft replaces fixture config; no network access')
    parser.add_argument('--source-site',choices=SOURCES,required=True)
    parser.add_argument('--profile',choices=core.PROFILES,required=True)
    parser.add_argument('--all-cycles',action='store_true')
    parser.add_argument('--output',type=Path,help='exclusive local JSONL file; defaults to stdout')
    args=parser.parse_args(argv)
    try:
        raw=args.fixture.read_bytes()
        fixture=json.loads(raw)
        if fixture.get('data_origin')!='MOCK' or not isinstance(fixture.get('cycles'),list) or not fixture['cycles']:
            raise ValueError('explicit MOCK fixture with finite nonempty cycles required')
        config=json.loads(args.config.read_text()) if args.config else fixture['config']
        # Fixture inputs can never be reclassified as measured cluster data.
        config=copy.deepcopy(config)
        config['data_origin']='MOCK'
        state=None
        records=[]
        for cycle in fixture['cycles']:
            row,state=evaluate_cycle(config,cycle,source_site=args.source_site,profile=args.profile,state=state)
            row['fixture_sha256']=hashlib.sha256(raw).hexdigest()
            row['controller_source_sha256']=hashlib.sha256(Path(core.__file__).read_bytes()).hexdigest()
            records.append(row)
        chosen=records if args.all_cycles else records[-1:]
        serialized=''.join(json.dumps(row,sort_keys=True,allow_nan=False)+'\n' for row in chosen)
        if args.output:
            args.output.parent.mkdir(parents=True,exist_ok=True)
            with args.output.open('x',encoding='utf-8',newline='\n') as stream:
                stream.write(serialized)
        else:
            print(serialized,end='')
        return 0  # BLOCKED is an explicit valid offline decision, not a live-readiness claim.
    except (OSError,ValueError,KeyError,TypeError) as error:
        parser.exit(2,f'error: {error}\n')


if __name__=='__main__':
    raise SystemExit(main())
