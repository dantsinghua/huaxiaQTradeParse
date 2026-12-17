"""Real Dify client. Original images are uploaded byte-for-byte."""
import hashlib
import http.client
import json
import os
from pathlib import Path
import re
import time
import urllib.request
import urllib.error
import uuid

# M5: Dify sandbox start-up failures ("operation not permitted") and runs that end with
# data.status=failed are retried with bounded exponential backoff.
DIFY_MAX_ATTEMPTS = max(1, min(8, int(os.environ.get('HUAXIA_DIFY_MAX_ATTEMPTS') or 3)))
DIFY_RETRY_BASE_SECONDS = max(0.0, min(10.0, float(os.environ.get('HUAXIA_DIFY_RETRY_BASE_SECONDS') or 0.2)))
DIFY_RETRY_MAX_SECONDS = 8.0
_TRANSIENT_RUN_MARKERS = ('upstream connection failed', '502 bad gateway', '503 service unavailable', '504 gateway',
                          'response ended prematurely', 'incompleteread', 'incomplete read', 'connection reset',
                          'remote end closed', 'operation not permitted', 'workflow_not_succeeded')


def workflow_used_model(result, evidence):
    """工作流可在规则节点直接结束。优先使用明确的模型调用标记和 Dify 用量。"""
    invoked = (result.get('message_analysis') or {}).get('llm_invoked')
    tokens = (evidence or {}).get('total_tokens')
    if invoked is True:
        return True
    if isinstance(tokens, int) and not isinstance(tokens, bool) and tokens >= 0:
        return tokens > 0
    # 旧服务缺少用量数据时保留原兼容行为，不把未知用量当作零。
    return invoked is not False


def _retry_delay(attempt):
    return min(DIFY_RETRY_MAX_SECONDS, DIFY_RETRY_BASE_SECONDS * (2 ** attempt))


def _business_error_code(text):
    """A bare upper-case business code (e.g. INVALID_BUSINESS_INPUT) is deterministic and not retried."""
    return bool(re.fullmatch(r'\s*[A-Z][A-Z0-9_]{2,}\s*', str(text or '')))


# A succeeded run whose LLM output was not valid JSON is re-run once (the workflow input is stateless).
DIFY_MODEL_OUTPUT_RETRIES = max(0, min(3, int(os.environ.get('HUAXIA_DIFY_MODEL_OUTPUT_RETRIES') or 1)))
_MODEL_OUTPUT_INVALID_CODES = ('JSONDecodeError', 'INVALID_JSON', 'MODEL_EVENT_OBJECT_REQUIRED', 'EVENTS_INVALID')


def _model_output_invalid(outputs):
    try:
        result = json.loads(outputs.get('result_json') or '{}')
    except (TypeError, ValueError):
        return False
    issues = result.get('issues') if isinstance(result, dict) else None
    return any(isinstance(i, dict) and i.get('code') in _MODEL_OUTPUT_INVALID_CODES for i in (issues or []))

class DifyContextClient:
    def __init__(self,base_url,key_file,timeout=120):
        self.base_url=base_url.rstrip('/');self.key=Path(key_file).read_text().strip();self.timeout=timeout
        if not self.key:raise ValueError('DIFY_KEY_EMPTY')

    def _request(self,route,data,content_type='application/json'):
        request=urllib.request.Request(self.base_url+route,data=data,headers={'Authorization':'Bearer '+self.key,'Content-Type':content_type})
        with urllib.request.urlopen(request,timeout=self.timeout) as r:return json.load(r)

    def upload(self,path):
        if isinstance(path,dict):
            raw=path['bytes']
            digest=hashlib.sha256(raw).hexdigest() if isinstance(raw,bytes) else None
            if not isinstance(raw,bytes) or digest!=path['sha256']:
                raise ValueError('UPLOAD_IMAGE_IDENTITY_MISMATCH')
        else:
            raw=Path(path).read_bytes()
            digest=hashlib.sha256(raw).hexdigest()
        if raw.startswith(b'\x89PNG\r\n\x1a\n'):ext,mime='png','image/png'
        elif raw.startswith(b'\xff\xd8\xff'):ext,mime='jpg','image/jpeg'
        elif raw[:4]==b'RIFF' and raw[8:12]==b'WEBP':ext,mime='webp','image/webp'
        elif raw[:6] in (b'GIF87a',b'GIF89a'):ext,mime='gif','image/gif'
        else:raise ValueError('ORIGINAL_IMAGE_FORMAT_UNSUPPORTED')
        boundary='hx-'+uuid.uuid4().hex
        header=(f'--{boundary}\r\nContent-Disposition: form-data; name="user"\r\n\r\nhuaxia-native-context\r\n'
                f'--{boundary}\r\nContent-Disposition: form-data; name="file"; filename="original.{ext}"\r\nContent-Type: {mime}\r\n\r\n').encode()
        response=self._request('/files/upload',header+raw+f'\r\n--{boundary}--\r\n'.encode(),'multipart/form-data; boundary='+boundary)
        return {'type':'image','transfer_method':'local_file','upload_file_id':response['id']}, {'sha256':digest,'bytes':len(raw),'resized':False}

    def parse(self,message,state=None,history=None,image_paths=None,master_data=None):
        started=time.monotonic();files=[];evidence=[]
        for path in image_paths or []:
            file,proof=self.upload(path);files.append(file);evidence.append(proof)
        inputs={'message_json':json.dumps(message,ensure_ascii=False),'state_json':json.dumps(state or {},ensure_ascii=False),
                'history_json':json.dumps(history or [],ensure_ascii=False),'images':files}
        if master_data is not None:inputs['master_data_json']=json.dumps(master_data,ensure_ascii=False)
        payload=json.dumps({'inputs':inputs,'response_mode':'blocking','user':'huaxia-native-context'},ensure_ascii=False).encode()
        attempts=[]
        model_retries=DIFY_MODEL_OUTPUT_RETRIES
        attempt=0
        while True:
            try:
                body=self._request('/workflows/run',payload);data=body.get('data',{})
                if data.get('status')!='succeeded':
                    raise DifyRunError(data.get('error') or 'WORKFLOW_NOT_SUCCEEDED',body.get('workflow_run_id'),status=data.get('status'))
                attempts.append({'attempt':len(attempts)+1,'status':'succeeded','workflow_run_id':body.get('workflow_run_id') or data.get('id')})
                # A run that succeeded but whose model output could not be parsed is re-run once (stateless input).
                if model_retries>0 and _model_output_invalid(data.get('outputs') or {}):
                    model_retries-=1
                    attempts[-1]['status']='model_output_invalid';attempts[-1]['retried']=True
                    continue
                break
            except (urllib.error.HTTPError,DifyRunError,TimeoutError,urllib.error.URLError,http.client.HTTPException,ConnectionError) as exc:
                transient=(
                    (isinstance(exc,urllib.error.HTTPError) and exc.code in (502,503,504))
                    or (isinstance(exc,urllib.error.URLError) and not isinstance(exc,urllib.error.HTTPError))
                    or isinstance(exc,(http.client.IncompleteRead,http.client.RemoteDisconnected,ConnectionError))
                    or (isinstance(exc,DifyRunError) and (any(x in str(exc).lower() for x in _TRANSIENT_RUN_MARKERS)
                        or (exc.status=='failed' and not _business_error_code(str(exc)))))
                )
                attempts.append({'attempt':len(attempts)+1,'status':'failed','error_type':type(exc).__name__,'http_status':getattr(exc,'code',None),
                                 'workflow_run_id':getattr(exc,'run_id',None),'transient':transient,
                                 'server_outcome':'unknown' if isinstance(exc,(TimeoutError,urllib.error.URLError,http.client.HTTPException,ConnectionError)) and not isinstance(exc,urllib.error.HTTPError) else 'responded'})
                if not transient or attempt>=DIFY_MAX_ATTEMPTS-1:
                    exc.attempts=list(attempts)
                    exc.elapsed_seconds=time.monotonic()-started
                    raise
                time.sleep(_retry_delay(attempt))
                attempt+=1
        out=data['outputs'];result=json.loads(out['result_json']);result['state']=json.loads(out['state_json'])
        evidence={'workflow_run_id':body.get('workflow_run_id') or data.get('id'),'workflow_id':data.get('workflow_id'),
                  'workflow_status':data['status'],'dify_elapsed_seconds':data.get('elapsed_time'),'elapsed_seconds':time.monotonic()-started,
                  'created_at':data.get('created_at'),'finished_at':data.get('finished_at'),'images':evidence,'attempts':attempts}
        if 'total_tokens' in data:
            evidence['total_tokens'] = data['total_tokens']
        return result,evidence

class DifyRunError(RuntimeError):
    def __init__(self,message,run_id=None,status=None):super().__init__(message);self.run_id=run_id;self.status=status
