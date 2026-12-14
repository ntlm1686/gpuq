"""Run manually against your own running HTTPS service. Replaces unused login codes."""
from gpuq.https import ADDRESS,CERT
from urllib.request import Request,HTTPSHandler,ProxyHandler,build_opener
from urllib.error import HTTPError
import ssl,json,subprocess
client=build_opener(ProxyHandler({}),HTTPSHandler(context=ssl.create_default_context(cafile=str(CERT))))
def request(endpoint,data=None,key='',origin=ADDRESS,expect=200):
    req=Request(ADDRESS+'/'+endpoint,data=json.dumps(data or {}).encode(),headers={'Origin':origin,'Content-Type':'application/json','Authorization':'Bearer '+key})
    try:
        with client.open(req,timeout=10) as resp:
            assert resp.status==expect
            return json.load(resp)
    except HTTPError as e:assert e.code==expect,e.code

if __name__=='__main__':
    request('api',{'op':'status'},expect=403)
    code=subprocess.check_output(['./gpuqctl','login'],text=True).split()[-1]
    request('login',{'code':code},origin='https://example.invalid',expect=403)
    k=request('login',{'code':code})['key']
    request('login',{'code':code},expect=403)
    data=request('api',{'op':'status'},k)['data']
    print(data['user'],len(data['cards']),data['error'])
    request('logout',key=k)
    request('api',{'op':'status'},k,expect=403)
    print('HTTPS checks passed')
