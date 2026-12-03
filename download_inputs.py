"""Download TLC files and weather reference on a local PC; upload to the raw_tlc volume."""
import argparse,csv,json
from datetime import date,datetime,timezone
from pathlib import Path
import requests
BASE='https://d37ci6vzurychx.cloudfront.net/'
def download(url,path):
    if path.exists() and path.stat().st_size>8: return
    tmp=path.with_suffix('.part')
    try:
        with requests.get(url,stream=True,timeout=(20,180)) as r:
            r.raise_for_status()
            with tmp.open('wb') as f:
                for b in r.iter_content(2**20): f.write(b)
        if path.suffix=='.parquet':
            with tmp.open('rb') as f:
                assert f.read(4)==b'PAR1'; f.seek(-4,2); assert f.read(4)==b'PAR1'
        tmp.replace(path)
    finally:
        if tmp.exists(): tmp.unlink()
def main():
    p=argparse.ArgumentParser(); p.add_argument('--start',default='2025-01'); p.add_argument('--end',default='2025-03'); p.add_argument('--out',default='phase3_inputs'); p.add_argument('--reference-only',action='store_true'); a=p.parse_args()
    out=Path(a.out); out.mkdir(parents=True,exist_ok=True)
    download(BASE+'misc/taxi_zone_lookup.csv',out/'taxi_zone_lookup.csv')
    params={'latitude':40.7812,'longitude':-73.9665,'start_date':'2019-01-31','end_date':'2025-12-31','daily':'temperature_2m_mean,precipitation_sum','timezone':'America/New_York'}
    url='https://archive-api.open-meteo.com/v1/archive'; r=requests.get(url,params=params,timeout=120); r.raise_for_status(); data=r.json(); daily=data['daily']
    with (out/'nyc_weather_daily.csv').open('w',newline='',encoding='utf-8') as f:
        w=csv.writer(f); w.writerow(['date','temperature_mean_c','precipitation_mm']); w.writerows(zip(daily['time'],daily['temperature_2m_mean'],daily['precipitation_sum']))
    (out/'weather_metadata.json').write_text(json.dumps({'source_url':r.url,'retrieved_utc':datetime.now(timezone.utc).isoformat(),'metadata':{k:v for k,v in data.items() if k!='daily'}},indent=2))
    if not a.reference_only:
        x,y=date.fromisoformat(a.start+'-01'),date.fromisoformat(a.end+'-01'); assert date(2019,2,1)<=x<=y<=date(2025,12,1)
        while x<=y:
            for prefix in ['yellow_tripdata','fhvhv_tripdata']:
                name=f'{prefix}_{x:%Y-%m}.parquet'; print(name,flush=True); download(BASE+'trip-data/'+name,out/name)
            x=date(x.year+(x.month==12),x.month%12+1,1)
    print('Upload CSVs and requested Parquet files to your UC raw_tlc volume. Keep weather_metadata.json as documentation.')
if __name__=='__main__': main()
