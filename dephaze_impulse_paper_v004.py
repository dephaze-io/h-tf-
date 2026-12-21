#!/usr/bin/env python3
"""DEPHAZE impulse paper experiment. No live endpoint. Manual start/stop.
Run in the existing project folder, with the weekly desktop closed.
"""
import importlib, importlib.util, json, math, sqlite3, sys, time, hashlib
import urllib.request, urllib.parse, urllib.error, socket, re
import threading, queue
from pathlib import Path
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo
from decimal import Decimal, ROUND_DOWN
from contextlib import closing

UTC=timezone.utc; NY=ZoneInfo('America/New_York')
SYMBOLS=('ADBE','AXP','MA','MDT','PLTR','PNC','SHOP','V')
T,A,R,V,S,K=3,.005,.0005,.0001,0.,1.
ROOT=Path('results/impulse_paper_v001')
TERMINAL={'filled','canceled','expired','rejected','done_for_day','replaced'}

def stamp(s): return datetime.fromisoformat(s.replace('Z','+00:00'))
EVENTS=queue.Queue()
STOP=threading.Event()
def log(s):
    msg=datetime.now().astimezone().strftime('%H:%M:%S')+' '+str(s)
    print(msg,flush=True); EVENTS.put(('log',msg))
def require(ok,s):
    if not ok: raise RuntimeError(s)

class Impulse:
    def __init__(self): self.reset()
    def reset(self): self.prev=None; self.direction=None; self.anchor=self.ext=None; self.at=self.et=None; self.area=self.area_ext=0.; self.metrics={}
    def update(self,t,p,held):
        direction=1 if held else -1
        if self.prev is not None and t<=self.prev[0]: return None
        if self.prev is None or t-self.prev[0]!=timedelta(minutes=1) or direction!=self.direction:
            self.reset(); self.direction=direction; self.anchor=self.ext=p; self.at=self.et=t; self.prev=(t,p); return None
        self.area+=(abs(self.prev[1]/self.anchor-1)+abs(p/self.anchor-1))/2
        if direction*(p-self.anchor)<0:
            self.anchor=self.ext=p; self.at=self.et=t; self.area=self.area_ext=0.
        if direction*(p-self.ext)>0:
            self.ext=p; self.et=t; self.area_ext=self.area
        duration=(self.et-self.at).total_seconds()/60
        amp=abs(self.ext/self.anchor-1); rev=direction*(self.ext-p)/self.ext
        rt=(t-self.et).total_seconds()/60
        slope=amp/duration if duration>0 else 0.
        k=(rev/rt)/slope if rt>0 and slope>0 else 0.
        self.prev=(t,p)
        self.metrics=dict(K=k,Z=(k-1)/(k+1),amp=amp,duration=duration,rev=rev)
        if duration>=T and amp>=A and rev>=R and slope>=V and self.area_ext>=S and k>=K:
            return {'side':'sell' if held else 'buy','K':k,'Z':(k-1)/(k+1),'amp':amp,'duration':duration,'rev':rev}
        return None

class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self,*a,**kw): return None

def bars(api,end):
    q=dict(symbols=','.join(SYMBOLS),timeframe='1Min',start=(end-timedelta(minutes=30)).isoformat(),end=end.isoformat(),feed='iex',adjustment='raw',limit=1000)
    req=urllib.request.Request('https://data.alpaca.markets/v2/stocks/bars?'+urllib.parse.urlencode(q),headers=api.headers)
    with urllib.request.build_opener(NoRedirect()).open(req,timeout=20) as r: data=json.load(r)
    require(not data.get('next_page_token'),'Unexpected pagination')
    out={s:[] for s in SYMBOLS}
    for s,rows in data.get('bars',{}).items():
        if s not in out: continue
        for b in rows:
            t=stamp(b['t']); p=float(b['c']); n=t.astimezone(NY)
            if t+timedelta(minutes=1)<=end and n.weekday()<5 and 570<=n.hour*60+n.minute<960 and math.isfinite(p) and p>0: out[s].append((t,p))
        out[s].sort()
    return out

def open_journal():
    ROOT.mkdir(parents=True,exist_ok=True)
    c=sqlite3.connect(ROOT/'orders.sqlite3');c.execute('PRAGMA synchronous=FULL')
    c.execute('CREATE TABLE IF NOT EXISTS meta(k TEXT PRIMARY KEY,v TEXT)')
    c.execute('CREATE TABLE IF NOT EXISTS orders(id TEXT PRIMARY KEY,body TEXT NOT NULL,response TEXT)')
    c.execute('CREATE TABLE IF NOT EXISTS execution(id TEXT PRIMARY KEY,signal_t TEXT,decision_price REAL,sent_t TEXT,ack_t TEXT)')
    c.execute('CREATE TABLE IF NOT EXISTS samples(t TEXT PRIMARY KEY,nav REAL,cash REAL,control REAL)')
    c.commit();return c

def reconcile(c,api):
    for i,raw in c.execute('SELECT id,response FROM orders').fetchall():
        if raw and json.loads(raw).get('status') in TERMINAL: continue
        r=api.lookup(i)
        require(r is not None and r.get('client_order_id')==i,'Uncertain order: '+i+'; no resend. Inspect Alpaca.')
        c.execute('UPDATE orders SET response=? WHERE id=?',(json.dumps(r),i));c.commit()
        if r.get('status')=='filled':execution_log(c,i,r)
        require(r.get('status') not in {'rejected','replaced'},'Order rejected/replaced: '+i)
    return {i for i,raw in c.execute('SELECT id,response FROM orders') if not raw or json.loads(raw).get('status') not in TERMINAL}

def order_once(c,api,account,s,signal,t,qty,cash,nav,price):
    side=signal['side']; i='DPI001-'+hashlib.sha256(f'{account}|{s}|{side}|{t.isoformat()}'.encode()).hexdigest()[:40]
    if c.execute('SELECT 1 FROM orders WHERE id=?',(i,)).fetchone(): return False
    require(api.lookup(i) is None,'External duplicate order: '+i)
    asset=api.asset(s);require(asset.get('tradable') and asset.get('fractionable'),'Asset not tradable/fractionable: '+s)
    b=dict(symbol=s,side=side,type='market',time_in_force='day',extended_hours=False,client_order_id=i)
    if side=='sell':
        require(Decimal(str(qty))>0,'Missing holding');b['qty']=str(qty)
    else:
        require(Decimal(str(qty))==0,'Existing holding')
        amount=min(nav*.9/len(SYMBOLS),max(0.,cash-nav*.1))
        amount=Decimal(str(amount)).quantize(Decimal('.01'),rounding=ROUND_DOWN)
        if amount<1:return False
        b['notional']=str(amount)
    clock=api.clock();ct=stamp(clock['timestamp'])
    if not clock_safe(clock) or not timedelta(0)<=ct-(t+timedelta(minutes=1))<=timedelta(seconds=90):return False
    if STOP.is_set():return False
    sent=datetime.now(UTC).isoformat(); tick=time.monotonic()
    with c:
        c.execute('INSERT INTO orders VALUES(?,?,NULL)',(i,json.dumps(b)))
        c.execute('INSERT INTO execution VALUES(?,?,?,?,NULL)',(i,(t+timedelta(minutes=1)).isoformat(),price,sent))
    log(f"SIGNAL {s} {side} K={signal['K']:.4f} Z={signal['Z']:.4f} A={signal['amp']:.4%} T={signal['duration']:.0f}m")
    r=api.submit(b);require(r.get('client_order_id')==i,'Order ID mismatch')
    c.execute('UPDATE orders SET response=? WHERE id=?',(json.dumps(r),i));c.execute('UPDATE execution SET ack_t=? WHERE id=?',(datetime.now(UTC).isoformat(),i));c.commit();execution_log(c,i,r);log(f"PAPER {s} {side} {r.get('status')} {i} ack_monotonic_s={time.monotonic()-tick:.6f}")
    require(r.get('status') not in {'rejected','replaced'},'Order rejected/replaced')
    return True

def execution_log(c,i,r):
    if r.get('status')!='filled':return
    x=c.execute('SELECT signal_t,decision_price,sent_t,ack_t FROM execution WHERE id=?',(i,)).fetchone()
    if not x:return
    signal,price,sent,ack=x; fill=r.get('filled_at'); fp=r.get('filled_avg_price')
    delay=(stamp(fill)-stamp(sent)).total_seconds() if fill else None
    ack_delay=(stamp(ack)-stamp(sent)).total_seconds() if ack else None
    if delay is not None and delay<0:delay=None
    if ack_delay is not None and ack_delay<0:ack_delay=None
    broker_delay=(stamp(fill)-stamp(r['submitted_at'])).total_seconds() if fill and r.get('submitted_at') else None
    slip=(float(fp)/price-1)*10000*(1 if r.get('side')=='buy' else -1) if fp and price else None
    log(f"FILLED {r.get('symbol')} {r.get('side')} qty={r.get('filled_qty')} price={fp} signal_close={price} ack_s={ack_delay} sent_to_fill_s={delay} broker_s={broker_delay} adverse_bps={slip} id={i}")

def transient(e):
    if isinstance(e,urllib.error.HTTPError):return e.code in (408,429,500,502,503,504)
    if isinstance(e,(TimeoutError,ConnectionError,urllib.error.URLError)):return True
    return isinstance(e,ValueError) and bool(re.match(r'Alpaca HTTP (408|429|500|502|503|504):',str(e)))

def control_sample(c,a,h,data,ct):
    # Fixed starting inventory, never trades. Marks from completed IEX bars only.
    raw=c.execute("SELECT v FROM meta WHERE k='control_v003'").fetchone()
    if raw is None:
        base=dict(cash=float(a['cash']),qty={s:float(x['qty']) for s,x in h.items()},started=ct.isoformat())
        c.execute("INSERT INTO meta VALUES('control_v003',?)",(json.dumps(base),));c.commit()
    else:base=json.loads(raw[0])
    marks={s:rows[-1] for s,rows in data.items() if rows}
    control=None
    if all(s in marks and timedelta(0)<=ct-(marks[s][0]+timedelta(minutes=1))<=timedelta(minutes=5) for s in base['qty']):
        control=base['cash']+sum(q*marks[s][1] for s,q in base['qty'].items())
    t=ct.isoformat();eq=float(a['equity'])
    with c:c.execute('INSERT OR IGNORE INTO samples VALUES(?,?,?,?)',(t,eq,float(a['cash']),control))
    EVENTS.put(('history_point',(ct.timestamp(),eq,control)))

# V004: an experimental relational coordinate, not a validated FI² predictor.
# Pair matrix L_ij=log(P_i/P_j); subtract a session anchor to remove price units.
# Mean pair displacement gives each symbol a positive relative-price coordinate.
def relative_prices(prices,anchor):
    require(set(prices)==set(anchor)==set(SYMBOLS),'Incomplete relational field')
    x={i:math.log(prices[i]/anchor[i]) for i in SYMBOLS}
    matrix=[[x[i]-x[j] for j in SYMBOLS] for i in SYMBOLS]
    return {i:math.exp(sum(matrix[k])/len(SYMBOLS)) for k,i in enumerate(SYMBOLS)},matrix

def shadow_step(c,a,h,data,ct):
    # Separate persistent virtual ledger; never calls the broker order endpoint.
    raw=c.execute("SELECT v FROM meta WHERE k='shadow_v004'").fetchone()
    if raw is None:
        base={'cash':float(a['cash']),'qty':{i:float(v['qty']) for i,v in h.items()}}
        st=dict(cash=base['cash'],qty=base['qty'].copy(),base=base,last=None,anchor=None,history=[],pending=[],trades=0,changed={})
    else:st=json.loads(raw[0])
    boundary=ct.replace(second=0,microsecond=0)-timedelta(minutes=1)
    marks={i:dict(rows).get(boundary) for i,rows in data.items()}
    # All eight prices must belong to exactly the same completed minute.
    if set(marks)!=set(SYMBOLS) or any(v is None for v in marks.values()):
        if raw is None:
            with c:c.execute("INSERT OR REPLACE INTO meta VALUES('shadow_v004',?)",(json.dumps(st),))
        EVENTS.put(('shadow',None));return
    if st['last'] and boundary<=stamp(st['last']):return
    continuous=st['last'] is not None and boundary-stamp(st['last'])==timedelta(minutes=1)
    if not continuous:
        st['history']=[];st['pending']=[];st['anchor']=marks.copy()
    # Simulated fill at next completed minute close, 5 bps each side.
    nav=lambda:st['cash']+sum(q*marks[i] for i,q in st['qty'].items())
    for i,side in sorted(st['pending'],key=lambda x:x[1]!='sell'):
        if side=='sell' and i in st['qty']:
            st['cash']+=st['qty'].pop(i)*marks[i]*(1-.0005)
        elif side=='buy' and i not in st['qty']:
            amount=min(nav()*.9/8,max(0,st['cash']-nav()*.1))
            if amount<1:continue
            st['cash']-=amount;st['qty'][i]=amount/(marks[i]*(1+.0005))
        else:continue
        st.setdefault('changed',{})[i]=boundary.isoformat();st['trades']+=1;log(f'SHADOW {i} {side} mark={marks[i]:.4f} (no API order)')
    st['pending']=[]
    rel,matrix=relative_prices(marks,st['anchor'])
    st['history'].append([boundary.isoformat(),rel]);st['history']=st['history'][-120:]
    # Replay only the current continuous field, with current inventory direction.
    # No historical trade; only the last observation can generate a signal.
    for i in SYMBOLS:
        m=Impulse();sig=None
        for ts,row in st['history']:
            if ts>=st.get('changed',{}).get(i,''):sig=m.update(stamp(ts),row[i],i in st['qty'])
        if sig:st['pending'].append([i,sig['side']])
    st['last']=boundary.isoformat()
    benchmark=st['base']['cash']+sum(q*marks[i] for i,q in st['base']['qty'].items())
    eq=nav();ts=boundary.isoformat()
    with c:
        c.execute('CREATE TABLE IF NOT EXISTS relational_samples(t TEXT PRIMARY KEY,nav REAL,control REAL,trades INTEGER,field TEXT)')
        c.execute('INSERT OR IGNORE INTO relational_samples VALUES(?,?,?,?,?)',(ts,eq,benchmark,st['trades'],json.dumps(matrix)))
        c.execute("INSERT OR REPLACE INTO meta VALUES('shadow_v004',?)",(json.dumps(st),))
    EVENTS.put(('shadow',(eq,benchmark,st['trades'],matrix)))

# Conservative additional gate: regular NY session, two-minute buffer,
# broker clock must agree with local UTC (otherwise observe only).
def clock_safe(clock,local=None):
    ct=stamp(clock['timestamp']);local=local or datetime.now(UTC)
    n=ct.astimezone(NY)
    close=stamp(clock['next_close'])
    return (clock['is_open'] and abs((ct-local).total_seconds())<=5
            and n.weekday()<5 and 570<=n.hour*60+n.minute<958
            and close-ct>timedelta(minutes=2))

def run(d,api,c):
    a,h=d.paper_state(api); account=str(a['id']); require(set(h)<=set(SYMBOLS),'Foreign holding; stopped')
    with closing(sqlite3.connect(d.ROOT.resolve().joinpath('desktop.sqlite3').as_uri()+'?mode=ro',uri=True)) as old:
        require(d.get(old,'account')==account,'Not the existing Paper account')
        require(not d.get(old,'armed',False),'Turn off Paper automata in weekly desktop, then close it')
    old=c.execute("SELECT v FROM meta WHERE k='account'").fetchone();require(not old or old[0]==account,'Different Paper account')
    c.execute("INSERT OR IGNORE INTO meta VALUES('account',?)",(account,));c.commit()
    pending=reconcile(c,api);require(all(x.get('client_order_id') in pending for x in api.open()),'Foreign open orders; stopped')
    # Do not mix local clock with broker timestamps in persistent series.
    EVENTS.put(('history',[(stamp(t).timestamp(),n,v) for t,n,v in c.execute('SELECT t,nav,control FROM samples ORDER BY t')]))
    EVENTS.put(('sample',(a,h,{},{})))
    log(f"Paper account ...{account[-6:]} | NAV {float(a['equity']):.2f} | existing holdings {','.join(h) or '-'}")
    EVENTS.put(('state','Engedélyezve – csak PAPER'))
    states={s:Impulse() for s in SYMBOLS}; previous_qty={}; first=True; minute=None
    while not STOP.is_set():
        clock=api.clock();ct=stamp(clock['timestamp']); ny=ct.astimezone(NY)
        if not clock['is_open']:
            nxt=stamp(clock['next_open']).astimezone(NY)
            if nxt.date()!=ny.date():log('Market closed. Exiting.');return
            a,h=d.paper_state(api);EVENTS.put(('sample',(a,h,{},{}))); log('Waiting for regular market open: '+nxt.astimezone().isoformat());STOP.wait(30);continue
        if stamp(clock['next_close'])-ct<=timedelta(minutes=2) or ny.hour*60+ny.minute>=958:
            reconcile(c,api);log('End-of-day safety cutoff. Positions remain open.');return
        boundary=ct.replace(second=0,microsecond=0)
        if minute==boundary or ct.second<10:STOP.wait(3);continue
        pending=reconcile(c,api);opens=api.open();require(all(x.get('client_order_id') in pending for x in opens),'Foreign open orders; stopped')
        a,h=d.paper_state(api);require(str(a['id'])==account and set(h)<=set(SYMBOLS),'Account/holdings mismatch')
        data=bars(api,ct); minute=boundary
        shadow_step(c,a,h,data,ct)
        safe_clock=clock_safe(api.clock())
        if not safe_clock:
            log("CLOCK GUARD: local/broker mismatch or cutoff; no API order")
            EVENTS.put(('state','Óraeltérés / zárás – csak megfigyelés'))
        else:EVENTS.put(('state','Engedélyezve – csak PAPER + relációs kontroll'))
        for s in SYMBOLS:
            if STOP.is_set():break
            qty=h.get(s,{}).get('qty','0');held=Decimal(str(qty))>0
            changed=s in previous_qty and Decimal(str(previous_qty[s]))!=Decimal(str(qty));previous_qty[s]=qty
            if changed:states[s].reset()
            rows=data[s]
            if not rows:continue
            if first or changed:
                # No replay of historical signals: start with the latest completed observation.
                states[s].reset();states[s].update(*rows[-1],held);continue
            for t,p in rows:
                sig=states[s].update(t,p,held)
                if not sig or t!=rows[-1][0] or t!=boundary-timedelta(minutes=1) or pending or not safe_clock:continue
                # Fresh broker state, only one outstanding order across the account.
                aa,hh=d.paper_state(api);require(str(aa['id'])==account and set(hh)<=set(SYMBOLS),'Account mismatch')
                require(not api.open(),'Open order appeared; stopped')
                actual=hh.get(s,{}).get('qty','0');require(Decimal(str(actual))==Decimal(str(qty)),'Holding changed during decision')
                if order_once(c,api,account,s,sig,t,actual,float(aa['cash']),float(aa['equity']),p):
                    states[s].reset();pending={'new'}
        first=False
        control_sample(c,a,h,data,ct)
        EVENTS.put(('sample',(a,h,{s:states[s].metrics.copy() for s in SYMBOLS},{s:bool(data[s] and data[s][-1][0]==boundary-timedelta(minutes=1)) for s in SYMBOLS})))
        log(f"NAV {float(a['equity']):.2f} | cash {float(a['cash']):.2f} | positions {len(h)} | fresh bars {sum(bool(v and v[-1][0]==boundary-timedelta(minutes=1)) for v in data.values())}/8")

def selftest():
    t=datetime(2026,12,7,15,tzinfo=UTC); m=Impulse()
    prices=[100,99.8,99.6,99.4,99.7]
    sig=None
    for i,p in enumerate(prices):sig=m.update(t+timedelta(minutes=i),p,False)
    assert sig and sig['side']=='buy' and sig['K']>=1
    assert m.update(t+timedelta(minutes=10),99.8,False) is None
    m.reset()
    for i,p in enumerate([100,100.2,100.4,100.6,100.3]):sig=m.update(t+timedelta(minutes=i),p,True)
    assert sig and sig['side']=='sell'
    assert m.update(t+timedelta(minutes=4),100.3,True) is None
    from tempfile import TemporaryDirectory
    global ROOT
    old_root=ROOT
    try:
        with TemporaryDirectory() as td:
            ROOT=Path(td)
            with closing(open_journal()) as c:
                a={'equity':'100000','cash':'10000'};h={'SHOP':{'qty':'900'}}
                control_sample(c,a,h,{'SHOP':[(t,100.)]},t+timedelta(minutes=1))
                control_sample(c,{'equity':'100100','cash':'100100'},{},{'SHOP':[(t+timedelta(minutes=1),101.)]},t+timedelta(minutes=2))
                control_sample(c,a,h,{},t+timedelta(minutes=3))
                assert [x[0] for x in c.execute('SELECT control FROM samples ORDER BY t')]==[100000.,100900.,None]
                c.execute('INSERT INTO orders VALUES(?,?,NULL)',('uncertain','{}'));c.commit()
                class Broker:
                    def lookup(self,i):return None
                try:reconcile(c,Broker())
                except RuntimeError as e:assert 'no resend' in str(e)
                else:raise AssertionError('uncertain order must stop')
            with closing(open_journal()) as c:assert c.execute('SELECT COUNT(*) FROM samples').fetchone()[0]==3
    finally:ROOT=old_root
    assert transient(urllib.error.URLError(TimeoutError())) and transient(ValueError('Alpaca HTTP 503: retry'))
    assert not transient(ValueError('Alpaca HTTP 403: denied')) and not transient(RuntimeError('Uncertain order'))
    prices={i:100.+j for j,i in enumerate(SYMBOLS)}
    rel,mat=relative_prices({i:2*v for i,v in prices.items()},prices)
    assert all(abs(v-1)<1e-12 for v in rel.values())
    assert all(abs(mat[i][j]+mat[j][i])<1e-12 for i in range(8) for j in range(8))
    now=datetime(2026,12,15,16,tzinfo=UTC); clock={'timestamp':now.isoformat(),'next_close':now.replace(hour=21).isoformat(),'is_open':True}
    assert clock_safe(clock,now) and not clock_safe(clock,now+timedelta(minutes=8))
    assert not clock_safe(dict(clock,next_close=(now+timedelta(minutes=1)).isoformat()),now)
    print('SELF-TEST OK: reversal, K, gap, duplicates, persistent control, unknown order stop, network classification')

def worker():
    name=next((n for n in ('dephaze_desktop_v333','dephaze_desktop_v332') if importlib.util.find_spec(n)),None)
    require(name,'V332 or V333 must be in project directory');d=importlib.import_module(name)
    require(d.PAPER=='https://paper-api.alpaca.markets','Non-paper endpoint forbidden')
    with d.instance_lock(),closing(open_journal()) as c:
        key,secret,_=d.discover_paper();require(key and secret,'Paper keys missing')
        api=d.Alpaca(key,secret); delay=5
        while not STOP.is_set():
            try:run(d,api,c);return
            except Exception as e:
                if not transient(e):raise
                log(f'NETWORK RETRY {delay}s: {e}');EVENTS.put(('state','Kapcsolati hiba – nincs új order, újracsatlakozás…'))
                if STOP.wait(delay):return
                delay=min(60,delay*2)
def gui():
    import tkinter as tk
    from tkinter import ttk,messagebox
    root=tk.Tk(); root.title('DEPHAZE IMPULSE PAPER | V004');root.geometry('1180x800');root.minsize(850,600)
    style=ttk.Style(root)
    if 'clam' in style.theme_names():style.theme_use('clam')
    status=tk.StringVar(value='LEÁLLÍTVA – nincs kereskedés'); nav=tk.StringVar(value='NAV —'); info=tk.StringVar(value='Csak virtuális Alpaca Paper számla')
    top=ttk.Frame(root,padding=12);top.pack(fill='x')
    ttk.Label(top,text='DEPHAZE IMPULSE PAPER',font=('Segoe UI',22,'bold')).pack(anchor='w')
    ttk.Label(top,textvariable=nav,font=('Segoe UI',18,'bold')).pack(anchor='w')
    ttk.Label(top,textvariable=info).pack(anchor='w');ttk.Label(top,textvariable=status).pack(anchor='w')
    controls=ttk.Frame(top);controls.pack(fill='x',pady=6)
    thread=None; closing_ui=False; points=[]; session_base=None; control_text=tk.StringVar(value="Kontroll: első V003 mérésre vár")
    ttk.Label(top,textvariable=control_text).pack(anchor="w")
    shadow_text=tk.StringVar(value="Relációs V004: szinkron 8/8 percre vár (nem küld ordert)")
    ttk.Label(top,textvariable=shadow_text).pack(anchor="w")
    def task():
        try:worker()
        except Exception as e:log('STOP: '+str(e))
        finally:EVENTS.put(('done',None))
    def start():
        nonlocal thread, session_base
        if thread and thread.is_alive():return
        if not messagebox.askyesno('Paper indítása','A heti Paper automata legyen kikapcsolva és a heti program bezárva. Engedélyezed a virtuális vételi/eladási megbízásokat?'):return
        session_base=None;STOP.clear();status.set('Kapcsolódás…');startbtn.configure(state='disabled');stopbtn.configure(state='normal')
        thread=threading.Thread(target=task,daemon=False);thread.start()
    def stop():
        STOP.set();status.set('Leállítás folyamatban – korábban elküldött order még teljesülhet');stopbtn.configure(state='disabled')
    startbtn=ttk.Button(controls,text='INDÍTÁS – PAPER',command=start);startbtn.pack(side='left',padx=4)
    stopbtn=ttk.Button(controls,text='LEÁLLÍTÁS',command=stop,state='disabled');stopbtn.pack(side='left',padx=4)
    ttk.Label(controls,text='T ≥ 3 perc | A ≥ 0,5% | R ≥ 0,05% | K ≥ 1').pack(side='left',padx=12)
    tabs=ttk.Notebook(root);tabs.pack(fill='both',expand=True,padx=12,pady=8)
    main=ttk.Frame(tabs,padding=8);journal=ttk.Frame(tabs,padding=8);tabs.add(main,text='ÉLŐ MONITOR');tabs.add(journal,text='NAPLÓ / MEGBÍZÁSOK')
    cols=('symbol','state','price','pl','amp','duration','rev','K','Z','fresh')
    table=ttk.Treeview(main,columns=cols,show='headings',height=8)
    for col,label,w in zip(cols,('Ticker','Pozíció','Ár USD','P/L USD','A %','T perc','R %','K','Z','Friss adat'),(75,95,95,95,85,80,85,80,80,90)):
        table.heading(col,text=label);table.column(col,width=w,anchor='center',minwidth=55)
    table.pack(fill='x');table.tag_configure('gain',foreground='#08743c');table.tag_configure('loss',foreground='#b42318')
    for s in SYMBOLS:table.insert('','end',iid=s,values=(s,'—','—','—','—','—','—','—','—','—'))
    ttk.Label(main,text='Tőkegörbe – Paper (kék) / tartás kontroll (szürke), utolsó 10 000 minta',font=('Segoe UI',12,'bold')).pack(anchor='w',pady=(12,3))
    canvas=tk.Canvas(main,bg='white',height=290,highlightthickness=1);canvas.pack(fill='both',expand=True)
    def draw(event=None):
        canvas.delete('all');w=canvas.winfo_width();h=canvas.winfo_height();l=95;r=w-20;top=20;b=h-30
        if not points or r<=l or b<=top:return
        shown=sorted({p[0]:p for p in points}.values())[-10000:]
        vals=[v for t,n,c in shown for v in (n,c) if v is not None];lo=min(vals);hi=max(vals);pad=max(10,(hi-lo)*.08);lo-=pad;hi+=pad
        for i in range(5):
            y=top+(b-top)*i/4;canvas.create_line(l,y,r,y,fill='#dddddd');canvas.create_text(l-6,y,anchor='e',text=f'{hi-(hi-lo)*i/4:,.2f}')
        t0=shown[0][0];span=max(1,shown[-1][0]-t0)
        for j,color in ((1,'#1769aa'),(2,'#777777')):
            prev=None
            for row in shown:
                t,v=row[0],row[j]
                if v is None:prev=None;continue
                x=l+(r-l)*(t-t0)/span;y=b-(b-top)*(v-lo)/(hi-lo)
                if prev and 0<t-prev[0]<=180:canvas.create_line(prev[1],prev[2],x,y,fill=color,width=2)
                canvas.create_oval(x-2,y-2,x+2,y+2,fill=color,outline='');prev=t,x,y
        for f in (0,.5,1):canvas.create_text(l+(r-l)*f,b+15,text=datetime.fromtimestamp(t0+span*f).strftime('%m.%d %H:%M'),anchor='w' if f==0 else 'e' if f==1 else 'center')
    canvas.bind('<Configure>',draw)
    text=tk.Text(journal,wrap='word',state='disabled',font=('Consolas',10));sb=ttk.Scrollbar(journal,command=text.yview);text.configure(yscrollcommand=sb.set);sb.pack(side='right',fill='y');text.pack(fill='both',expand=True)
    def poll():
        nonlocal session_base
        try:
            while True:
                kind,x=EVENTS.get_nowait()
                if kind=='log':
                    text.configure(state='normal');text.insert('end',x+'\n');text.see('end');text.configure(state='disabled')
                    if 'STOP:' in x:status.set(x)
                elif kind=='state':status.set(x)
                elif kind=='done':
                    if not 'STOP:' in status.get():status.set('LEÁLLÍTVA – nincs új megbízás')
                    startbtn.configure(state='normal');stopbtn.configure(state='disabled')
                elif kind=='history':
                    points[:]=x;draw()
                elif kind=='history_point':
                    points.append(x)
                    control_text.set('Kontroll (V003 induló állomány, IEX): '+(f'{x[2]:,.2f} USD | NAV − kontroll: {x[1]-x[2]:+,.2f} USD' if x[2] is not None else 'hiányzó vagy régi ár, nincs összevetés'));draw()
                elif kind=='shadow':
                    shadow_text.set('Relációs V004: nincs szinkron 8/8 adat' if x is None else f'Relációs V004 (szimuláció): {x[0]:,.2f} USD | tartás: {x[1]:,.2f} | eltérés: {x[0]-x[1]:+,.2f} | kötések: {x[2]}')
                elif kind=='sample':
                    a,h,m,f=x;eq=float(a['equity']);cash=float(a['cash'])
                    if session_base is None:session_base=eq
                    nav.set(f'NAV {eq:,.2f} USD | Cash {cash:,.2f} USD')
                    info.set(f'Munkamenet: {eq-session_base:+,.2f} USD | Pozíciók: {len(h)}/8 | Utolsó lekérés: {datetime.now():%H:%M:%S}')
                    
                    for s in SYMBOLS:
                        v=h.get(s,{});z=m.get(s,{});pl=v.get('pl');fmt=lambda k,scale=1: '—' if k not in z else f'{z[k]*scale:.3f}'
                        table.item(s,values=(s,'TARTVA' if v else 'CASH',f"{v['price']:.2f}" if v else '—',f'{pl:+.2f}' if pl is not None else '—',fmt('amp',100),fmt('duration'),fmt('rev',100),fmt('K'),fmt('Z'),'IGEN' if f.get(s) else '—'),tags=('gain' if pl is not None and pl>0 else 'loss' if pl is not None and pl<0 else '',))
        except queue.Empty:pass
        if closing_ui and (thread is None or not thread.is_alive()):root.destroy();return
        root.after(100,poll)
    def close():
        nonlocal closing_ui
        if thread and thread.is_alive():
            if not messagebox.askyesno('Kilépés','Leállítod a kereskedést? Korábban elküldött megbízások még teljesülhetnek.'):return
            closing_ui=True;stop();startbtn.configure(state='disabled')
        else:root.destroy()
    root.protocol('WM_DELETE_WINDOW',close);root.after(100,poll);root.mainloop()

if __name__=='__main__':
    if '--self-test' in sys.argv:selftest()
    else:gui()
