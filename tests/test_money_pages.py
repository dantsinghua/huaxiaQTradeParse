"""在浏览器内用独立的合成接口快照验证资金页面，不读取或写入实际批次。"""
from __future__ import annotations

import os
from pathlib import Path
import re
import shutil
import subprocess
import tempfile
import unittest


UI_ROOT = Path(__file__).resolve().parents[1] / 'huaxia'
CHROME = os.getenv('HUAXIA_TEST_CHROMIUM') or shutil.which('chromium') or shutil.which('google-chrome')

_SETUP = r"""
const calls = [];
const spotId = '1'.repeat(32), moneyId = '2'.repeat(32);
const expected = '发送方 接收方 序号 消息时间 消息内容 意图 交易方向 回购方向 期限 我方报价 我方报量 对方报价 对方报量 成交价格 成交量 本方户 对方户 清算速度 押券要求 债券代码 债券简称 是否可质押 折扣'.split(' ');
function verify(flag,code) { if (!flag) throw new Error(code); }
const tick = (ms=20)=>new Promise(resolve=>setTimeout(resolve,ms));
const answer=(value,status=200)=>({ok:status===200,status,json:async()=>structuredClone(value)});
const summary = {sender:'我方',text:'甲\n<em>原值</em>',seq:0,time:'11:35:04',sheet:'S',seconds:0.25,key:'m1',row:2,state:'done'};
const result = {'意图':'验券','交易方向':'借','回购方向':'正回购','债券代码':'2120072.IB','债券简称':'合成券',
                '我方报量':0,'对方报价':-0.01,'成交价格':'1.1%','是否可质押':'通过','折扣':0};
const fullRow = {'发送方':summary.sender,'序号':summary.seq,'消息时间':summary.time,'消息内容':summary.text,...result};
const original = {status:'raw',gold:{},actual:result,used:{},bad:[],reason:'',source:''};
const change = {...original,status:'failed',bad:['债券代码或简称','折扣'],
                gold:{'折扣':95,'债券代码':'2120073.IB'},used:{'折扣':0},source:'原记录'};
function snapshot(fund=true,phase='completed',mode='raw',version=1) {
 const done=phase==='completed', gold=mode==='gold';
 const row={...summary,...(!fund?{text:'spot-row'}:{}),state:done?'done':'pending',verdict:gold?'fail':'',seconds:done?0.25:null};
 return {id:fund?moneyId:spotId,domain:fund?'money_market':'spot_bond',phase,mode,version,reset:true,engine:'dsl',rows:[row],
  metrics:{total:1,completed:done?1:0,failed:0,average_ms:done?250:null,elapsed_ms:done?275:null,
    accuracy:gold?0.5:null,message_accuracy:gold?0:null,graded:2,passed:1,graded_messages:1,passed_messages:0,
    matched:1,unparsed:0,unlabeled:0,failed_details:1,excluded:0}};
}
function upload(which,name='demo.xlsx'){
 const el=document.getElementById(which);
 Object.defineProperty(el,'files',{configurable:true,value:[new File(['ok'],name)]});
 el.dispatchEvent(new Event('change'));
}
async function openModalForTab(tabId){
 const modal=document.getElementById('create-batch-modal');
 if(modal&&modal.hidden){
  const btn=document.getElementById('open-create-modal');
  if(btn) btn.click();
  await tick();
 }
 if(tabId){
  document.getElementById(tabId).click();
  await tick();
 }
}
function taskSummary(snap,filename){
 return {id:snap.id,domain:snap.domain,task_type_label:snap.domain==='money_market'?'资金解析':'现券解析',
  filename:filename||(snap.domain==='money_market'?'资金解析批次':'现券解析批次'),mode:snap.mode,phase:snap.phase,
  created_at:'2026-12-23T08:00:00Z',started_at:'2026-12-23T08:00:01Z',
  finished_at:snap.phase==='completed'?'2026-12-23T08:00:02Z':'',version:snap.version,error:'',metrics:snap.metrics};
}
const query = s=>document.querySelector(s);
const find = id=>document.getElementById(id);
const checkHeaders=table=>verify(!!table&&Array.from(table.querySelectorAll('thead th'),i=>i.textContent.trim()).join('|')===expected.join('|'),'FIELD_ORDER');
const checkCells=table=>{
 const cells=table.querySelector('tbody tr[data-kind=actual]').cells;
 verify(cells.length===23&&cells[1].textContent==='对方' && cells[2].textContent==='0'&&cells[4].textContent===summary.text&&!cells[4].querySelector('em'),'RAW_TEXT');
 verify(cells[22].textContent==='0%'&&cells[13].textContent==='1.1%'&&cells[11].textContent==='-0.01%'&&cells[10].textContent==='0','UNITS');
 verify(cells[19].textContent==='2120072.IB','SECURITY');
};
window.WebSocket=class{close(){}};
window.alert=()=>{throw Error('DIALOG')};
"""


@unittest.skipUnless(CHROME, '需要 HUAXIA_TEST_CHROMIUM 或本机 Chromium')
class MoneyPages(unittest.TestCase):
    def browse(self, page, prelude, assertions, *, fragment='', width=1366):
        with tempfile.TemporaryDirectory() as tmp:
            here = Path(tmp)
            for asset in ('tester_money.js','tester_live.js'):
                if (UI_ROOT / asset).is_file():
                    shutil.copyfile(UI_ROOT / asset, here / asset)
            html = (UI_ROOT /page).read_text(encoding='utf-8')
            html = html.replace('src="/tester_money.js"', 'src="tester_money.js"')
            script = '<script>\n' + _SETUP + '\n' + prelude + '\n</script>'
            html = html.replace('</head>', script + '</head>', 1)
            exercise = '''<script>
            (async()=>{await tick(100);
            ''' + assertions + '''
            document.documentElement.dataset.moneyCheck="PASS"
            })().catch(e=>{
            document.documentElement.dataset.moneyCheck=/^[A-Z0-9_]+$/.test(e.message)?e.message:"BROWSER_ERROR"
            });
            </script>'''
            path = here / 'page.html'
            path.write_text(html.replace('</body>', exercise + '</body>'), encoding='utf-8')
            result = subprocess.run(
                [CHROME, '--headless','--disable-gpu','--disable-dev-shm-usage','--disable-background-networking',
                 '--no-first-run',f'--user-data-dir={here / "profile"}',f'--window-size={width},800',
                 '--virtual-time-budget=4800','--dump-dom', path.as_uri() + fragment],
                stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, timeout=30, cwd=here,
            )
            self.assertEqual(result.returncode, 0)
            match = re.search(rb'<html[^>]*data-money-check="([A-Z0-9_]+)"', result.stdout)
            self.assertEqual(match[1].decode('ascii') if match else 'MISSING_CHECK', 'PASS')

    def test_stages_and_late_labels(self):
        for speaker_input in ('', 'qa+legacy06'):
            self.browse('tester_batch_ui.html', r"""
        let gold=false;
        window.fetch=async(path,opt={})=>{
          if(path==='/api/batch/tasks')return answer({tasks:[]});
          calls.push(path);
          if(path.includes('/rows/'))return answer({row:snapshot(true,'completed',gold?'gold':'raw').rows[0],
             details:gold?[change,{...change,bad:[],status:'passed',actual:{'折扣':'93.37%'}}]:
             [original,{...original,actual:{'意图':'行情','我方报价':1.25}}]});
          if(path.includes('/import?')){
            const autoStart=new URL(path,location.href).searchParams.get('auto_start')==='1';
            return answer(snapshot(true,autoStart?'running':'ready','raw',autoStart?2:1));
          }
          if(path.endsWith('/start'))return answer(snapshot(true,'running','raw',2));
          if(path.includes('/labels?'))gold=true;
          return answer(snapshot(true,'completed',gold?'gold':'raw',gold?4:3));
        };
        """, r"""
        await openModalForTab('batch-money');
        verify(find('batch-money').getAttribute('aria-selected')==='true','MONEY_TAB');
        verify(!find('setup').hidden&&find('setup').textContent.includes('23 列'),'MONEY_GUIDE');
        const setupLinks=Array.from(find('setup').querySelectorAll('a[download]')).filter(a=>!a.closest('[hidden]')&&a.href.includes('template.xlsx'));
        verify(setupLinks.length===4&&setupLinks.every(a=>a.href.includes('/api/batch/money/template.xlsx')),'MONEY_TEMPLATE');
        const types = setupLinks.map(link => {
          const url = new URL(link.href, location.href);
          if (url.pathname !== '/api/batch/money/template.xlsx') throw new Error('money_template_path');
          return [url.searchParams.get('mode'), url.searchParams.get('layout') || 'legacy'].join('.');
        });
        if (types.sort().join(',') !== 'gold.legacy,gold.terminal,raw.legacy,raw.terminal')
          throw new Error('money_template_options');
        const speaker = document.getElementById('trader');
        if (!speaker || speaker.disabled || speaker.readOnly || !speaker.getClientRects().length ||
            getComputedStyle(speaker).visibility !== 'visible') throw new Error('speaker_not_editable');
        const wantedSpeaker = '__INDEPENDENT_TRADER__';
        if (wantedSpeaker) {
          speaker.value = '  ' + wantedSpeaker + '  ';
          speaker.dispatchEvent(new Event('input', {bubbles:true}));
        } else if (speaker.value !== '') throw new Error('speaker_not_optional');
        upload('file');await tick();
        const importCall = calls.find(u => u.includes('/import?')) || '';
        const importUrl = new URL(importCall, location.href);
        const sentSpeaker = importUrl.searchParams.getAll('trader');
        verify(importCall.startsWith('/api/batch/money/import?')&&importUrl.searchParams.get('auto_start')==='1'&&(wantedSpeaker ? sentSpeaker.length === 1 && sentSpeaker[0] === wantedSpeaker : !importCall.includes('trader=')),'IMPORT');
        verify(find('create-batch-modal').hidden&&!find('batch-detail-view').hidden&&!find('desk').hidden,'ENTER_DETAIL');
        const toolLinks=Array.from(find('batch-tools').querySelectorAll('a[download]')).filter(a=>a.href.includes('template.xlsx'));
        if(toolLinks.length){
          verify(toolLinks.every(a=>a.href.includes('/api/batch/money/template.xlsx')),'MONEY_TOOL_TEMPLATE');
        }
        if(!find('start').hidden){find('start').click();}
        await tick(910);
        verify(calls.filter(x=>x.endsWith('/start')).length<=1&&find('average').textContent==='250 ms','RUN_ONCE');
        const table=query('#details .money-table');
        checkHeaders(table);checkCells(table);
        verify(table.querySelectorAll('tr[data-kind=actual]').length===2,'TWO_ITEMS');
        verify(find('export').getAttribute('href')==='/api/batch/money/'+moneyId+'/export.xlsx','EXPORT');
        const startsBeforeLabels = calls.filter(x=>x.endsWith('/start')||x.endsWith('/rerun')).length;
        upload('labelFile','labels.xls');await tick();
        verify(calls.filter(x=>x.endsWith('/start')||x.endsWith('/rerun')).length===startsBeforeLabels&&calls.some(x=>x.includes('/labels?')),'NO_RERUN');
        verify(find('accuracy').textContent.includes('50.00%')&&find('messageAccuracy').textContent.includes('0.00%'),'SCORE');
        verify(find('average').textContent==='250 ms','KEEP_TIME');
        const compared=query('#details .money-table');
        checkHeaders(compared);checkCells(compared);
        verify(compared.querySelectorAll('tr[data-kind=gold]').length===2,'TWO_LABELS');
        const changed=compared.querySelector('tr[data-kind=actual]');
        verify([19,20,22].every(i=>changed.cells[i].classList.contains('diff')),'DIFFERENCES');
        verify(compared.querySelector('tr[data-kind=gold]').cells[22].textContent==='95%','PERCENT');
        query('[data-filter=fail]').click();await tick();
        verify(query('#rows .message').textContent.includes('原值'),'FILTER');
        """.replace('__INDEPENDENT_TRADER__', speaker_input))


    def test_inflight_import_and_details_are_scoped(self):
        self.browse('tester_batch_ui.html', r"""
        let finishImport,finishOldDetails;
        const stored=[];
        window.fetch=async(path)=>{
          if(path==='/api/batch/tasks')return answer({tasks:stored});
          calls.push(path);
          const m=path.startsWith('/api/batch/money/');
          if(!m&&path.includes('/import?')){
            await new Promise(r=>{finishImport=r});
            const s=snapshot(false);
            stored.push(taskSummary(s,'spot.xlsx'));
            return answer({...s,filename:'spot.xlsx'});
          }
          if(m&&path.includes('/import?')){
            const s=snapshot(true);
            stored.unshift(taskSummary(s,'money.xlsx'));
            return answer({...s,filename:'money.xlsx'});
          }
          if(path.includes('/rows/')){
            if(!m)await new Promise(r=>{finishOldDetails=r});
            return answer({row:snapshot(m).rows[0],details:m?[original]:[{...original,actual:{'证券代码':'separate-spot'}}]});
          }
          return answer({...snapshot(m),filename:m?'money.xlsx':'spot.xlsx'});
        };
        """, r"""
        await openModalForTab('batch-spot');
        upload('file','spot.xlsx');await tick();
        find('batch-money').click();await tick();
        verify(!find('setup').hidden&&!find('choose').disabled,'INDEPENDENT_IMPORT');
        upload('file','money.xlsx');await tick();
        finishImport();await tick();
        verify(find('filename').textContent==='money.xlsx'&&query('#details .money-table'),'NO_IMPORT_LEAK');
        find('back-to-list').click();await tick();
        const spotRow=[...find('batch-task-tbody').querySelectorAll('tr')].find(tr=>tr.textContent.includes('spot.xlsx'));
        verify(!!spotRow,'BOTH_TASKS');
        spotRow.querySelector('[data-action=detail]').click();await tick();
        verify(find('filename').textContent==='spot.xlsx'&&find('details').getAttribute('aria-busy')==='true','PRESERVE_HIDDEN_JOB');
        find('back-to-list').click();await tick();
        const moneyRow=[...find('batch-task-tbody').querySelectorAll('tr')].find(tr=>tr.textContent.includes('money.xlsx'));
        moneyRow.querySelector('[data-action=detail]').click();await tick();
        finishOldDetails();await tick();
        checkHeaders(query('#details .money-table'));
        verify(!find('details').textContent.includes('separate-spot')&&find('filename').textContent==='money.xlsx','DETAIL_SCOPE');
        find('back-to-list').click();await tick();
        await openModalForTab('batch-es');
        const count=calls.length;
        verify(!find('fuzzy-top-k').hidden&&!find('fuzzy-entity-types').hidden,'FUZZY_TAB_READY');
        await tick(970);
        verify(count===calls.length,'NO_IDLE_REQUESTS');
        """,width=1024)

    def test_restore_only_selected_domain_then_resume_background(self):
        self.browse('tester_batch_ui.html',r"""
        let moneyPolls=0;
        window.fetch=async(path)=>{
           if(path==='/api/batch/tasks'){
             return answer({tasks:[
               taskSummary(snapshot(true,moneyPolls?'completed':'running','raw',moneyPolls?2:1),'资金解析批次'),
               taskSummary(snapshot(false,'completed','raw',1),'现券解析批次')
             ]});
           }
           calls.push(path);
           const m=path.includes('/money/')||path.includes(moneyId);
           if(path.includes('/rows/'))return answer({row:snapshot(m).rows[0],details:[original]});
           if(m&&path.includes('since='))moneyPolls++;
           const done=!m||moneyPolls>0;
           return answer({...snapshot(m,done?'completed':'running','raw',done&&m?2:1),filename:m?'资金解析批次':'现券解析批次'});
        };
        """,r"""
        verify(calls.length>=1&&calls[0]==='/api/batch/money/'+moneyId,'DIRECT_RESTORE');
        find('back-to-list').click();await tick();
        const spotRow=[...find('batch-task-tbody').querySelectorAll('tr')].find(tr=>tr.textContent.includes('现券'));
        verify(!!spotRow,'LIST_HAS_SPOT');
        spotRow.querySelector('[data-action=detail]').click();await tick(1000);
        verify(calls.some(p=>p.includes(spotId))&&!calls.some(p=>p.includes(moneyId)&&p.includes('since=')),'HIDE_STOPS_POLL');
        verify(find('filename').textContent.includes('现券'),'SPOT_RESTORE');
        find('back-to-list').click();await tick();
        const moneyRow=[...find('batch-task-tbody').querySelectorAll('tr')].find(tr=>tr.textContent.includes('资金'));
        moneyRow.querySelector('[data-action=detail]').click();await tick(950);
        verify(calls.some(p=>p.startsWith('/api/batch/money/'+moneyId+'?since=1')),'RESUME');
        verify(find('filename').textContent.includes('资金')&&!find('export').hidden,'MONEY_EXPORT');
        verify(calls.every(p=>!p.endsWith('/start')),'NO_DUPLICATION');
        """,fragment='#money/' + '2' * 32)

    def test_same_fields_on_local_live_and_history_without_rows(self):
        self.browse('tester_ui.html', r"""
        const frame={domain:'money_market',turn_no:1,execution_engine:'dsl',ui_view:{
           role_label:'我方',message_direction:'sent',raw_text:summary.text,sender_name:'我方',elapsed_ms:22,
           money_inquiries:[{inquiry_id:'a'},{inquiry_id:'b'}],money_rows:[fullRow,{...fullRow,'意图':'对券','债券代码':'111111.IB'}]
        },engine_result:{diag:'qa'}};
        const liveRecord={id:'A',mode:'money_market',version:1,seq:1,position:1,conversation_id:'room',
           message_id:'one',session_id:'chat',collector_id:'app',our_party:'我方',counterparty:'对方',
           account_id:'seat',raw_text:'LIVE-DEMO',message_direction:'sent',status:'succeeded',
           turn:{...frame,ui_view:{...frame.ui_view,money_rows:[{...fullRow,'消息内容':'LIVE-DEMO'}]}}};
        const info={enabled:true,stream_id:'qa',mode:'money_market',version:1,busy:0,can_switch:true};
        window.fetch=async path=>{
          if(path.startsWith('/api/sessions/'))return answer({turns:[{...frame,ui_view:{raw_text:'old',money_inquiries:[]}},frame]});
          if(path==='/api/presets')return answer({presets:[]});
          if(path==='/api/health')return answer({receiver:{status:'ok'},tester_config:{default_domain:'money_market'}});
          if(path==='/api/live/state')return answer(info);
          if(path.startsWith('/api/live/events'))return answer({state:info,events:[liveRecord],next_cursor:1,has_more:false});
          return answer({});
        };
        """,r"""
        const current=query('#money-inspector-group .money-table');
        checkHeaders(current);checkCells(current);
        verify(current.querySelectorAll('tbody tr[data-kind=actual]').length===2,'ALL_RECORDS');
        verify(find('mm-raw-json').textContent.includes('diag'),'JSON');
        query('#mm-inquiries-tbody tr:nth-child(2)').click();
        verify(query('#mm-inquiries-tbody tr:nth-child(2)').classList.contains('focused'),'SECOND_CHOICE');
        find('live-enter').click();await tick(120);
        const r=find('live-host').shadowRoot;
        const online=r.querySelector('#money-inspector-group .money-table');
        checkHeaders(online);
        verify(online.textContent.includes('LIVE-DEMO')&&!current.textContent.includes('LIVE-DEMO'),'NO_CROSS_CONTAMINATION');
        verify(getComputedStyle(online).fontSize===getComputedStyle(current).fontSize,'SAME_STYLE');
        r.getElementById('live-exit').click();
        verify(query('#mm-inquiries-tbody tr:nth-child(2)').classList.contains('focused'),'PRESERVE_LOCAL_SELECTION');
        query('#chat-list .msg-row').click();
        verify(!query('#money-inspector-group .money-table')&&!find('money-inspector-group').textContent.includes('2120072.IB'),'NO_STALE_RESULT');
        """,fragment='#money')


    def test_large_groups_keep_every_message_and_scroll_only_the_table(self):
        self.browse('tester_batch_ui.html',r"""
        window.fetch=async path=>{
          if(path==='/api/batch/tasks')return answer({tasks:[]});
          if(path.includes('/rows/'))return answer({row:summary,
            details:Array.from({length:23},(_,j)=>({...original,actual:{...result,'债券简称':'测试券'+j}}))});
          return answer(snapshot());
        };
        """,r"""
        await openModalForTab('batch-money');
        upload('file');await tick();
        const sheet=query('#details .money-scroll');
        verify(sheet.scrollWidth>sheet.clientWidth&&sheet.clientWidth>0,'SCROLLABLE');
        verify(document.documentElement.scrollWidth<=innerWidth+1,'NO_VIEWPORT_OVERFLOW');
        verify(query('.money-table').tBodies.length===20,'CHUNK_FIRST');
        query('.money-jumps button:last-child').click();
        verify(sheet.scrollLeft>0,'SCROLL_TO_BONDS');
        query('.money-more').click();
        verify(query('.money-table').tBodies.length===23&&!query('.money-more'),'CHUNK_LAST');
        verify(query('.money-table').tBodies[22].rows[0].cells[20].textContent==='测试券22','KEEP_LAST');
        query('.money-jumps button:first-child').click();
        verify(sheet.scrollLeft===0,'SCROLL_BACK');
        """,width=390)

    def test_other_domain_response_cannot_replace_current_batch(self):
        self.browse('tester_batch_ui.html',r"""
        let imports=0;
        window.fetch=async path=>{
          if(path==='/api/batch/tasks')return answer({tasks:[]});
          if(path.includes('/rows/'))return answer({row:summary,details:[original]});
          return answer(snapshot(++imports===1));
        };
        """,r"""
        await openModalForTab('batch-money');
        upload('file','funds.xlsx');await tick();
        find('change').click();await tick();
        await openModalForTab('batch-money');
        upload('file','unexpected.xlsx');await tick();
        const errNotice=find('modal-notice')?.classList.contains('error')?find('modal-notice'):find('notice');
        verify(!find('setup').hidden&&errNotice&&errNotice.classList.contains('error'),'MISMATCH_NOTICE');
        if(!find('create-batch-modal').hidden) find('close-create-modal').click();
        else if(find('backToJob')) find('backToJob').click();
        await tick();
        verify(find('filename').textContent==='funds.xlsx','KEEP_DISPLAY');
        """)

    def test_controlled_import_and_review_only_details(self):
        self.browse('tester_batch_ui.html',r"""
        const row={...summary,verdict:'excluded'};
        const draft={...snapshot(true,'ready','gold'),rows:[{...row,state:'pending',verdict:'',seconds:null}]};
        window.fetch=async(path,opt)=>{
          if(path==='/api/batch/tasks')return answer({tasks:[]});
          calls.push(path);
          if(path.includes('/rows/'))return answer({row,details:[{...change,actual:{},bad:[],reason:'仅供核对',status:'excluded'}]});
          return answer(draft);
        };
        """,r"""
        await openModalForTab('batch-money');
        find('mode').value='gold';
        upload('file','notes.xlsx');await tick();
        const importCall=calls.find(u=>u.includes('/import?'))||'';
        verify(importCall.includes('mode=gold')&&importCall.includes('auto_start=1')&&!calls.some(u=>u.endsWith('/start')),'NO_AUTO_PARSE');
        verify(query('#details .money-table tr[data-kind=gold]'),'PREVIEW_GOLD');
        verify(!query('#details .money-table tr[data-kind=actual]'),'NO_INVENTED_ACTUAL');
        verify(query('#details .money-note').textContent.includes('仅供核对'),'REASON');
        """)


    def test_unavailable_shared_asset_has_recovery_path(self):
        self.browse('tester_batch_ui.html',r"""
        window.fetch=async path=>{
          if(path==='/api/batch/tasks')return answer({tasks:[]});
          calls.push(path);return answer({});
        };
        """,r"""
        window.TesterMoney=undefined;
        await openModalForTab('batch-money');
        const errNotice=find('modal-notice')?.classList.contains('error')?find('modal-notice'):find('notice');
        verify(errNotice&&!errNotice.hidden&&errNotice.classList.contains('error'),'MISSING_ASSET');
        verify(calls.length===0,'NO_FALLBACK_TO_SPOT');
        find('batch-spot').click();await tick();
        verify(!find('setup').hidden&&!(find('modal-notice')?.textContent||find('notice')?.textContent),'RECOVER_SPOT');
        """)

    def test_intent_only_label_is_visible_but_not_scored(self):
        self.browse('tester_batch_ui.html',r"""
        const row={...summary,verdict:'excluded'};
        const gold={...snapshot(true,'completed','gold'),rows:[row]};
        gold.metrics.graded=0; gold.metrics.accuracy=gold.metrics.message_accuracy=null;
        window.fetch=async path=>{
           if(path==='/api/batch/tasks')return answer({tasks:[]});
           if(path.includes('/rows/'))return answer({row,details:[{...original,gold:{'意图':'验券'},status:'empty'}]});
           return answer(gold)
        };
        """,r"""
        await openModalForTab('batch-money');
        upload('file');await tick();
        verify(find('details').textContent.includes('不计分')&&find('details').textContent.includes('无核验字段'),'INTENT_ONLY');
        verify(find('accuracy').textContent.includes('暂无可核数据')&&find('messageAccuracy').textContent.includes('暂无可核数据'),'EMPTY_METRICS');
        verify(query('.money-table tr[data-kind=gold]').cells[5].textContent==='验券','KEEP_LABEL');
        checkCells(query('.money-table'));
        """)

    def test_page_restore_after_late_response_cannot_discard_newer_version(self):
        self.browse('tester_batch_ui.html',r"""
        let release, restores=0;
        window.fetch=async path=>{
          if(path==='/api/batch/tasks')return answer({tasks:[]});
          calls.push(path);
          if(path.includes('/rows/'))return answer({row:summary,details:[original]});
          if(!path.includes('/import?')&&++restores===1) {
            await new Promise(r=>release=r);return answer({error:'late'},410);
          }
          return answer(snapshot(true,'completed','raw',2));
        };
        """,r"""
        await openModalForTab('batch-es');
        find('batch-es').dispatchEvent(new KeyboardEvent('keydown',{key:'ArrowLeft',bubbles:true}));
        await tick();
        verify(find('batch-money').getAttribute('aria-selected')==='true','KEYBOARD_TABS');
        upload('file','fresh.xlsx');await tick(50);
        if(release) release();
        await tick();
        verify(!find('desk').hidden&&find('create-batch-modal').hidden,'LATE_RESTORE_410');
        verify(query('#details .money-table')&&!find('notice').textContent,'KEEP_CURRENT_DETAILS');
        """,fragment='#money/' + '2' * 32)


    def test_service_warning_without_records_is_visible_and_keeps_metrics(self):
        self.browse('tester_batch_ui.html',r"""
        const warning='模糊匹配服务不可用，主数据未核实';
        const job=snapshot();
        job.rows[0].warning=warning;
        window.fetch=async path=>{
          if(path==='/api/batch/tasks')return answer({tasks:[]});
          return answer(path.includes('/rows/')?{row:job.rows[0],details:[]}:job);
        };
        """,r"""
        await openModalForTab('batch-money');
        upload('file');await tick();
        verify(query('#rows .message .tag.warn')?.textContent===warning,'WARNING_ON_LIST');
        verify(query('#details .origin .tag.warn')?.textContent===warning,'WARNING_ON_DETAIL');
        verify(find('details').textContent.includes('未产生业务明细'),'EMPTY_RESULT');
        verify(!query('#details .notice.error')&&!query('#rows .message .tag.bad'),'NOT_FAILURE');
        verify(find('success').textContent==='1'&&find('fails').textContent==='0'&&find('average').textContent==='250 ms','KEEP_COUNTS');
        """,width=390)

    def test_service_warning_not_repeated_for_every_risk(self):
        self.browse('tester_batch_ui.html',r"""
        const warning='模糊匹配服务不可用，主数据未核实';
        const job=snapshot(true,'completed','gold');
        job.rows[0].warning=warning;
        const details=[{...change,actual:{...result,_risk:'待复核券名 / 模糊匹配服务不可用'}},
                       {...change,actual:{...result,_risk:warning}}];
        window.fetch=async path=>{
          if(path==='/api/batch/tasks')return answer({tasks:[]});
          return answer(path.includes('/rows/')?{row:job.rows[0],details}:job);
        };
        """,r"""
        await openModalForTab('batch-money');
        upload('file');await tick();
        const detailText=find('details').textContent;
        verify(detailText.includes(warning)&&detailText.split('模糊匹配服务不可用').length===2,'ONCE_IN_DETAIL');
        verify(detailText.includes('待复核券名')&&query('.money-table tr[data-kind=actual] td.diff'),'KEEP_OTHER_RISK');
        verify(find('accuracy').textContent.includes('50.00%')&&find('fails').textContent==='0','SCORE_UNCHANGED');
        find('back-to-list').click();await tick();
        verify(!find('batch-list-view').textContent.includes(warning),'NO_SPOT_WARNING');
        """)
