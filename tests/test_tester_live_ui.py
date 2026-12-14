"""Exercise the real tester DOM without accessing any external service or live corpus."""
from __future__ import annotations

import os
import re
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path


UI = Path(__file__).resolve().parents[1] / 'huaxia'
CHROME = os.environ.get('HUAXIA_TEST_CHROMIUM') or shutil.which('chromium') or shutil.which('google-chrome')

# Only the HTTP boundary is synthetic. The actual page runs its local bootstrap,
# renderers, event handlers and poll loop. No output contains the browser DOM.
_FIXTURE = r"""
const FUND='money_market', BOND='spot_bond', FUZZY='es_fuzzy';
const originDoc = document;
const calls=[], controls=[];
const state={enabled:true,can_switch:true,channel:'QA',mode:FUND,stream_id:'feed-1',version:7,cursor:0,busy:0};
let events=[],fail=false,stale=null,deny=false,initialPaused=false,revoked=false,pageSize=2;
let disabled=false,holdMode=false,releaseMode=null;
const streams=[],resolutions=[];
let resolution='failed',checkReply=null;
function emit(id, mode, status, conversation_id='room1'){
  const seq=++state.cursor;
  const position=events.find(e=>e.id===id)?.position||seq;
  const raw_text='test <strong>'+id+'</strong>';
  const event={id,mode,position,seq,conversation_id,status,version:state.version,
    message_id:'m-'+id,our_party:'desk',counterparty:'peer',sender_name:'peer',
    account_id:'one',session_id:'s-'+conversation_id,message_direction:'received',
    raw_text,received_at_ms:1700000000000+seq*1000};
  if(status==='succeeded'&&mode!==FUZZY){
    const units=[1,2].map(i=>({inquiry_id:id+'-'+i,bond_name:'paper'+i,tenor:i+'D',amount_wan:i*2000,source_message_ids:['m-'+id]}));
    const v={raw_text,message_direction:'received',message_id:'m-'+id,elapsed_ms:12,sender_name:'peer',
       inquiry_id:id+'-1',active_inquiries:mode===BOND?units:[],money_inquiries:mode===FUND?units:[]};
    event.turn={domain:mode,session_id:'x',turn_no:1,ui_view:v,engine_result:{code:id},execution_engine:'dsl'};
  }else if(status==='succeeded'){
    event.es_result={driver:'test',matches:[{start:0,end:4,entity_type:'bond',full_name:'AAA',score:1}]};
  }
  events.push(event);
}
const reply=(obj,status=200)=>new Response(JSON.stringify(obj),{status});
window.WebSocket=undefined;
window.fetch=async(url,opts={})=>{
  const u=new URL(url,'http://localhost/'),path=u.pathname;
  if(!path.startsWith('/api/live/')){
    if(opts.method==='POST')calls.push(path);
    if(path==='/api/health')return reply({receiver:{status:'ok'}});
    if(path==='/api/presets')return reply({presets:[]});
    if(path.startsWith('/api/sessions/'))return reply({},404);
    return reply({});
  }
  if(revoked)return reply({},403);
  if(disabled)return reply({enabled:false,error:'LIVE_NOT_CONFIGURED'},503);
  if(fail)return reply({error:'OFFLINE'},503);
  if(path==='/api/live/state')return reply({...state});
  if(path==='/api/live/events'){
    streams.push(u.searchParams.get('stream_id'));
    const after=Number(u.searchParams.get('after'));
    calls.push(after);
    if(u.searchParams.get('limit')==='1'&&checkReply) return checkReply(after);
    const batch=events.filter(e=>e.seq>after).slice(0,pageSize);
    const next=batch.at(-1)?.seq||after;
    const out=reply({state:{...state},events:batch,next_cursor:next,has_more:next<state.cursor});
    if(initialPaused){
      initialPaused=false;
      return new Promise(resolve=>{stale=()=>resolve(out)});
    }
    return out;
  }
  if(path==='/api/live/resolve'){
    const body=JSON.parse(opts.body);
    resolutions.push({...body,header:new Headers(opts.headers).get('X-Tester-Live'),method:opts.method});
    if(resolution==='unavailable')return reply({error:'LIVE_CHECK_FAILED'},503);
    if(resolution==='sent')return reply({status:'succeeded',state:{...state}});
    if(resolution==='lost')return new Promise((_,reject)=>opts.signal.addEventListener('abort',()=>reject(Error('TIMEOUT'))));
    if(resolution==='conflict'){
      emit(body.id,FUND,'succeeded');state.busy=0;
      return reply({error:'LIVE_NOT_RESOLVABLE'},409);
    }
    emit(body.id,FUND,resolution);state.busy=0;
    return reply({state:{...state},status:resolution});
  }
  if(path==='/api/live/mode'){
    const body=JSON.parse(opts.body);
    controls.push({...body,credential:new Headers(opts.headers).get('X-Tester-Live')});
    if(deny){
      state.busy=1;
      return reply({error:'MODE_BUSY',state:{...state}},409);
    }
    state.mode=body.mode;
    ++state.version;
    const confirmation=reply({state:{...state}});
    if(holdMode)return new Promise(resolve=>{releaseMode=()=>resolve(confirmation)});
    return confirmation;
  }
  return reply({},404);
};
"""

_SETUP = r"""
const by=id=>originDoc.getElementById(id);
const check=(ok,tag)=>{if(!ok)throw Error(tag)};
const sleep=ms=>new Promise(res=>setTimeout(res,ms));
async function until(test,tag) {
  for(let n=0;n<100;n++){if(test())return;await sleep(50)}
  throw Error(tag);
}
const root=()=>by('live-host')?.shadowRoot;
const get=id=>root()?.getElementById(id);
const row=id=>root()?.querySelector('[data-message-id="m-'+id+'"]');
const mode=d=>get('live-mode-'+d);
const enter=()=>by('live-enter').click();
const leave=()=>get('live-exit').click();
const visible=node=>!!node&&node.getClientRects().length>0;
await sleep(35);
check(by('live-enter'),'MISSING_LIVE_ENTRY');
"""


@unittest.skipUnless(CHROME, 'Set HUAXIA_TEST_CHROMIUM to run the tester browser checks')
class LiveTesterUiTest(unittest.TestCase):
    def browser(self, scenario):
        html = (UI / 'tester_ui.html').read_text(encoding='utf-8')
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            script = UI / 'tester_live.js'
            if script.is_file():
                shutil.copyfile(script, root / script.name)
            page = html.replace('<head>', '<head><script>' + _FIXTURE + '</script>', 1)
            probe = '<script>addEventListener("load",async()=>{let outcome="PASS";try{' + _SETUP + scenario + r"""
            }catch(e){outcome=/^[A-Z_0-9]+$/.test(e.message)?e.message:e.name;}
            document.body.replaceChildren();
            document.body.dataset.check=outcome;});</script>
            """
            path = root / 'tester_ui.html'
            path.write_text(page.replace('</body>', probe + '</body>'), encoding='utf-8')
            run = subprocess.run([
                CHROME, '--headless', '--disable-dev-shm-usage', '--disable-gpu',
                '--disable-background-networking', '--no-first-run', '--no-default-browser-check',
                '--user-data-dir=' + str(root / 'profile'), '--window-size=1440,900',
                '--virtual-time-budget=26000', '--dump-dom', path.as_uri(),
            ], capture_output=True, timeout=55)
            self.assertEqual(run.returncode, 0)
            outcome = re.search(rb'data-check="([a-zA-Z0-9_]+)"', run.stdout)
            self.assertIsNotNone(outcome, 'browser did not complete the scenario')
            self.assertEqual(outcome.group(1), b'PASS')

    def test_modes_stay_separate_and_history_keeps_all_inquiries(self):
        self.browser(r"""
        by('msg-input').value='local draft';
        by('radio-peer').click();
        setBusy(true);
        state.busy=1;
        emit('A',FUND,'running');
        enter();
        await until(()=>row('A'),'NO_RUNNING_A');
        check(!get('msg-input')&&mode(BOND).disabled&&!get('live-exit').disabled,'BUSY_BLOCKED_LOCAL');
        leave();
        await sleep(80);
        check(visible(by('live-enter'))&&!by('live-enter').disabled,'LOCAL_LOCKED');
        setBusy(false);
        check(by('msg-input').value==='local draft'&&composerRole==='received','LOCAL_DRAFT_LOST');
        const n=calls.length;
        await sleep(2300);
        check(calls.length===n,'POLLING_AFTER_EXIT');
        state.busy=0;
        emit('A',FUND,'succeeded');
        enter();
        await until(()=>visible(get('mm-inquiries-wrap'))&&!mode(BOND).disabled,'A_NOT_COMPLETED');
        check(mode(FUND).classList.contains('active')&&controls.length===0,'AUTO_SWITCHED');
        get('mm-inquiries-tbody').children[1].click();
        check(get('mm-inquiry-id').textContent==='A-2'&&row('A').classList.contains('bond-focused'),'A_FOCUS');
        get('btn-focus-all-money').click();
        mode(BOND).click();
        await until(()=>mode(BOND).classList.contains('active'),'NO_MODE_CONFIRMATION');
        const req=controls[0];
        check(req.mode===BOND&&req.version===7&&req.operation_id&&req.stream_id==='feed-1'&&req.credential==='1','MODE_CONTRACT');
        emit('B',BOND,'succeeded');
        await until(()=>row('B'),'B_MISSING');
        row('B').click();
        const second=get('spot-active-bonds-grid').children[1];
        second.click();
        check(second.classList.contains('focused')&&get('res-inquiry-id').textContent==='B-2','SECOND_B_MISSING');
        get('btn-focus-all-bonds').click();
        const stable=row('A');
        stable.click();
        check(row('A')===stable&&visible(get('mm-inquiries-wrap'))&&mode(BOND).classList.contains('active'),'HISTORY_CHANGED_MODE');
        check(!root().querySelector('#chat-list strong')&&row('A').textContent.includes('<strong>'),'UNSAFE_TEXT');
        check(!get('mm-turn-indicator').textContent.includes('undefined'),'MISSING_ROLE');
        check(sessionTurns.length===0&&controls.length===1&&calls.every(x=>typeof x==='number'),'HISTORY_REPLAY');
        leave();
        check(by('msg-input').value==='local draft'&&composerRole==='received','LATE_OVERWRITE');
        """)

    def test_pagination_pending_updates_and_other_conversations(self):
        self.browser(r"""
        emit('A',FUND,'running');
        emit('B',BOND,'succeeded','room2');
        emit('A',FUND,'succeeded');
        emit('C',FUZZY,'succeeded','room2');
        emit('D',BOND,'failed','room1');
        enter();
        await until(()=>calls.includes(4)&&get('live-conversation')?.options.length===2,'PAGINATION');
        const change=i=>{const el=get('live-conversation');el.selectedIndex=i;el.dispatchEvent(new Event('change'))};
        if(!row('A'))change(1-get('live-conversation').selectedIndex);
        check(row('A')&&row('D')&&!row('C')&&root().querySelectorAll('#chat-list .msg-row').length===2,'DUPLICATE_OR_LEAK');
        row('A').click();
        get('mm-inquiries-tbody').children[1].click();
        emit('E',BOND,'succeeded');
        await until(()=>row('E'),'NEW_EVENT');
        check(row('A').classList.contains('selected')&&get('mm-inquiry-id').textContent==='A-2','POLL_STOLE_FOCUS');
        row('D').click();
        check(!visible(get('mm-inquiry-detail'))&&!visible(get('spot-inquiry-detail')),'STALE_RESULT');
        change(1-get('live-conversation').selectedIndex);
        row('C').click();
        check(visible(get('es-highlighted-text'))&&get('es-highlighted-text').querySelector('mark')?.textContent==='test','ES_HIGHLIGHT');
        check(row('B')&&!row('A')&&controls.length===0,'CONVERSATION_LEAK');
        """)

    def test_races_disconnect_stream_reset_and_read_only(self):
        self.browser(r"""
        initialPaused=true;
        emit('A',FUND,'succeeded');
        enter();await until(()=>!!stale,'STALE_SETUP');
        leave();await sleep(50);
        state.stream_id='feed-2';state.cursor=0;events=[];
        emit('B',BOND,'succeeded');
        enter();await until(()=>row('B'),'REOPEN');
        stale();await sleep(100);
        check(!row('A')&&row('B'),'LATE_RESPONSE');
        deny=true;
        mode(BOND).click();
        await until(()=>controls.length===1&&mode(BOND).disabled,'BUSY_CONFLICT');
        check(mode(FUND).classList.contains('active'),'BUSY_OVERWRITE');
        state.busy=0;state.can_switch=false;
        await sleep(2200);
        check(mode(BOND).disabled&&!get('live-exit').disabled,'OBSERVER_CONTROL');
        state.can_switch=true;
        await until(()=>!mode(BOND).disabled,'CAN_SWITCH_AGAIN');
        fail=true;await until(()=>mode(BOND).disabled,'OFFLINE_NOT_LOCKED');
        check(row('B')&&!get('live-exit').disabled,'DISCONNECTED_EXIT');
        state.stream_id='feed-3';state.cursor=0;events=[];
        emit('C',FUND,'succeeded');fail=false;
        await until(()=>row('C'),'RESET_CURSOR');
        check(!row('B')&&controls.length===1,'STALE_AFTER_STREAM_RESET');
        """)


    def test_reference_attachment_and_revoked_channel(self):
        self.browser(r"""
        emit('A',FUND,'succeeded');
        emit('B',BOND,'waiting_file');
        Object.assign(events[1],{reply_to_id:'A',reply_to_message_id:'m-A',message_type:'group',group_id:'QA',
          attachments:[{name:'<b>file</b>.png',type:'image'}]});
        enter();await until(()=>row('B'),'ATTACHMENT_MESSAGE');
        check(row('B').textContent.includes('<b>file</b>.png')&&!row('B').querySelector('b'),'ATTACHMENT_MISSING');
        row('B').querySelector('.live-reply').click();
        check(row('A').classList.contains('selected')&&visible(get('mm-inquiries-wrap')),'REPLY_TARGET');
        revoked=true;
        await until(()=>!row('A')&&mode(FUND).disabled,'REVOKED_STALE');
        check(!visible(get('mm-inquiries-wrap'))&&!get('live-exit').disabled,'REVOKED_DETAILS');
        check(!root().textContent.includes('A-2'),'REVOKED_HIDDEN_CONTENT');
        leave();
        check(!by('live-host'),'HIDDEN_DUPLICATE_VIEW');
        """)

    def test_paged_history_preserves_scroll_and_new_results_are_scoped(self):
        self.browser(r"""
        pageSize=100;
        for(let i=0;i<203;i++)emit('R'+i,FUND,'succeeded');
        by('tab-money').click();
        await until(()=>loadedSessionKey.startsWith('money_market::'),'LOCAL_READY');
        by('cnt-inquiry').textContent='77';
        by('delivery-json').textContent='local-only';
        enter();await until(()=>row('R202'),'RECOVER_LARGE_GAP');
        check(root().querySelectorAll('#chat-list .msg-row').length===100&&!row('R0'),'UNBOUNDED_DOM');
        get('live-older').click();
        get('live-older').click();
        check(row('R0')&&root().querySelectorAll('#chat-list .msg-row').length===203,'EARLY_HISTORY');
        row('R1').click();
        const oldY=get('chat-list').scrollTop;
        emit('S',BOND,'succeeded');
        events.at(-1).turn.downstream_deliveries=[{route:'inquiry',payload:{proof:'live-only'}}];
        await until(()=>row('S'),'RECOVER_AFTER_BROWSE');
        check(row('R1').classList.contains('selected')&&get('chat-list').scrollTop===oldY,'SCROLL_LOST');
        row('S').click();
        get('rp-inquiry').click();
        check(get('cnt-inquiry').textContent==='1'&&get('delivery-json').textContent.includes('live-only'),'LIVE_DELIVERY');
        leave();
        check(by('cnt-inquiry').textContent==='77'&&by('delivery-json').textContent==='local-only','DELIVERY_LEAK');
        """)


    def test_unconfigured_is_not_a_transient_reconnect(self):
        self.browser(r"""
        emit('A',FUND,'succeeded');
        enter();await until(()=>row('A'),'NO_FIRST_A');
        disabled=true;
        await until(()=>!row('A')&&mode(BOND).disabled,'NO_CHANNEL_CLEAR');
        check(!get('live-exit').disabled,'CANNOT_LEAVE_DISABLED');
        leave();
        disabled=false;
        enter();await until(()=>row('A'),'RESTORE_FEED');
        check(streams.length>1&&streams.every(id=>id==='feed-1'),'WRONG_STREAM');
        """)

    def test_quoted_event_may_arrive_later_in_revision_order(self):
        self.browser(r"""
        pageSize=1;
        emit('B',BOND,'succeeded');
        Object.assign(events[0],{position:2,reply_to_id:'A',reply_to_message_id:'m-A'});
        emit('A',FUND,'succeeded');
        events[1].position=1;
        enter();await until(()=>row('A')&&row('B'),'PAGE_ORDER');
        check(root().querySelector('#chat-list .msg-row')===row('A'),'REORDER_FAILED');
        row('B').querySelector('.live-reply').click();
        check(row('A').classList.contains('selected'),'REFERENCE_DISABLED');
        """)

    def test_late_control_ack_cannot_overwrite_newer_mode_or_local_page(self):
        self.browser(r"""
        emit('A',FUND,'succeeded');
        enter();await until(()=>!mode(BOND)?.disabled&&row('A'),'FEED_READY');
        holdMode=true;
        mode(BOND).click();
        await until(()=>releaseMode!==null,'MISSING_SWITCH_REQUEST');
        check(mode(FUND).classList.contains('active')&&mode(FUZZY).disabled&&!get('live-exit').disabled,'PREMATURE_MODE');
        leave();
        by('msg-input').value='kept';
        state.version=9;state.mode=FUZZY;
        enter();await until(()=>mode(FUZZY)?.classList.contains('active'),'RECONNECT_MODE');
        releaseMode();await sleep(150);
        check(mode(FUZZY).classList.contains('active')&&controls.length===1,'STALE_CONTROL');
        leave();
        check(by('msg-input').value==='kept','STALE_CONTROL_LOCAL');
        """)


    def test_only_controller_can_manually_resolve_selected_unknown(self):
        self.browser(r"""
        state.busy=2;state.can_switch=false;
        emit('A',FUND,'unknown');emit('B',FUND,'running');
        enter();await until(()=>row('B'),'B_RUNNING');
        check(!visible(get('live-resolve')),'CANNOT_RESOLVE_RUNNING');
        row('A').click();
        check(!visible(get('live-resolve')),'OBSERVER_CAN_RESOLVE');
        state.can_switch=true;
        await until(()=>visible(get('live-resolve')),'MISSING_RESOLVE');
        row('B').click();
        check(!visible(get('live-resolve')),'UNSAFE_SELECTION_CHANGE');
        row('A').click();
        let asked=0;
        window.confirm=()=>{asked++;return false};
        get('live-resolve').click();
        check(asked===1&&resolutions.length===0,'RESOLVED_WITHOUT_CONFIRMATION');
        window.confirm=()=>true;
        get('live-resolve').click();
        await until(()=>row('A').dataset.sequence==='3','FINAL_NOT_RELOADED');
        const body=resolutions[0];
        check(body.stream_id==='feed-1'&&body.id==='A'&&body.seq===1&&body.confirmed===true&&
          body.header==='1'&&body.method==='POST','WRONG_RESOLUTION_TICKET');
        check(!visible(get('live-resolve'))&&controls.length===0&&resolutions.length===1,'RESOLUTION_REPLAYED');
        check(!by('btn-parse-release').matches(':not([hidden])'),'LOCAL_GUARD_CHANGED');
        """)

    def test_resolve_conflict_recovers_original_result(self):
        self.browser(r"""
        state.busy=1;resolution='conflict';window.confirm=()=>true;
        emit('A',FUND,'unknown');
        enter();await until(()=>visible(get('live-resolve')),'MISSING_RESOLVE');
        get('live-resolve').click();
        await until(()=>visible(get('mm-inquiries-wrap')),'MISSED_LATE_RESULT');
        check(!visible(get('live-resolve'))&&resolutions.length===1&&!mode(BOND).disabled,'CONFLICT_REPLAYED');
        """)

    def test_resolution_timeout_never_reposts_or_blocks_local(self):
        self.browser(r"""
        state.busy=1;resolution='lost';window.confirm=()=>true;
        emit('A',FUND,'unknown');
        enter();await until(()=>visible(get('live-resolve')),'MISSING_RESOLVE');
        get('live-resolve').click();
        check(!get('live-exit').disabled&&mode(BOND).disabled,'RESOLUTION_LOCKED_LOCAL');
        await sleep(11500);
        check(resolutions.length===1&&!visible(get('live-resolve')),'TIMEOUT_RETRIED');
        leave();await sleep(100);
        check(visible(by('live-enter'))&&!by('live-enter').disabled,'EXIT_AFTER_TIMEOUT');
        enter();await sleep(1200);
        check(resolutions.length===1&&!visible(get('live-resolve')),'REOPEN_RETRIED');
        check(visible(get('live-recheck')),'NO_TIMEOUT_RECOVERY');
        emit('A',FUND,'succeeded');state.busy=0;
        await until(()=>visible(get('mm-inquiries-wrap')),'LATE_RECOVERY_LOST');
        """)


    def test_long_channel_cannot_cover_or_push_out_return_button(self):
        self.browser(r"""
        state.channel='CHAN'.repeat(400);
        emit('A',FUND,'running');
        state.busy=1;
        enter();await until(()=>row('A'),'CHANNEL');
        const r=get('live-exit').getBoundingClientRect(),c=get('live-channel').getBoundingClientRect();
        check(r.right<=innerWidth&&r.bottom<=innerHeight&&c.width<=innerWidth&&
          root().elementFromPoint(r.x+r.width/2,r.y+r.height/2)===get('live-exit'),'UNREACHABLE_RETURN');
        leave();
        check(visible(by('live-enter')),'RETURN_FAILED');
        """)


    def test_failed_resolution_requires_fresh_matching_snapshot_and_confirmation(self):
        self.browser(r"""
        state.busy=1;resolution='unavailable';
        let asks=0;window.confirm=()=>{asks++;return true};
        emit('other',BOND,'succeeded');emit('A',FUND,'unknown');
        enter();await until(()=>visible(get('live-resolve')),'NO_RESOLVE');
        get('live-resolve').click();get('live-resolve').click();
        await until(()=>visible(get('live-recheck')),'NO_MANUAL_RECHECK');
        check(resolutions.length===1&&!visible(get('live-resolve')),'RETRY_TOO_EARLY');
        let lookups=0;
        checkReply=after=>{
          lookups++;
          return reply({state:{...state},events:[{...events[1],id:'wrong'}]});
        };
        get('live-recheck').click();
        await until(()=>lookups===1&&visible(get('live-recheck')),'MISSING_LOOKUP');
        check(resolutions.length===1&&!visible(get('live-resolve')),'WRONG_RECEIPT');
        checkReply=after=>{
          if(after===1)lookups++;
          return reply({state:{...state},events:[events[1]]});
        };
        get('live-recheck').click();
        await until(()=>visible(get('live-resolve')),'NO_RECONFIRM');
        check(lookups===2&&resolutions.length===1,'AUTO_POST');
        resolution='failed';get('live-resolve').click();
        await until(()=>row('A').dataset.sequence==='3','NO_FINAL');
        check(asks===2&&resolutions.length===2&&resolutions.every(e=>e.id==='A'&&e.seq===2),'SECOND_CONFIRM_MISSING');
        """)

    def test_acknowledged_resolution_is_not_rearmed_before_event_arrives(self):
        self.browser(r"""
        state.busy=1;resolution='sent';window.confirm=()=>true;
        emit('A',FUND,'unknown');enter();
        await until(()=>visible(get('live-resolve')),'NO_RESOLVE');
        get('live-resolve').click();await sleep(1600);
        leave();enter();await sleep(1400);
        check(!visible(get('live-resolve'))&&!visible(get('live-recheck'))&&resolutions.length===1,'ACK_REPLAY');
        emit('A',FUND,'succeeded');state.busy=0;
        await until(()=>visible(get('mm-inquiries-wrap')),'NO_EVENT');
        """)
