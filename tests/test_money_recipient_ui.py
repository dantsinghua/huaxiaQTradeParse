"""合成快照验证接收方、同条多笔询价与前五列，不触发实际解析或投递。"""
from __future__ import annotations

import os
from pathlib import Path
import re
import shutil
import subprocess
import tempfile
import unittest


CHROME = os.environ.get('HUAXIA_TEST_CHROMIUM') or shutil.which('chromium') or shutil.which('google-chrome')
ROOT = Path(__file__).resolve().parents[1] / 'huaxia'
SCRIPT = r"""
const moneyId='a'.repeat(32), spotId='b'.repeat(32);
const moneyMessage={key:'m1',sender:'我方',receiver:'对方',seq:0,time:'12:14:00',text:'第一条\n第二条',sheet:'S',row:2,state:'done',verdict:'pass',seconds:.1};
const spotMessage={...moneyMessage,sender:'合成甲',receiver:'接收乙',text:'独立消息'};
const keys='发送方 接收方 序号 消息时间 消息内容 意图 交易方向 回购方向 期限 我方报价 我方报量 对方报价 对方报量 成交价格 成交量 本方户 对方户 清算速度 押券要求 债券代码 债券简称 是否可质押 折扣'.split(' ');
const first={意图:'行情',交易方向:'借',期限:'7D',我方报价:0,我方报量:500,折扣:0};
const second={意图:'询价',交易方向:'出',期限:'14D',我方报价:-.2,我方报量:300,折扣:95};
const meta={发送方:'我方',接收方:'对方',序号:0,消息时间:'12:14:00',消息内容:moneyMessage.text};
const turn={domain:'money_market',turn_no:1,execution_engine:'dsl',business_rows:[{intent_category:'行情',sub_intent:'我方发布行情'}],
  ui_view:{intent_cn:'回购市场报价',primary_intent_cn:'市场行情',money_inquiries:[{inquiry_id:'I1'},{inquiry_id:'I2'}],
           money_rows:[{...meta,...first},{...meta,...second}],sender_name:'我方',raw_text:moneyMessage.text},
  engine_result:{diag:'keep-original'}};
const getEl=id=>document.getElementById(id);
const waitPage=()=>new Promise(resolve=>setTimeout(resolve,50));
const check=(ok,reason)=>{if(!ok)throw Error(reason)};
function checkRows(root, expectedIntents = null){
 const table=root.querySelector('.money-table');
 check(table&&[...table.querySelectorAll('thead th')].map(c=>c.textContent).join('|')===keys.join('|'),'HEADERS');
 const actual=table.querySelectorAll('tr[data-kind=actual]');
 check(actual.length===2,'TWO_ROWS');
 check([...actual].every(r=>r.cells.length===23&&[...r.cells].slice(0,5).map(c=>c.textContent).join('|')===Object.values(meta).join('|')),'ORIGIN');
 check([...actual].every((r, rowIndex)=>r.cells[5].textContent===(expectedIntents === null ? '询价' : expectedIntents[rowIndex]))&&actual[0].cells[8].textContent==='7D'&&actual[1].cells[8].textContent==='14D','INQUIRIES');
 check(actual[0].cells[22].textContent==='0%'&&actual[1].cells[22].textContent==='95%'&&actual[1].cells[9].textContent==='-0.2%','UNITS');
}
const response=data=>({ok:true,status:200,json:async()=>structuredClone(data)});
const service={enabled:true,stream_id:'test',mode:'money_market',version:1,busy:0,can_switch:true};
window.WebSocket=class{close(){}};
window.fetch=async path=>{
 if(path==='/api/batch/tasks')return response({tasks:[]});
 if(path.startsWith('/api/batch/')){
  const money=path.includes('/money/'),row=money?moneyMessage:spotMessage;
  const details=[first,second].map(actual=>({actual,gold:actual,status:'passed',used:{},reason:'',bad:[]}));
  if(path.includes('/rows/'))return response({row,details:money?details:[]});
  return response({domain:money?'money_market':'spot_bond',id:money?moneyId:spotId,rows:[row],mode:'gold',phase:'completed',reset:true,version:1,
    metrics:{total:1,completed:1,failed:0,matched:1,passed:2,graded:2,graded_messages:1,passed_messages:1,accuracy:1,message_accuracy:1,elapsed_ms:100,average_ms:100}});
 }
 if(path.startsWith('/api/sessions/'))return response({turns:[turn]});
 if(path.startsWith('/api/live/state'))return response(service);
 if(path.startsWith('/api/live/events'))return response({state:service,next_cursor:1,has_more:false,events:[{turn,id:'A',seq:1,position:1,message_id:'Q',conversation_id:'c',raw_text:moneyMessage.text,
    mode:'money_market',version:1,status:'succeeded',message_direction:'sent',account_id:'qa',our_party:'我方',counterparty:'对方'}]});
 if(path==='/api/health')return response({receiver:{status:'ok'},tester_config:{default_domain:'money_market'}});
 if(path==='/api/presets')return response({presets:[]});
 return response({});
};
async function openModal(tabId){
 const modal=getEl('create-batch-modal');
 if(modal&&modal.hidden){getEl('open-create-modal').click();await waitPage();}
 if(tabId){getEl(tabId).click();await waitPage();}
}
async function uploadSample(){
 const input=getEl('file');
 Object.defineProperty(input,'files',{configurable:true,value:[new File(['ok'],'demo.xlsx')]});
 input.dispatchEvent(new Event('change'));
 await waitPage();
}
"""


@unittest.skipUnless(CHROME, '需要 HUAXIA_TEST_CHROMIUM 或本地 Chromium')
class RecipientUI(unittest.TestCase):
    def browse(self, body, batch=True):
        page = 'tester_batch_ui.html' if batch else 'tester_ui.html'
        with tempfile.TemporaryDirectory() as temp:
            d = Path(temp)
            for script in ['tester_live.js', 'tester_money.js']:
                shutil.copyfile(ROOT / script, d / script)
            html = (ROOT / page).read_text(encoding='utf8').replace('src="/tester_money.js"', 'src="tester_money.js"')
            html = html.replace('</head>', '<script>' + SCRIPT + '</script></head>', 1)
            test = """<script>(async()=>{await waitPage();""" + body + """
              document.documentElement.dataset.qaStatus='PASS'
            })().catch(e=>{document.documentElement.dataset.qaStatus=/^[A-Z_]+$/.test(e.message)?e.message:'JS_ERROR'});</script>"""
            target = d / 'case.html'
            target.write_text(html.replace('</body>', test + '</body>', 1),encoding='utf8')
            proc = subprocess.run([CHROME, '--headless', '--disable-gpu', '--disable-dev-shm-usage',
                                   '--disable-background-networking', f'--user-data-dir={d / "profile"}',
                                   '--window-size=1440,900', '--virtual-time-budget=2000',
                                   '--dump-dom', target.as_uri() + ('' if batch else '#money')],
                                  cwd=d, timeout=30, stdout=subprocess.PIPE,stderr=subprocess.DEVNULL)
            self.assertEqual(proc.returncode, 0)
            code = re.search(rb'<html[^>]*data-qa-status="([A-Z_]+)"',proc.stdout)
            self.assertEqual(code[1].decode() if code else 'NO_STATUS','PASS')

    def test_five_original_columns_and_spot_receiver(self):
        self.browse(r"""
        await openModal('batch-spot');
        check(getEl('setup').textContent.includes('5 列')&&getEl('gold-title').textContent.includes('18 列'),'SPOT_COLUMNS');
        await uploadSample();
        for (const sel of ['#rows .message','#details .origin']){
          const text=document.querySelector(sel).textContent;
          check(text.includes('合成甲')&&text.includes('接收乙')&&text.indexOf('合成甲')<text.indexOf('接收乙'),'SPOT_RECEIVER');
        }
        """)

    def test_money_receiver_both_sides_and_multi_inquiry(self):
        self.browse(r"""
        await openModal('batch-money');
        check(getEl('gold-title').textContent.includes('23 列')&&getEl('role-hint').textContent.includes('接收方'),'MONEY_COLUMNS');
        await uploadSample();
        for(const sel of ['#rows .message','#details .origin']) check(document.querySelector(sel).textContent.includes('对方'),'MONEY_RECEIVER');
        const batchIntents = [first,second].map(row => row['意图']);
        checkRows(getEl('details'), batchIntents);
        const gold=getEl('details').querySelectorAll('tr[data-kind=gold]');
        check(gold.length===2&&[...gold].every((r, rowIndex)=>r.cells[1].textContent==='对方'&&r.cells[5].textContent===batchIntents[rowIndex]),'GOLD_RECEIVER');
        getEl('details').querySelector('.money-jumps button:last-child').click();
        const header=getEl('details').querySelector('.money-table thead tr');
        check(Math.abs(header.cells[0].getBoundingClientRect().right-header.cells[18].getBoundingClientRect().left)<2,'PLEDGE_JUMP');
        """)

    def test_local_and_live_use_the_same_roles_and_multiple_inquiries(self):
        self.browse(r"""
        checkRows(getEl('money-inspector-group'));
        check(getEl('mm-intent-cn').textContent==='询价'&&getEl('mm-biz-tbody').querySelector('strong').textContent==='询价','INTENT_LABEL');
        check(getEl('mm-raw-json').textContent.includes('keep-original'),'ORIGINAL_JSON');
        getEl('live-enter').click();
        await waitPage();
        const live=getEl('live-host').shadowRoot;
        checkRows(live.getElementById('money-inspector-group'));
        check(live.getElementById('mm-inquiries-tbody').rows.length===2,'KEEP_INQUIRIES');
        live.getElementById('live-exit').click();
        checkRows(getEl('money-inspector-group'));
        """,batch=False)
