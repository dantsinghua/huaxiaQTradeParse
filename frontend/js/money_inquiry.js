/** 只在同一会话、代次和已选轮次以内查找资金询价的同版本结果。 */
function matches(row, id) {
  return Boolean(row && row.inquiry_id === id);
}

function linkedRows(turn, id) {
  const rows = (turn.business_rows || []).filter(row => matches(row, id));
  if (rows.length) return rows;
  // 简表没有该笔时，可用接口明确声明逐行对应的宽表关联。缺标识、长度不符均不猜测。
  const { money_rows: details, money_row_links: links } = turn.ui_view;
  if (!Array.isArray(details) || !Array.isArray(links) || links.length !== details.length) return [];
  return links.flatMap((link, i) => {
    const row = details[i];
    if (!row || !matches(link, id)) return [];
    return [{
      inquiry_id: id, deal_id: link.deal_id, intent_category: row['意图'],
      repo_direction: row['回购方向'], our_direction: row['交易方向'], tenor: row['期限'],
      our_rate_pct: row['我方报价'], our_amount_wan: row['我方报量'],
      counter_rate_pct: row['对方报价'], counter_amount_wan: row['对方报量'],
      our_account: row['本方户'], counterparty_name: row['对方户'], settlement_speed: row['清算速度'],
      // 宽表只有清算速度。原文与基准日只取该行关联显式给出的值，缺失留空，不伪造 T+0。
      settlement_raw: link.settlement_raw ?? row['清算原文'], settlement_base_date: link.settlement_base_date ?? row['清算基准日'],
    }];
  });
}

function recordForInquiry(record, id) {
  // 旧接口的模糊匹配来自本轮主单，不能将该实体当作其他询价的匹配结果。
  const result = { ...record };
  for (const key of ['our_account_entity', 'counterparty_account_entity', 'counterparty_institution_entity']) {
    if (!matches(result[key], id)) delete result[key];
  }
  return result;
}

export function projectMoneyInquiry(turns, selectedIndex, id) {
  const turn = turns[selectedIndex];
  if (!turn || turn.domain !== 'money_market' || !turn.session_id || !id) return null;
  const candidates = (turn.ui_view.money_inquiries || []).filter(row => matches(row, id));
  if (candidates.length !== 1) return null;
  const item = candidates[0];
  const amendments = [];
  const sourceTurns = [];
  const refs = new Set([item.created_message_id, item.updated_message_id, ...(item.source_message_ids || [])].filter(Boolean));
  let source = null;
  let rows = [];
  for (const candidate of turns) {
    if (candidate.domain !== turn.domain || candidate.session_id !== turn.session_id ||
        (candidate.session_epoch ?? '') !== (turn.session_epoch ?? '') ||
        !(candidate.turn_no <= turn.turn_no)) continue;
    const view = candidate.ui_view;
    const match = (view.money_inquiries || []).find(row => matches(row, id));
    if (!match || (match.version != null && item.version != null && match.version > item.version)) continue;
    const linked = linkedRows(candidate, id);
    if (refs.has(view.message_id) || match.is_current_turn || linked.length) sourceTurns.push(candidate.turn_no);
    for (const change of view.money_amendments || []) {
      if (change.target_id === id || (match.business_quote_id && change.target_id === match.business_quote_id)) {
        amendments.push({ ...change, sourceTurn: candidate.turn_no });
      }
    }
    if (linked.length && (candidate === turn || (item.version != null && match.version === item.version)) &&
        (!source || candidate.turn_no > source.turn_no)) {
      source = candidate;
      rows = linked;
    }
  }
  const v = source?.ui_view || {};
  const linkedToItem = row => matches(row, id) || (!row.inquiry_id && row.target_ref === id);
  const riskFlags = [...(source?.risk_flags || []), ...(source?.review_flags || []),
    ...(source?.parser?.risk_flags || [])].filter(linkedToItem);
  const codes = [...new Set(riskFlags.map(flag => flag.code).filter(Boolean))].join('、');
  const quotes = new Set([item.quote_id, ...(item.related_quote_ids || [])].filter(Boolean));
  return {
    domain: turn.domain, sourceTurn: source?.turn_no, sourceTurns: sourceTurns.sort((a, b) => a - b),
    execution_engine: source?.execution_engine, parser: { fast_path: source?.parser?.fast_path },
    risk_flags: riskFlags, business_rows: rows.map(row => ({
      ...row, risk_flags_text: codes,
      // 同编号同版本的询价已记录清算原文/基准日时补齐；行内已有值优先。
      settlement_raw: row.settlement_raw ?? item.settlement_raw,
      settlement_base_date: row.settlement_base_date ?? item.settlement_base_date,
    })),
    engine_result: { deal_results: (source?.engine_result?.deal_results || []).filter(row => matches(row, id)) },
    ui_view: {
      ...item, inquiry_status: item.status || item.inquiry_status, inquiry_status_cn: item.status_cn || item.inquiry_status_cn,
      intent_cn: item.version == null ? '未记录版本' : 'v' + item.version,
      money_amendments: amendments,
      repo_deals: (v.repo_deals || []).filter(row => matches(row, id)).map(row => recordForInquiry(row, id)),
      money_collaterals: (v.money_collaterals || []).filter(row => matches(row, id)).map(row => recordForInquiry(row, id)),
      money_quotes: (v.money_quotes || []).filter(row => matches(row, id) || (!row.inquiry_id && quotes.has(row.quote_id))),
      es_entities: { ...v.es_entities, items: (v.es_entities?.items || []).filter(linkedToItem) },
    },
  };
}
