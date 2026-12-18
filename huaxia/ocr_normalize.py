"""OCR 转录同义词归一化（现券、资金共用）。

只作用于 OCR 转录出的文本（视觉模型 F-E 输出、引擎图片转录入口、资金 OCR 结果），聊天原文不动。
两步，均按词边界/数字上下文替换，不碰中文、券名券码：

1. 数字上下文（等长替换，位置与原文一一对应）：全角数字/全角小数点 → 半角；数字之间的「，」→「,」；
   「2。35」这类单个整数位后的「。」→「.」；数串（以数字开头，到非字母数字或单位 k/w/e/kw/ed 为止）内连续的 O/o → 0、l/I → 1
   （5OOO万、1OO0、2.O5O、2l00）。
2. 方向词等同义词：0fr/。fr/olr → ofr；6id/b1d/bld → bid；以及 offer、done、tkn、gvn 的常见误识。
   变体两侧不能紧挨 ASCII 字母；以数字/符号开头的变体左侧也不能是数字或小数点；
   以字母开头的变体不能左右同时紧挨数字（避免改到「21bld01」这类券名）。

词表可配置：默认读取仓库内 datasets/ocr/ocr_synonyms.json；环境变量 HUAXIA_OCR_SYNONYMS_PATH 可指向别的文件；
都读不到时用本模块内置的 DEFAULT_OCR_SYNONYMS；Dify 代码节点内（_DIFY_SANDBOX 或无 __file__）不读文件、不 import os，直接用内置词表。

接口：
    normalize_ocr_text(text, synonyms=None) -> (normalized_text, replacements)
    ocr_normalization_trace(text, synonyms=None) -> {'ocr_text_raw', 'ocr_text_normalized', 'ocr_replacements'}
    load_ocr_synonyms(path=None) -> dict
"""
from __future__ import annotations

import json
import re

OCR_SYNONYMS_ENV = 'HUAXIA_OCR_SYNONYMS_PATH'
OCR_SYNONYMS_DEFAULT_RELPATH = 'datasets/ocr/ocr_synonyms.json'

DEFAULT_OCR_SYNONYMS: dict = {
    'version': 1,
    'words': {
        'ofr': ['0fr', '0f r', 'o fr', '。fr', '．fr', 'olr', '0lr', 'ofi', '0fi', 'oft', '0ft', 'qfr', 'ofг'],
        'bid': ['6id', 'b1d', 'bld', 'b!d', '6ld', 'b|d', '6!d', 'bjd', 'b i d'],
        'offer': ['0ffer', 'offcr', '0ffcr', 'oflfer', 'ofler', '0fler'],
        'done': ['d0ne', 'd0n e', 'don3', 'd0n3'],
        'tkn': ['tkm', 'lkn', '1kn', 'tk n'],
        'gvn': ['gvm', '9vn', 'qvn', 'gv n', '9vm'],
    },
    'digit_rules': {
        'fullwidth_digits': True,
        'comma_between_digits': True,
        'cn_period_decimal': True,
        'letter_o_in_digits': True,
        'letter_l_in_digits': True,
    },
}

_OCR_SYN_CACHE: dict = {}


def _ocr_in_sandbox() -> bool:
    """Dify 沙箱约定：构建期注入 _DIFY_SANDBOX=True，或代码没有 __file__（内联到 code 节点）。沙箱里不能 import os。"""
    return bool(globals().get('_DIFY_SANDBOX')) or '__file__' not in globals()


def _ocr_default_config_path():
    if _ocr_in_sandbox():
        return None
    try:
        import os
        env_p = os.environ.get(OCR_SYNONYMS_ENV)
        if env_p:
            return env_p
        here = globals().get('__file__')
        if here:
            root = os.path.dirname(os.path.dirname(os.path.abspath(here)))
            return os.path.join(root, *OCR_SYNONYMS_DEFAULT_RELPATH.split('/'))
    except Exception:
        return None
    return None


def _ocr_merge_config(base: dict, override: dict) -> dict:
    out = {'version': override.get('version', base.get('version', 1)), 'words': {}, 'digit_rules': dict(base.get('digit_rules') or {})}
    words = override.get('words') if isinstance(override.get('words'), dict) else base.get('words') or {}
    for canon, variants in words.items():
        if isinstance(variants, list):
            out['words'][str(canon)] = [str(v) for v in variants if str(v).strip()]
    if isinstance(override.get('digit_rules'), dict):
        out['digit_rules'].update({k: bool(v) for k, v in override['digit_rules'].items()})
    return out


def load_ocr_synonyms(path: str | None = None) -> dict:
    """读取同义词库：path → 环境变量 HUAXIA_OCR_SYNONYMS_PATH → 仓库 datasets/ocr/ocr_synonyms.json → 内置默认。
    文件里给出的 words 整体替换内置词表，digit_rules 逐项覆盖。读不到或格式不对时用内置默认。"""
    if _ocr_in_sandbox():
        return DEFAULT_OCR_SYNONYMS
    p = path or _ocr_default_config_path()
    if not p:
        return DEFAULT_OCR_SYNONYMS
    try:
        import os
        mtime = os.path.getmtime(p)
        key = (p, mtime)
        if key in _OCR_SYN_CACHE:
            return _OCR_SYN_CACHE[key]
        with open(p, encoding='utf-8') as fh:
            doc = json.load(fh)
        if not isinstance(doc, dict):
            return DEFAULT_OCR_SYNONYMS
        cfg = _ocr_merge_config(DEFAULT_OCR_SYNONYMS, doc)
        _OCR_SYN_CACHE[key] = cfg
        return cfg
    except Exception:
        return DEFAULT_OCR_SYNONYMS


_OCR_FW_TABLE = {ord(c): ord(c) - 0xFEE0 for c in '０１２３４５６７８９'}
_OCR_FW_TABLE[ord('．')] = ord('.')
_OCR_NUM_TOKEN_RE = re.compile(
    r'(?<![A-Za-z0-9.,])([0-9][0-9OoIl.,]*)(?=$|[^A-Za-z0-9]|(?:[kK][wW]|[eE][dD]|[kKwWeE])(?![A-Za-z0-9]))'
)


def _ocr_digit_pass(text: str, rules: dict, reps: list) -> str:
    chars = list(text)

    def put(i: int, new: str, rule: str):
        if chars[i] != new:
            reps.append({'stage': 'digit', 'rule': rule, 'start': i, 'end': i + 1, 'original': chars[i], 'replacement': new})
            chars[i] = new

    if rules.get('fullwidth_digits', True):
        for i, ch in enumerate(chars):
            if ord(ch) in _OCR_FW_TABLE:
                # 全角小数点只在数字之间才换
                if ch == '．':
                    prev_d = i > 0 and (chars[i - 1].isdigit())
                    next_d = i + 1 < len(chars) and (chars[i + 1].isdigit() or ord(chars[i + 1]) in _OCR_FW_TABLE)
                    if not (prev_d and next_d):
                        continue
                put(i, chr(_OCR_FW_TABLE[ord(ch)]), 'fullwidth_digits')
    s = ''.join(chars)
    do_o = rules.get('letter_o_in_digits', True)
    do_l = rules.get('letter_l_in_digits', True)
    if do_o or do_l:
        # 以数字开头、由数字/小数点/O/o/l/I 组成的数串（左侧不挨字母、数字、小数点；右侧到非字母数字或单位 k/w/e 为止），
        # 串内连续的 O/o → 0、l/I → 1（5OOO万、1OO0、2.O5O、2l00）；「25国开O1」「MTN001」这类券名不在数串里
        for m in _OCR_NUM_TOKEN_RE.finditer(s):
            for k in range(m.start(1), m.end(1)):
                ch = chars[k]
                if do_o and ch in 'Oo':
                    put(k, '0', 'letter_o_in_digits')
                elif do_l and ch in 'lI':
                    put(k, '1', 'letter_l_in_digits')
        s = ''.join(chars)
    if rules.get('comma_between_digits', True):
        for m in re.finditer(r'(?<=[0-9])，(?=[0-9])', s):
            put(m.start(), ',', 'comma_between_digits')
        s = ''.join(chars)
    if rules.get('cn_period_decimal', True):
        for m in re.finditer(r'(?<![0-9.])[0-9]。(?=[0-9]{1,4}(?![0-9.]))', s):
            put(m.start() + 1, '.', 'cn_period_decimal')
        s = ''.join(chars)
    return s


def _ocr_variant_pattern(variant: str) -> str:
    parts = [re.escape(p) for p in variant.split()]
    core = r'\s?'.join(parts) if len(parts) > 1 else parts[0]
    if variant[:1].isalpha() and variant[:1].isascii():
        # 字母开头：左右不挨 ASCII 字母，且不能左右同时挨数字
        return rf'(?<![A-Za-z])(?:(?<![0-9]){core}(?![A-Za-z])|{core}(?![A-Za-z0-9]))'
    return rf'(?<![A-Za-z0-9.]){core}(?![A-Za-z])'


def _ocr_word_regex(words: dict):
    key = tuple((k, tuple(v)) for k, v in sorted(words.items()))
    cached = _OCR_SYN_CACHE.get(('re', key))
    if cached is not None:
        return cached
    entries = []
    for canon, variants in words.items():
        for v in variants:
            if v.lower() == canon.lower():
                continue
            entries.append((v, canon))
    entries.sort(key=lambda x: -len(x[0]))
    if not entries:
        _OCR_SYN_CACHE[('re', key)] = (None, {})
        return None, {}
    groups = []
    lookup = {}
    for idx, (v, canon) in enumerate(entries):
        groups.append(f'(?P<v{idx}>{_ocr_variant_pattern(v)})')
        lookup[f'v{idx}'] = canon
    rx = re.compile('|'.join(groups), re.I)
    _OCR_SYN_CACHE[('re', key)] = (rx, lookup)
    return rx, lookup


def normalize_ocr_text(text, synonyms: dict | None = None) -> tuple[str, list[dict]]:
    """OCR 转录文本归一化。返回 (归一化文本, 替换明细)。

    替换明细每项：{'stage': 'digit'|'word', 'rule', 'start', 'end', 'original', 'replacement'}，
    start/end 是在原始转录文本中的位置（数字阶段等长替换，位置不变）。"""
    if not isinstance(text, str) or not text:
        return text if isinstance(text, str) else ('' if text is None else str(text)), []
    cfg = synonyms if isinstance(synonyms, dict) else load_ocr_synonyms()
    reps: list[dict] = []
    s = _ocr_digit_pass(text, cfg.get('digit_rules') or {}, reps)
    rx, lookup = _ocr_word_regex(cfg.get('words') or {})
    if rx is None:
        return s, reps
    out = []
    last = 0
    for m in rx.finditer(s):
        canon = lookup.get(m.lastgroup or '', None)
        if canon is None:
            continue
        orig = m.group(0)
        if orig.lower() == canon.lower():
            continue  # 只差大小写的规范词本身不动
        letters = [c for c in orig if c.isalpha() and c.isascii()]
        new = canon.upper() if letters and all(c.isupper() for c in letters) and len(letters) >= 2 else canon
        if orig == new:
            continue
        out.append(s[last:m.start()])
        out.append(new)
        last = m.end()
        reps.append({'stage': 'word', 'rule': f'word:{canon}', 'start': m.start(), 'end': m.end(), 'original': orig, 'replacement': new})
    out.append(s[last:])
    return ''.join(out), reps


def ocr_normalization_trace(text, synonyms: dict | None = None) -> dict:
    """返回留痕三件套：ocr_text_raw / ocr_text_normalized / ocr_replacements。"""
    raw = text if isinstance(text, str) else ('' if text is None else str(text))
    norm, reps = normalize_ocr_text(raw, synonyms)
    return {'ocr_text_raw': raw, 'ocr_text_normalized': norm, 'ocr_replacements': reps}
