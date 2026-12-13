# OCR 转录同义词归一化说明

适用：现券、资金共用。实现：`huaxia/ocr_normalize.py`；词表：`datasets/ocr/ocr_synonyms.json`。

## 1. 作用范围

只处理 OCR 转录出来的文本，聊天原文一律不动。

| 入口 | 位置 | 说明 |
|---|---|---|
| msg_parser 视觉流程 F-E | `huaxia/msg_parser/pipeline.py` `SpotPipeline._try_run_vision` | F-E 输出的 `transcription` 先归一化，再拼进 `raw_text` 送规则引擎与 F-A/F-B/F-C |
| 现券引擎 / Dify DSL 图片转录 | `huaxia/spot_bond_workflow.py` `prepare_spot_prompt` | `ocr_output.transcription` 先归一化，再拼进 `raw_text`；Dify 的 prompt 代码节点内联了 `ocr_normalize.py` |
| 资金 OCR 结果 | 由资金侧（W4）接入 | 调用同一接口 |

## 2. 接口

```python
from huaxia.ocr_normalize import normalize_ocr_text, ocr_normalization_trace, load_ocr_synonyms

normalized, replacements = normalize_ocr_text(text, synonyms=None)
trace = ocr_normalization_trace(text, synonyms=None)
# trace = {'ocr_text_raw': 原转录, 'ocr_text_normalized': 归一化后, 'ocr_replacements': [替换明细]}
cfg = load_ocr_synonyms(path=None)
```

- `synonyms` 不传时调用 `load_ocr_synonyms()`。
- 替换明细每项为 `{'stage': 'digit'|'word', 'rule', 'start', 'end', 'original', 'replacement'}`，`start/end` 是在原转录文本中的位置。
- 入参为 `None` 或空串时返回 `('', [])`。

## 3. 留痕

两个入口都会在消息对象上写入以下字段（`source_raw_text`、`transcription`、`ocr_status` 的原有含义不变，`transcription` 存的是归一化后的文本）：

| 字段 | 含义 |
|---|---|
| `ocr_text_raw` | 模型给出的原始转录 |
| `ocr_text_normalized` | 归一化后的转录，也就是实际参与解析的文本 |
| `ocr_replacements` | 替换明细列表，没有替换时为空列表 |

msg_parser 响应里的 `result.message` 和 Dify 的 `message_json` 都带这三个字段。

## 4. 配置

读取顺序：

1. 调用时传入的 `path`；
2. 环境变量 `HUAXIA_OCR_SYNONYMS_PATH`；
3. 仓库内的 `datasets/ocr/ocr_synonyms.json`；
4. 前三项都读不到或格式不对时，用模块内置的 `DEFAULT_OCR_SYNONYMS`。Dify 代码节点内通常读不到文件，走的就是这一项，所以改词表时要同步修改模块里的常量。

文件格式：

```json
{
  "version": 1,
  "words": {"ofr": ["0fr", "。fr", "olr"], "bid": ["6id", "b1d"]},
  "digit_rules": {"fullwidth_digits": true, "comma_between_digits": true, "cn_period_decimal": true,
                  "letter_o_in_digits": true, "letter_l_in_digits": true}
}
```

- 文件给出的 `words` 会整体替换内置词表；`digit_rules` 则逐项覆盖。
- 变体匹配不区分大小写。变体里的空格表示该处可以有、也可以没有一个空白，例如 `"0f r"` 能匹配 `0f r` 和 `0fr`。
- 与规范词只差大小写的写法（`Bid`、`OFR`）不改。
- 误识里的 ASCII 字母全为大写、且至少有两个时，输出大写规范词（`0FR` → `OFR`）；其他情况输出小写规范词。

## 5. 替换规则

### 5.1 数字上下文（先做，等长替换）

| 规则 | 示例 | 条件 |
|---|---|---|
| `fullwidth_digits` | `２．３５` → `2.35` | 全角数字一律转换；全角小数点只在两侧都是数字时转换 |
| `letter_o_in_digits` | `1O0` → `100`，`2.O5O` → `2.050`，`5OOO万` → `5000万`，`1O,OOO` → `10,000` | 只在数串内替换。数串以数字开头，由数字、小数点、千分位逗号和 O/o/l/I 组成；左侧不挨字母、数字、小数点；右侧到非字母数字（万/亿/%/空格等）或单位 k/w/e/kw/ed 为止。串内连续的 O/o 都换成 0。`25国开O1`、`MTN001`、`TOP5O`、`1lot` 不在数串里，不改 |
| `letter_l_in_digits` | `2l00` → `2100` | 同上，数串内的 l/I → 1 |
| `comma_between_digits` | `1，000` → `1,000` | 全角逗号左右都是数字 |
| `cn_period_decimal` | `2。35` → `2.35` | 前面只有一位整数，后面跟 1–4 位数字，两侧都不再紧挨数字或小数点。`收到3000。2.35也行` 不改 |

### 5.2 方向词等同义词（后做）

默认词表：

| 规范词 | 常见误识 |
|---|---|
| ofr | 0fr、0f r、o fr、。fr、．fr、olr、0lr、ofi、0fi、oft、0ft、qfr |
| bid | 6id、b1d、bld、b!d、6ld、b\|d、6!d、bjd、b i d |
| offer | 0ffer、offcr、0ffcr、oflfer、ofler、0fler |
| done | d0ne、d0n e、don3、d0n3 |
| tkn | tkm、lkn、1kn、tk n |
| gvn | gvm、9vn、qvn、gv n、9vm |

边界规则用来避免误伤券名、券码、期限和英文单词：

- 变体左右都不能紧挨 ASCII 字母，所以 `soft`、`offered` 里的片段不改。
- 以数字或符号开头的变体（`0fr`、`6id`、`。fr`），左侧还不能是数字或小数点：`2.350fr` 不改，`2.35 0fr` 改。
- 以字母开头的变体不能同时被数字夹住：`21bld01` 这类券名不改，`2.35olr` 改。
- 词表不收 `61d` 这类与期限写法（61D）冲突的变体；中文字符和 6–9 位券码都不处理。

## 6. 验证

- msg_parser_flow_probe 的 FE-04（spot_r172）：F-E 原始转录 `2.32*  -- / 0fr*  3000`，按探针口径 numbers_equal=False。按原文解析，引擎会把 2.32 读成 ofr 价；归一化后变为 `ofr*`，numbers_equal=True，解析结果与真值一致：bid 2.32，ofr 量 3000。
- 聊天原文不经过本模块，现有语料的解析结果不受影响。
