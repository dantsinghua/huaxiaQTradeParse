"""工作簿批量验证工具。与生产现券和回购解析器独立。"""

import traceback
from pathlib import Path


def report_failure(error_type, _value, tb):
    """命令行只打印错误类别与程序位置，异常消息可能夹带业务原文。"""
    frames = [(Path(frame.filename).name, frame.lineno) for frame in traceback.extract_tb(tb)[-6:]]
    print('failed', error_type.__name__, frames)
