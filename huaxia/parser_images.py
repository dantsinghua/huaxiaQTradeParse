"""解析器间仅传原图及其完整性信息，业务 message 不含图片字节。"""
from __future__ import annotations

import base64
import hashlib

from huaxia.im_protocol import MAX_ATTACHMENTS


def _verify(image: dict, raw: bytes) -> str:
    if not isinstance(raw, bytes) or not raw:
        raise ValueError('IMAGE_BYTES_INVALID')
    digest = hashlib.sha256(raw).hexdigest()
    if (image.get('sha256') not in (None, '', digest)
            or ('size_bytes' in image and (type(image['size_bytes']) is not int or image['size_bytes'] != len(raw)))):
        raise ValueError('IMAGE_IDENTITY_MISMATCH')
    return digest


def encode_images(image_paths: list[dict]) -> list[dict]:
    if not isinstance(image_paths, list) or len(image_paths) > MAX_ATTACHMENTS:
        raise ValueError('IMAGE_LIST_INVALID')
    images = []
    for item in image_paths:
        if not isinstance(item, dict):
            raise ValueError('IMAGE_BYTES_INVALID')
        raw = item.get('bytes')
        digest = _verify(item, raw)
        images.append({'status': 'available', 'data_base64': base64.b64encode(raw).decode('ascii'),
                       'sha256': digest, 'size_bytes': len(raw)})
    return images


def decode_images(original_images: list[dict]) -> list[dict]:
    if not isinstance(original_images, list) or len(original_images) > MAX_ATTACHMENTS:
        raise ValueError('IMAGE_LIST_INVALID')
    images = []
    for item in original_images:
        if not isinstance(item, dict) or item.get('status') != 'available':
            raise ValueError('IMAGE_STATUS_INVALID')
        try:
            raw = base64.b64decode(item.get('data_base64'), validate=True)
        except (TypeError, ValueError):
            raise ValueError('IMAGE_BYTES_INVALID') from None
        images.append({'bytes': raw, 'sha256': _verify(item, raw)})
    return images


def available_images(message: dict) -> list[dict] | None:
    """只接受完整的已上传原图。任一缺件时不使用其余图片，也不读取聊天中的路径。"""
    originals = message.get('original_images')
    if not isinstance(originals, list) or not originals:
        return None
    if any(not isinstance(item, dict) or item.get('status') != 'available' for item in originals):
        return None
    return decode_images(originals)
