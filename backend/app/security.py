import base64
import hashlib
from cryptography.fernet import Fernet

from app.config import settings


def _get_fernet() -> Fernet:
    # Превращаем SECRET_KEY в валидный 32-байтовый ключ для Fernet (AES-128-CBC + HMAC-SHA256)
    digest = hashlib.sha256(settings.SECRET_KEY.encode("utf-8")).digest()
    key = base64.urlsafe_b64encode(digest)
    return Fernet(key)


def encrypt_secret(plain_text: str) -> str:
    if not plain_text:
        return ""
    return _get_fernet().encrypt(plain_text.encode("utf-8")).decode("utf-8")


def decrypt_secret(encrypted_text: str) -> str:
    if not encrypted_text:
        return ""
    return _get_fernet().decrypt(encrypted_text.encode("utf-8")).decode("utf-8")