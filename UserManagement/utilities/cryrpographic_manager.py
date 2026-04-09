import random
from Crypto.Util.Padding import pad, unpad
from Crypto.Cipher import AES
import base64

def aes256_cbc(word,key,iv):
    """
    word: plaintext
    key : 32 bytes
    iv  : 16 bytes
    return base64 ciphertext
    """
    a= "".join([ str(random.randint(0,9)) for _ in range(5)])
    plain_text=a+word
    padded_data = pad(plain_text.encode('utf-8'), 16)
    cipher = AES.new(key, AES.MODE_CBC, iv)
    ciphertext = cipher.encrypt(padded_data)
    base64_ciphertext = base64.b64encode(ciphertext).decode('utf-8')
    return base64_ciphertext

def decrypt_aes256_cbc(ciphertext,key,iv):
    """
    ciphertext: base64 string
    key       : 32 bytes
    iv        : 16 bytes
    return plaintext
    """
    byte_ciphered = base64.b64decode(ciphertext)
    decipher = AES.new(key, AES.MODE_CBC, iv)
    decrypted_padded_data = decipher.decrypt(byte_ciphered)
    original_data = unpad(decrypted_padded_data, 16)
    return original_data[5:].decode('utf-8')

def b64_to_query_value(b64: str) -> str:
    """
    แปลง Base64 มาตรฐาน (อาจมี '=') ให้เป็น Base64URL ที่เหมาะกับการใช้เป็น query parameter
    - ลบช่องว่าง/ขึ้นบรรทัด (ถ้ามี)
    - ตรวจสอบความถูกต้องของ Base64 (validate=True)
    - เข้ารหัสเป็น Base64URL และตัด '=' ที่ท้ายออก
    """
    s = ''.join(b64.split())  # ลบช่องว่าง/ขึ้นบรรทัด
    data = base64.b64decode(s, validate=True)  # ถ้าไม่ใช่ Base64 จะ raise binascii.Error
    return base64.urlsafe_b64encode(data).decode('ascii').rstrip('=')

def query_value_to_b64(qval: str) -> str:
    """
    แปลงค่าจาก query parameter (Base64URL ไม่มี '=') กลับเป็น Base64 มาตรฐาน (มี '=' ครบ)
    - เติม '=' ให้ความยาวหาร 4 ลงตัว
    - ถอดรหัสแบบ urlsafe แล้วเข้ารหัสกลับเป็น Base64 มาตรฐาน
    """
    s = qval.strip()
    pad_len = (-len(s)) % 4            # จำนวน '=' ที่ต้องเติม
    s_padded = s + ('=' * pad_len)
    data = base64.urlsafe_b64decode(s_padded)
    return base64.b64encode(data).decode('ascii')

def encode_id(id,KEY,IV):
    ciphered = aes256_cbc(str(id), KEY, IV)
    frontend_id = b64_to_query_value(ciphered)
    return frontend_id

def decode_frontend_id(frontend_id,KEY,IV):
    b64_ciphered = query_value_to_b64(frontend_id)
    id = decrypt_aes256_cbc(b64_ciphered, KEY, IV)
    return int(id)